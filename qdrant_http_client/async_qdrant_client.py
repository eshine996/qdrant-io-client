import asyncio
import importlib.metadata
import math
import platform
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from multiprocessing import get_all_start_methods
from threading import Thread
from typing import (
    Any,
    cast,
    get_args,
)
from urllib.parse import urljoin, urlsplit

import httpx
from pydantic import BaseModel

from qdrant_http_client.async_client_base import AsyncQdrantBase
from qdrant_http_client.auth import BearerAuth
from qdrant_http_client.client_base import validate_kwargs
from qdrant_http_client.common.client_warnings import show_warning, show_warning_once
from qdrant_http_client.common.version_check import (
    SUPPORTED_QDRANT_VERSION,
    get_server_version,
    is_compatible,
)
from qdrant_http_client.context_headers import async_rest_headers_middleware
from qdrant_http_client.conversions import common_types as types
from qdrant_http_client.http import AsyncApiClient, AsyncApis, models
from qdrant_http_client.parallel_processor import ParallelWorkerPool
from qdrant_http_client.uploader.rest_uploader import RestBatchUploader
from qdrant_http_client.uploader.uploader import BaseUploader


def construct(model_class: type[BaseModel], *args: Any, **kwargs: Any) -> Any:
    """pydantic v2 equivalent of the official `construct` helper (skips validation)."""
    return model_class.model_construct(*args, **kwargs)


class AsyncQdrantRemote(AsyncQdrantBase):
    DEFAULT_TIMEOUT = 5  # seconds

    def __init__(
        self,
        url: str | None = None,
        port: int | None = 6333,
        grpc_port: int = 6334,
        prefer_grpc: bool = False,
        https: bool | None = None,
        api_key: str | None = None,
        prefix: str | None = None,
        timeout: int | None = None,
        host: str | None = None,
        grpc_options: dict[str, Any] | None = None,
        auth_token_provider: Callable[[], str]
        | Callable[[], Awaitable[str]]
        | None = None,
        check_compatibility: bool = True,
        max_retries: int = 3,
        pool_size: int | None = None,
        headers: dict[str, str] | None = None,
        **kwargs: Any,
    ):
        super().__init__(**kwargs)
        if max_retries < 1:
            raise ValueError("max_retries must be at least 1")
        self._max_retries = max_retries
        if prefer_grpc:
            raise ValueError(
                "qdrant-http-client is HTTP-only and does not support gRPC. "
                "Use the REST API instead (default)."
            )
        if grpc_options is not None:
            raise ValueError(
                "grpc_options are not supported: qdrant-http-client is HTTP-only."
            )

        self._https = https if https is not None else api_key is not None
        self._scheme = "https" if self._https else "http"

        # Pool size to use.
        self._pool_size: int | None = None

        if pool_size is not None:
            pool_size = max(1, pool_size)  # Ensure pool_size is always > 0
            self._pool_size = pool_size

        self._prefix = prefix or ""
        if self._prefix and not self._prefix.startswith("/"):
            self._prefix = f"/{self._prefix}"

        if url is not None and host is not None:
            raise ValueError(
                f"Only one of (url, host) can be set. url is {url}, host is {host}"
            )

        if host is not None and host.startswith(("http://", "https://")):
            raise ValueError(
                "`host` must not contain a protocol (http:// or https://). "
                "Try to use `url` parameter instead."
            )

        elif url:
            if url.startswith("localhost"):
                # Handle for a special case when url is localhost:port
                # Which is not parsed correctly by urllib
                url = f"//{url}"
            elif "://" not in url and not url.startswith("//"):
                # Bare host[:port] without a scheme
                url = f"//{url}"

            parsed_url = urlsplit(url)
            self._host = parsed_url.hostname
            self._port = parsed_url.port

            if parsed_url.scheme:
                self._https = parsed_url.scheme == "https"
                self._scheme = parsed_url.scheme

            self._port = self._port if self._port else port

            if self._prefix and parsed_url.path:
                raise ValueError(
                    "Prefix can be set either in `url` or in `prefix`. "
                    f"url is {url}, prefix is {parsed_url.path}"
                )
            elif parsed_url.path:
                self._prefix = parsed_url.path

            if self._scheme not in ("http", "https"):
                raise ValueError(f"Unknown scheme: {self._scheme}")
        else:
            self._host = host or "localhost"
            self._port = port

        _timeout = (
            math.ceil(timeout) if timeout is not None else None
        )
        # The REST timeout is rounded up from float to int.
        # convert it to the closest greater or equal int value (e.g. 0.5 -> 1)
        self._api_key = api_key
        self._auth_token_provider = auth_token_provider

        limits = kwargs.pop("limits", None)
        if limits is None:
            if self._host in ["localhost", "127.0.0.1"]:
                # Disable keep-alive for local connections
                # Cause in some cases, it may cause extra delays
                limits = httpx.Limits(
                    max_connections=None, max_keepalive_connections=0
                )
            elif self._pool_size is not None:
            # Set the pool size when the caller did not provide explicit limits.
                limits = httpx.Limits(max_connections=self._pool_size)
        elif self._pool_size is not None:
            raise ValueError(
                "`pool_size` and `limits` are mutually exclusive. "
                f"`pool_size`: {pool_size}, `limit`: {limits}"
            )

        http2 = kwargs.pop("http2", False)
        self._rest_headers: dict[str, str] = dict(kwargs.pop("metadata", {}))

        if headers:
            for key, value in headers.items():
                self._rest_headers[key] = value

        if api_key is not None:
            if self._scheme == "http":
                show_warning(
                    message="Api key is used with an insecure connection.",
                    category=UserWarning,
                    stacklevel=4,
                )

            if "api-key" in self._rest_headers:
                show_warning_once(
                    message=(
                        "`api-key` has been passed in `headers`, but it will be "
                        "overridden with the `api_key` parameter value"
                    ),
                    category=UserWarning,
                    stacklevel=4,
                )
            self._rest_headers["api-key"] = api_key

        client_version = importlib.metadata.version("qdrant-http-client")
        python_version = platform.python_version()
        user_agent = f"python-client/{client_version} python/{python_version}"
        if "User-Agent" in self._rest_headers:
            show_warning_once(
                "`User-Agent` has been passed in `headers`, but "
                f"it will be overridden with the builtin value: `{user_agent}`."
            )
        self._rest_headers["User-Agent"] = user_agent

        address = f"{self._host}:{self._port}" if self._port is not None else self._host
        base_url = f"{self._scheme}://{address}"
        self.rest_uri = urljoin(base_url, self._prefix)

        self._rest_args: dict[str, Any] = {
            "headers": self._rest_headers,
            "http2": http2,
            **kwargs,
        }

        if limits is not None:
            self._rest_args["limits"] = limits

        if _timeout is not None:
            self._rest_args["timeout"] = _timeout
            self._timeout = _timeout
        else:
            self._timeout = self.DEFAULT_TIMEOUT

        if self._auth_token_provider is not None:
            if self._scheme == "http":
                show_warning(
                    message="Auth token provider is used with an insecure connection.",
                    category=UserWarning,
                    stacklevel=4,
                )

            bearer_auth = BearerAuth(self._auth_token_provider)
            self._rest_args["auth"] = bearer_auth

        self.openapi_client: AsyncApis[AsyncApiClient] = AsyncApis(
            host=self.rest_uri,
            **self._rest_args,
        )

        self.openapi_client.client.add_middleware(async_rest_headers_middleware)

        self._closed: bool = False

        if check_compatibility:
            Thread(
                target=self._check_compatibility,
                args=(
                    self.rest_uri,
                    self._rest_headers,
                    self._rest_args.get("auth"),
                    self._timeout,
                ),
                daemon=True,
            ).start()

    @staticmethod
    def _check_compatibility(
        rest_uri: str, rest_headers: dict[str, Any], auth: Any, timeout: int
    ) -> None:
        try:
            server_version = get_server_version(rest_uri, rest_headers, auth, timeout)
            if not server_version:
                show_warning(
                    message=(
                        "Failed to obtain server version. Unable to check "
                        "client-server compatibility. Set check_compatibility=False "
                        "to skip version check."
                    ),
                    category=UserWarning,
                    stacklevel=2,
                )
            elif not is_compatible(SUPPORTED_QDRANT_VERSION, server_version):
                show_warning(
                    message=(
                        f"Supported Qdrant API version {SUPPORTED_QDRANT_VERSION} "
                        f"is incompatible with server version {server_version}. Major "
                        "versions should match and the minor version difference must "
                        "not exceed 1. Set check_compatibility=False to skip the check."
                    ),
                    category=UserWarning,
                    stacklevel=2,
                )
        except Exception:  # noqa: BLE001
            show_warning(
                message=(
                    "Failed to obtain server version. Unable to check client-server "
                    "compatibility. Set check_compatibility=False to skip the check."
                ),
                category=UserWarning,
                stacklevel=2,
            )

    @property
    def closed(self) -> bool:
        return self._closed

    async def close(self, grpc_grace: float | None = None, **kwargs: Any) -> None:
        if not hasattr(self, "openapi_client"):
            self._closed = True
            return
        try:
            await self.http.aclose()
        except Exception:  # noqa: BLE001
            show_warning(
                message=(
                    "Unable to close HTTP connection. The connection was interrupted "
                    "on the server side."
                ),
                category=UserWarning,
                stacklevel=4,
            )

        self._closed = True

    @staticmethod
    def _parse_url(url: str) -> tuple[str | None, str | None, int | None, str | None]:
        parse_result = urlsplit(url)
        scheme, host, port, prefix = (
            parse_result.scheme,
            parse_result.hostname,
            parse_result.port,
            parse_result.path,
        )
        return scheme, host, port, prefix

    def rest(self) -> AsyncApis[AsyncApiClient]:
        """REST Client

        Returns:
            An instance of raw REST API client, generated from OpenAPI schema
        """
        return self.openapi_client

    @property
    def http(self) -> AsyncApis[AsyncApiClient]:
        """REST Client

        Returns:
            An instance of raw REST API client, generated from OpenAPI schema
        """
        return self.openapi_client

    async def query_points(
        self,
        collection_name: str,
        query: types.PointId
        | list[float]
        | list[list[float]]
        | types.SparseVector
        | types.Query
        | types.Document
        | types.Image
        | types.InferenceObject
        | None = None,
        using: str | None = None,
        prefetch: types.Prefetch | list[types.Prefetch] | None = None,
        query_filter: types.Filter | None = None,
        search_params: types.SearchParams | None = None,
        limit: int = 10,
        offset: int | None = None,
        with_payload: bool | Sequence[str] | types.PayloadSelector = True,
        with_vectors: bool | Sequence[str] = False,
        score_threshold: float | None = None,
        lookup_from: types.LookupLocation | None = None,
        consistency: types.ReadConsistency | None = None,
        shard_key_selector: types.ShardKeySelector | None = None,
        timeout: int | None = None,
        **kwargs: Any,
    ) -> types.QueryResponse:
        validate_kwargs(kwargs)
        query_request = models.QueryRequest(
            shard_key=shard_key_selector,
            prefetch=prefetch,
            query=query,
            using=using,
            filter=query_filter,
            params=search_params,
            score_threshold=score_threshold,
            limit=limit,
            offset=offset,
            with_vector=with_vectors,
            with_payload=with_payload,
            lookup_from=lookup_from,
        )
        query_result = await self.http.search_api.query_points(
            collection_name=collection_name,
            consistency=consistency,
            timeout=timeout,
            query_request=query_request,
        )
        result: models.QueryResponse | None = query_result.result
        assert result is not None, "Search returned None"
        return result

    async def query_batch_points(
        self,
        collection_name: str,
        requests: Sequence[types.QueryRequest],
        consistency: types.ReadConsistency | None = None,
        timeout: int | None = None,
        **kwargs: Any,
    ) -> list[types.QueryResponse]:
        validate_kwargs(kwargs)
        http_res: list[models.QueryResponse] | None = (
            await self.http.search_api.query_batch_points(
                collection_name=collection_name,
                consistency=consistency,
                timeout=timeout,
                query_request_batch=models.QueryRequestBatch(searches=requests),
            )
        ).result
        assert http_res is not None, "Query batch returned None"
        return http_res

    async def query_points_groups(
        self,
        collection_name: str,
        group_by: str,
        query: types.PointId
        | list[float]
        | list[list[float]]
        | types.SparseVector
        | types.Query
        | types.Document
        | types.Image
        | types.InferenceObject
        | None = None,
        using: str | None = None,
        prefetch: types.Prefetch | list[types.Prefetch] | None = None,
        query_filter: types.Filter | None = None,
        search_params: types.SearchParams | None = None,
        limit: int = 10,
        group_size: int = 3,
        with_payload: bool | Sequence[str] | types.PayloadSelector = True,
        with_vectors: bool | Sequence[str] = False,
        score_threshold: float | None = None,
        with_lookup: types.WithLookupInterface | None = None,
        lookup_from: types.LookupLocation | None = None,
        consistency: types.ReadConsistency | None = None,
        shard_key_selector: types.ShardKeySelector | None = None,
        timeout: int | None = None,
        **kwargs: Any,
    ) -> types.GroupsResult:
        validate_kwargs(kwargs)
        query_request = models.QueryGroupsRequest(
            shard_key=shard_key_selector,
            prefetch=prefetch,
            query=query,
            using=using,
            filter=query_filter,
            params=search_params,
            score_threshold=score_threshold,
            limit=limit,
            group_by=group_by,
            group_size=group_size,
            with_vector=with_vectors,
            with_payload=with_payload,
            with_lookup=with_lookup,
            lookup_from=lookup_from,
        )
        query_result = await self.http.search_api.query_points_groups(
            collection_name=collection_name,
            consistency=consistency,
            timeout=timeout,
            query_groups_request=query_request,
        )
        assert query_result is not None, "Query points groups API returned None"
        result = query_result.result
        assert result is not None, "Query points groups returned None result"
        return result

    async def search_matrix_pairs(
        self,
        collection_name: str,
        query_filter: types.Filter | None = None,
        limit: int = 3,
        sample: int = 10,
        using: str | None = None,
        consistency: types.ReadConsistency | None = None,
        shard_key_selector: types.ShardKeySelector | None = None,
        timeout: int | None = None,
        **kwargs: Any,
    ) -> types.SearchMatrixPairsResponse:
        validate_kwargs(kwargs)
        search_matrix_result = (
            await self.openapi_client.search_api.search_matrix_pairs(
                collection_name=collection_name,
                consistency=consistency,
                timeout=timeout,
                search_matrix_request=models.SearchMatrixRequest(
                    shard_key=shard_key_selector,
                    limit=limit,
                    sample=sample,
                    using=using,
                    filter=query_filter,
                ),
            )
        ).result
        assert search_matrix_result is not None, (
            "Search matrix pairs returned None result"
        )
        return search_matrix_result

    async def search_matrix_offsets(
        self,
        collection_name: str,
        query_filter: types.Filter | None = None,
        limit: int = 3,
        sample: int = 10,
        using: str | None = None,
        consistency: types.ReadConsistency | None = None,
        shard_key_selector: types.ShardKeySelector | None = None,
        timeout: int | None = None,
        **kwargs: Any,
    ) -> types.SearchMatrixOffsetsResponse:
        validate_kwargs(kwargs)
        search_matrix_result = (
            await self.openapi_client.search_api.search_matrix_offsets(
                collection_name=collection_name,
                consistency=consistency,
                timeout=timeout,
                search_matrix_request=models.SearchMatrixRequest(
                    shard_key=shard_key_selector,
                    limit=limit,
                    sample=sample,
                    using=using,
                    filter=query_filter,
                ),
            )
        ).result
        assert search_matrix_result is not None, (
            "Search matrix offsets returned None result"
        )
        return search_matrix_result

    async def scroll(
        self,
        collection_name: str,
        scroll_filter: types.Filter | None = None,
        limit: int = 10,
        order_by: types.OrderBy | None = None,
        offset: types.PointId | None = None,
        with_payload: bool | Sequence[str] | types.PayloadSelector = True,
        with_vectors: bool | Sequence[str] = False,
        consistency: types.ReadConsistency | None = None,
        shard_key_selector: types.ShardKeySelector | None = None,
        timeout: int | None = None,
        **kwargs: Any,
    ) -> tuple[list[types.Record], types.PointId | None]:
        validate_kwargs(kwargs)
        scroll_result: models.ScrollResult | None = (
            await self.openapi_client.points_api.scroll_points(
                collection_name=collection_name,
                consistency=consistency,
                scroll_request=models.ScrollRequest(
                    filter=scroll_filter,
                    limit=limit,
                    order_by=order_by,
                    offset=offset,
                    with_payload=with_payload,
                    with_vector=with_vectors,
                    shard_key=shard_key_selector,
                ),
                timeout=timeout,
            )
        ).result
        assert scroll_result is not None, "Scroll points API returned None result"
        return (scroll_result.points, scroll_result.next_page_offset)

    async def count(
        self,
        collection_name: str,
        count_filter: types.Filter | None = None,
        exact: bool = True,
        shard_key_selector: types.ShardKeySelector | None = None,
        timeout: int | None = None,
        consistency: types.ReadConsistency | None = None,
        **kwargs: Any,
    ) -> types.CountResult:
        validate_kwargs(kwargs)
        count_result = (
            await self.openapi_client.points_api.count_points(
                collection_name=collection_name,
                count_request=models.CountRequest(
                    filter=count_filter, exact=exact, shard_key=shard_key_selector
                ),
                consistency=consistency,
                timeout=timeout,
            )
        ).result
        assert count_result is not None, "Count points returned None result"
        return count_result

    async def facet(
        self,
        collection_name: str,
        key: str,
        facet_filter: types.Filter | None = None,
        limit: int = 10,
        exact: bool = False,
        timeout: int | None = None,
        consistency: types.ReadConsistency | None = None,
        shard_key_selector: types.ShardKeySelector | None = None,
        **kwargs: Any,
    ) -> types.FacetResponse:
        validate_kwargs(kwargs)
        facet_result = (
            await self.openapi_client.points_api.facet(
                collection_name=collection_name,
                consistency=consistency,
                timeout=timeout,
                facet_request=models.FacetRequest(
                    shard_key=shard_key_selector,
                    key=key,
                    limit=limit,
                    filter=facet_filter,
                    exact=exact,
                ),
            )
        ).result
        assert facet_result is not None, "Facet points returned None result"
        return facet_result

    async def upsert(
        self,
        collection_name: str,
        points: types.Points,
        wait: bool = True,
        ordering: types.WriteOrdering | None = None,
        shard_key_selector: types.ShardKeySelector | None = None,
        update_filter: types.Filter | None = None,
        update_mode: types.UpdateMode | None = None,
        timeout: int | None = None,
        **kwargs: Any,
    ) -> types.UpdateResult:
        validate_kwargs(kwargs)
        if isinstance(points, Sequence):
            point_list = cast(list[types.PointStruct], list(points))
            point_insert_operations: types.PointInsertOperations = models.PointsList(
                points=point_list,
                shard_key=shard_key_selector,
                update_filter=update_filter,
                update_mode=update_mode,
            )
        else:
            point_insert_operations = models.PointsBatch(
                batch=points,
                shard_key=shard_key_selector,
                update_filter=update_filter,
                update_mode=update_mode,
            )
        http_result = (
            await self.openapi_client.points_api.upsert_points(
                collection_name=collection_name,
                wait=wait,
                point_insert_operations=point_insert_operations,
                ordering=ordering,
                timeout=timeout,
            )
        ).result
        assert http_result is not None, "Upsert returned None result"
        return http_result

    async def update_vectors(
        self,
        collection_name: str,
        points: Sequence[types.PointVectors],
        wait: bool = True,
        ordering: types.WriteOrdering | None = None,
        shard_key_selector: types.ShardKeySelector | None = None,
        update_filter: types.Filter | None = None,
        timeout: int | None = None,
        **kwargs: Any,
    ) -> types.UpdateResult:
        validate_kwargs(kwargs)
        result = (
            await self.openapi_client.points_api.update_vectors(
                collection_name=collection_name,
                wait=wait,
                update_vectors=models.UpdateVectors(
                    points=points,
                    shard_key=shard_key_selector,
                    update_filter=update_filter,
                ),
                ordering=ordering,
                timeout=timeout,
            )
        ).result
        assert result is not None, "Update vectors returned None result"
        return result

    async def delete_vectors(
        self,
        collection_name: str,
        vectors: Sequence[str],
        points: types.PointsSelector,
        wait: bool = True,
        ordering: types.WriteOrdering | None = None,
        shard_key_selector: types.ShardKeySelector | None = None,
        timeout: int | None = None,
        **kwargs: Any,
    ) -> types.UpdateResult:
        validate_kwargs(kwargs)
        (_points, _filter) = self._try_argument_to_rest_points_and_filter(points)
        result = (
            await self.openapi_client.points_api.delete_vectors(
                collection_name=collection_name,
                wait=wait,
                ordering=ordering,
                timeout=timeout,
                delete_vectors=construct(
                    models.DeleteVectors,
                    vector=vectors,
                    points=_points,
                    filter=_filter,
                    shard_key=shard_key_selector,
                ),
            )
        ).result
        assert result is not None, "Delete vectors returned None result"
        return result

    async def retrieve(
        self,
        collection_name: str,
        ids: Sequence[types.PointId],
        with_payload: bool | Sequence[str] | types.PayloadSelector = True,
        with_vectors: bool | Sequence[str] = False,
        consistency: types.ReadConsistency | None = None,
        shard_key_selector: types.ShardKeySelector | None = None,
        timeout: int | None = None,
        **kwargs: Any,
    ) -> list[types.Record]:
        validate_kwargs(kwargs)
        ids = list(ids)
        http_result = (
            await self.openapi_client.points_api.get_points(
                collection_name=collection_name,
                consistency=consistency,
                point_request=models.PointRequest(
                    ids=ids,
                    with_payload=with_payload,
                    with_vector=with_vectors,
                    shard_key=shard_key_selector,
                ),
                timeout=timeout,
            )
        ).result
        assert http_result is not None, "Retrieve API returned None result"
        return http_result

    @classmethod
    def _try_argument_to_rest_selector(
        cls,
        points: types.PointsSelector,
        shard_key_selector: types.ShardKeySelector | None,
    ) -> models.PointsSelector:
        if isinstance(points, list):
            _points = list(points)
            points_selector = models.PointIdsList(
                points=_points,
                shard_key=shard_key_selector,
            )
        elif isinstance(points, get_args(models.PointsSelector)):
            points_selector = points
            points_selector.shard_key = shard_key_selector
        elif isinstance(points, models.Filter):
            points_selector = models.FilterSelector(
                filter=points,
                shard_key=shard_key_selector,
            )
        else:
            raise TypeError(f"Unsupported points selector type: {type(points)}")
        return points_selector

    @classmethod
    def _try_argument_to_rest_points_and_filter(
        cls, points: types.PointsSelector
    ) -> tuple[list[models.ExtendedPointId] | None, models.Filter | None]:
        _points = None
        _filter = None
        if isinstance(points, list):
            _points = list(points)
        elif isinstance(points, models.PointIdsList):
            _points = points.points
        elif isinstance(points, models.FilterSelector):
            _filter = points.filter
        elif isinstance(points, models.Filter):
            _filter = points
        else:
            raise TypeError(f"Unsupported points selector type: {type(points)}")
        return _points, _filter

    async def delete(
        self,
        collection_name: str,
        points_selector: types.PointsSelector,
        wait: bool = True,
        ordering: types.WriteOrdering | None = None,
        shard_key_selector: types.ShardKeySelector | None = None,
        timeout: int | None = None,
        **kwargs: Any,
    ) -> types.UpdateResult:
        validate_kwargs(kwargs)
        points_selector = self._try_argument_to_rest_selector(
            points_selector, shard_key_selector
        )
        result: types.UpdateResult | None = (
            await self.openapi_client.points_api.delete_points(
                collection_name=collection_name,
                wait=wait,
                points_selector=points_selector,
                ordering=ordering,
                timeout=timeout,
            )
        ).result
        assert result is not None, "Delete points returned None"
        return result

    async def set_payload(
        self,
        collection_name: str,
        payload: types.Payload,
        points: types.PointsSelector,
        key: str | None = None,
        wait: bool = True,
        ordering: types.WriteOrdering | None = None,
        shard_key_selector: types.ShardKeySelector | None = None,
        timeout: int | None = None,
        **kwargs: Any,
    ) -> types.UpdateResult:
        validate_kwargs(kwargs)
        (_points, _filter) = self._try_argument_to_rest_points_and_filter(points)
        result: types.UpdateResult | None = (
            await self.openapi_client.points_api.set_payload(
                collection_name=collection_name,
                wait=wait,
                ordering=ordering,
                timeout=timeout,
                set_payload=models.SetPayload(
                    payload=payload,
                    points=_points,
                    filter=_filter,
                    shard_key=shard_key_selector,
                    key=key,
                ),
            )
        ).result
        assert result is not None, "Set payload returned None"
        return result

    async def overwrite_payload(
        self,
        collection_name: str,
        payload: types.Payload,
        points: types.PointsSelector,
        wait: bool = True,
        ordering: types.WriteOrdering | None = None,
        shard_key_selector: types.ShardKeySelector | None = None,
        timeout: int | None = None,
        **kwargs: Any,
    ) -> types.UpdateResult:
        validate_kwargs(kwargs)
        (_points, _filter) = self._try_argument_to_rest_points_and_filter(points)
        result: types.UpdateResult | None = (
            await self.openapi_client.points_api.overwrite_payload(
                collection_name=collection_name,
                wait=wait,
                ordering=ordering,
                timeout=timeout,
                set_payload=models.SetPayload(
                    payload=payload,
                    points=_points,
                    filter=_filter,
                    shard_key=shard_key_selector,
                ),
            )
        ).result
        assert result is not None, "Overwrite payload returned None"
        return result

    async def delete_payload(
        self,
        collection_name: str,
        keys: Sequence[str],
        points: types.PointsSelector,
        wait: bool = True,
        ordering: types.WriteOrdering | None = None,
        shard_key_selector: types.ShardKeySelector | None = None,
        timeout: int | None = None,
        **kwargs: Any,
    ) -> types.UpdateResult:
        validate_kwargs(kwargs)
        (_points, _filter) = self._try_argument_to_rest_points_and_filter(points)
        result: types.UpdateResult | None = (
            await self.openapi_client.points_api.delete_payload(
                collection_name=collection_name,
                wait=wait,
                ordering=ordering,
                timeout=timeout,
                delete_payload=models.DeletePayload(
                    keys=keys,
                    points=_points,
                    filter=_filter,
                    shard_key=shard_key_selector,
                ),
            )
        ).result
        assert result is not None, "Delete payload returned None"
        return result

    async def clear_payload(
        self,
        collection_name: str,
        points_selector: types.PointsSelector,
        wait: bool = True,
        ordering: types.WriteOrdering | None = None,
        shard_key_selector: types.ShardKeySelector | None = None,
        timeout: int | None = None,
        **kwargs: Any,
    ) -> types.UpdateResult:
        validate_kwargs(kwargs)
        points_selector = self._try_argument_to_rest_selector(
            points_selector, shard_key_selector
        )
        result: types.UpdateResult | None = (
            await self.openapi_client.points_api.clear_payload(
                collection_name=collection_name,
                wait=wait,
                ordering=ordering,
                timeout=timeout,
                points_selector=points_selector,
            )
        ).result
        assert result is not None, "Clear payload returned None"
        return result

    async def batch_update_points(
        self,
        collection_name: str,
        update_operations: Sequence[types.UpdateOperation],
        wait: bool = True,
        ordering: types.WriteOrdering | None = None,
        timeout: int | None = None,
        **kwargs: Any,
    ) -> list[types.UpdateResult]:
        validate_kwargs(kwargs)
        result: list[types.UpdateResult] | None = (
            await self.openapi_client.points_api.batch_update(
                collection_name=collection_name,
                wait=wait,
                ordering=ordering,
                timeout=timeout,
                update_operations=models.UpdateOperations(operations=update_operations),
            )
        ).result
        assert result is not None, "Batch update points returned None"
        return result

    async def update_collection_aliases(
        self,
        change_aliases_operations: Sequence[types.AliasOperations],
        timeout: int | None = None,
        **kwargs: Any,
    ) -> bool:
        validate_kwargs(kwargs)
        change_aliases_operation = list(change_aliases_operations)
        result: bool | None = (
            await self.http.aliases_api.update_aliases(
                timeout=timeout,
                change_aliases_operation=models.ChangeAliasesOperation(
                    actions=change_aliases_operation
                ),
            )
        ).result
        assert result is not None, "Update aliases returned None"
        return result

    async def get_collection_aliases(
        self, collection_name: str, **kwargs: Any
    ) -> types.CollectionsAliasesResponse:
        validate_kwargs(kwargs)
        result: types.CollectionsAliasesResponse | None = (
            await self.http.aliases_api.get_collection_aliases(
                collection_name=collection_name
            )
        ).result
        assert result is not None, "Get collection aliases returned None"
        return result

    async def get_aliases(self, **kwargs: Any) -> types.CollectionsAliasesResponse:
        validate_kwargs(kwargs)
        result: types.CollectionsAliasesResponse | None = (
            await self.http.aliases_api.get_collections_aliases()
        ).result
        assert result is not None, "Get aliases returned None"
        return result

    async def get_collections(self, **kwargs: Any) -> types.CollectionsResponse:
        validate_kwargs(kwargs)
        result: types.CollectionsResponse | None = (
            await self.http.collections_api.get_collections()
        ).result
        assert result is not None, "Get collections returned None"
        return result

    async def get_collection(
        self, collection_name: str, **kwargs: Any
    ) -> types.CollectionInfo:
        validate_kwargs(kwargs)
        result: types.CollectionInfo | None = (
            await self.http.collections_api.get_collection(
                collection_name=collection_name
            )
        ).result
        assert result is not None, "Get collection returned None"
        return result

    async def collection_exists(self, collection_name: str, **kwargs: Any) -> bool:
        validate_kwargs(kwargs)
        result: models.CollectionExistence | None = (
            await self.http.collections_api.collection_exists(
                collection_name=collection_name
            )
        ).result
        assert result is not None, "Collection exists returned None"
        return result.exists

    async def update_collection(
        self,
        collection_name: str,
        optimizers_config: types.OptimizersConfigDiff | None = None,
        collection_params: types.CollectionParamsDiff | None = None,
        vectors_config: types.VectorsConfigDiff | None = None,
        hnsw_config: types.HnswConfigDiff | None = None,
        quantization_config: types.QuantizationConfigDiff | None = None,
        timeout: int | None = None,
        sparse_vectors_config: Mapping[str, types.SparseVectorParams] | None = None,
        strict_mode_config: types.StrictModeConfig | None = None,
        metadata: types.Payload | None = None,
        **kwargs: Any,
    ) -> bool:
        validate_kwargs(kwargs)
        result: bool | None = (
            await self.http.collections_api.update_collection(
                collection_name,
                update_collection=models.UpdateCollection(
                    optimizers_config=optimizers_config,
                    params=collection_params,
                    vectors=vectors_config,
                    hnsw_config=hnsw_config,
                    quantization_config=quantization_config,
                    sparse_vectors=sparse_vectors_config,
                    strict_mode_config=strict_mode_config,
                    metadata=metadata,
                ),
                timeout=timeout,
            )
        ).result
        assert result is not None, "Update collection returned None"
        return result

    async def delete_collection(
        self, collection_name: str, timeout: int | None = None, **kwargs: Any
    ) -> bool:
        validate_kwargs(kwargs)
        result: bool | None = (
            await self.http.collections_api.delete_collection(
                collection_name, timeout=timeout
            )
        ).result
        assert result is not None, "Delete collection returned None"
        return result

    async def create_collection(
        self,
        collection_name: str,
        vectors_config: types.VectorParams
        | Mapping[str, types.VectorParams]
        | None = None,
        shard_number: int | None = None,
        replication_factor: int | None = None,
        write_consistency_factor: int | None = None,
        on_disk_payload: bool | None = None,
        hnsw_config: types.HnswConfigDiff | None = None,
        optimizers_config: types.OptimizersConfigDiff | None = None,
        wal_config: types.WalConfigDiff | None = None,
        quantization_config: types.QuantizationConfig | None = None,
        timeout: int | None = None,
        sparse_vectors_config: Mapping[str, types.SparseVectorParams] | None = None,
        sharding_method: types.ShardingMethod | None = None,
        strict_mode_config: types.StrictModeConfig | None = None,
        metadata: types.Payload | None = None,
        payload: types.PayloadStorageParams | None = None,
        **kwargs: Any,
    ) -> bool:
        validate_kwargs(kwargs)
        create_collection_request = models.CreateCollection(
            vectors=vectors_config,
            shard_number=shard_number,
            replication_factor=replication_factor,
            write_consistency_factor=write_consistency_factor,
            on_disk_payload=on_disk_payload,
            hnsw_config=hnsw_config,
            optimizers_config=optimizers_config,
            wal_config=wal_config,
            quantization_config=quantization_config,
            sparse_vectors=sparse_vectors_config,
            sharding_method=sharding_method,
            strict_mode_config=strict_mode_config,
            metadata=metadata,
            payload=payload,
        )
        result: bool | None = (
            await self.http.collections_api.create_collection(
                collection_name=collection_name,
                create_collection=create_collection_request,
                timeout=timeout,
            )
        ).result
        assert result is not None, "Create collection returned None"
        return result

    async def recreate_collection(
        self,
        collection_name: str,
        vectors_config: types.VectorParams
        | Mapping[str, types.VectorParams]
        | None = None,
        shard_number: int | None = None,
        replication_factor: int | None = None,
        write_consistency_factor: int | None = None,
        on_disk_payload: bool | None = None,
        hnsw_config: types.HnswConfigDiff | None = None,
        optimizers_config: types.OptimizersConfigDiff | None = None,
        wal_config: types.WalConfigDiff | None = None,
        quantization_config: types.QuantizationConfig | None = None,
        timeout: int | None = None,
        sparse_vectors_config: Mapping[str, types.SparseVectorParams] | None = None,
        sharding_method: types.ShardingMethod | None = None,
        strict_mode_config: types.StrictModeConfig | None = None,
        metadata: types.Payload | None = None,
        payload: types.PayloadStorageParams | None = None,
        **kwargs: Any,
    ) -> bool:
        validate_kwargs(kwargs)
        await self.delete_collection(collection_name, timeout=timeout)
        return await self.create_collection(
            collection_name=collection_name,
            vectors_config=vectors_config,
            shard_number=shard_number,
            replication_factor=replication_factor,
            write_consistency_factor=write_consistency_factor,
            on_disk_payload=on_disk_payload,
            hnsw_config=hnsw_config,
            optimizers_config=optimizers_config,
            wal_config=wal_config,
            quantization_config=quantization_config,
            timeout=timeout,
            sparse_vectors_config=sparse_vectors_config,
            sharding_method=sharding_method,
            strict_mode_config=strict_mode_config,
            metadata=metadata,
            payload=payload,
        )

    @property
    def _updater_class(self) -> type[BaseUploader]:
        return RestBatchUploader

    def _upload_collection(
        self,
        batches_iterator: Iterable,
        collection_name: str,
        max_retries: int | None,
        parallel: int = 1,
        method: str | None = None,
        wait: bool = False,
        shard_key_selector: types.ShardKeySelector | None = None,
        update_filter: types.Filter | None = None,
        update_mode: types.UpdateMode | None = None,
    ) -> None:
        max_retries = self._max_retries if max_retries is None else max_retries
        if max_retries < 1:
            raise ValueError("max_retries must be at least 1")
        if parallel < 1:
            raise ValueError("parallel must be at least 1")
        if parallel > 1 and self._auth_token_provider is not None:
            raise ValueError(
                "parallel uploads do not support auth_token_provider; use api_key "
                "or headers"
            )
        if method is not None:
            if method in get_all_start_methods():
                start_method = method
            else:
                raise ValueError(
                    f"Start method {method} is not available; available methods: "
                    f"{get_all_start_methods()}"
                )
        else:
            start_method = (
                "forkserver" if "forkserver" in get_all_start_methods() else "spawn"
            )
        updater_kwargs = {
            "collection_name": collection_name,
            "uri": self.rest_uri,
            "max_retries": max_retries,
            "wait": wait,
            "shard_key_selector": shard_key_selector,
            "update_filter": update_filter,
            "update_mode": update_mode,
            **self._rest_args,
        }
        if parallel == 1:
            updater = self._updater_class.start(**updater_kwargs)
            try:
                for _ in updater.process(batches_iterator):
                    pass
            finally:
                updater.close()
        else:
            pool = ParallelWorkerPool(
                parallel, self._updater_class, start_method=start_method
            )
            for _ in pool.unordered_map(batches_iterator, **updater_kwargs):
                pass

    async def upload_points(
        self,
        collection_name: str,
        points: Iterable[types.PointStruct],
        batch_size: int = 64,
        parallel: int = 1,
        method: str | None = None,
        max_retries: int | None = None,
        wait: bool = False,
        shard_key_selector: types.ShardKeySelector | None = None,
        update_filter: types.Filter | None = None,
        update_mode: types.UpdateMode | None = None,
        **kwargs: Any,
    ) -> None:
        validate_kwargs(kwargs)
        if batch_size < 1:
            raise ValueError("batch_size must be at least 1")
        batches_iterator = self._updater_class.iterate_records_batches(
            records=points, batch_size=batch_size
        )
        await asyncio.to_thread(
            self._upload_collection,
            batches_iterator=batches_iterator,
            collection_name=collection_name,
            max_retries=max_retries,
            parallel=parallel,
            method=method,
            wait=wait,
            shard_key_selector=shard_key_selector,
            update_filter=update_filter,
            update_mode=update_mode,
        )

    async def upload_collection(
        self,
        collection_name: str,
        vectors: dict[str, list[list[float]]]
        | list[list[float]]
        | Iterable[types.VectorStruct],
        payload: Iterable[dict[Any, Any]] | None = None,
        ids: Iterable[types.PointId] | None = None,
        batch_size: int = 64,
        parallel: int = 1,
        method: str | None = None,
        max_retries: int | None = None,
        wait: bool = False,
        shard_key_selector: types.ShardKeySelector | None = None,
        update_filter: types.Filter | None = None,
        update_mode: types.UpdateMode | None = None,
        **kwargs: Any,
    ) -> None:
        validate_kwargs(kwargs)
        if batch_size < 1:
            raise ValueError("batch_size must be at least 1")
        batches_iterator = self._updater_class.iterate_batches(
            vectors=vectors, payload=payload, ids=ids, batch_size=batch_size
        )
        await asyncio.to_thread(
            self._upload_collection,
            batches_iterator=batches_iterator,
            collection_name=collection_name,
            max_retries=max_retries,
            parallel=parallel,
            method=method,
            wait=wait,
            shard_key_selector=shard_key_selector,
            update_filter=update_filter,
            update_mode=update_mode,
        )

    async def create_payload_index(
        self,
        collection_name: str,
        field_name: str,
        field_schema: types.PayloadSchemaType | None = None,
        field_type: types.PayloadSchemaType | None = None,
        wait: bool = True,
        ordering: types.WriteOrdering | None = None,
        timeout: int | None = None,
        **kwargs: Any,
    ) -> types.UpdateResult:
        validate_kwargs(kwargs)
        if field_type is not None:
            show_warning_once(
                message="field_type is deprecated, use field_schema instead",
                category=DeprecationWarning,
                stacklevel=5,
                idx="payload-index-field-type",
            )
            field_schema = field_type
        result: types.UpdateResult | None = (
            await self.openapi_client.indexes_api.create_field_index(
                collection_name=collection_name,
                create_field_index=models.CreateFieldIndex(
                    field_name=field_name, field_schema=field_schema
                ),
                wait=wait,
                ordering=ordering,
                timeout=timeout,
            )
        ).result
        assert result is not None, "Create field index returned None"
        return result

    async def delete_payload_index(
        self,
        collection_name: str,
        field_name: str,
        wait: bool = True,
        ordering: types.WriteOrdering | None = None,
        timeout: int | None = None,
        **kwargs: Any,
    ) -> types.UpdateResult:
        validate_kwargs(kwargs)
        result: types.UpdateResult | None = (
            await self.openapi_client.indexes_api.delete_field_index(
                collection_name=collection_name,
                field_name=field_name,
                wait=wait,
                ordering=ordering,
                timeout=timeout,
            )
        ).result
        assert result is not None, "Delete field index returned None"
        return result

    async def create_vector_name(
        self,
        collection_name: str,
        vector_name: str,
        vector_name_config: types.VectorNameConfig,
        wait: bool = True,
        ordering: types.WriteOrdering | None = None,
        timeout: int | None = None,
        **kwargs: Any,
    ) -> types.UpdateResult:
        validate_kwargs(kwargs)
        result: types.UpdateResult | None = (
            await self.http.collections_api.create_vector_name(
                collection_name=collection_name,
                vector_name=vector_name,
                wait=wait,
                ordering=ordering,
                timeout=timeout,
                vector_name_config=vector_name_config,
            )
        ).result
        assert result is not None, "Create vector name returned None"
        return result

    async def delete_vector_name(
        self,
        collection_name: str,
        vector_name: str,
        wait: bool = True,
        ordering: types.WriteOrdering | None = None,
        timeout: int | None = None,
        **kwargs: Any,
    ) -> types.UpdateResult:
        validate_kwargs(kwargs)
        result: types.UpdateResult | None = (
            await self.openapi_client.collections_api.delete_vector_name(
                collection_name=collection_name,
                vector_name=vector_name,
                wait=wait,
                ordering=ordering,
                timeout=timeout,
            )
        ).result
        assert result is not None, "Delete vector name returned None"
        return result

    async def list_snapshots(
        self, collection_name: str, **kwargs: Any
    ) -> list[types.SnapshotDescription]:
        validate_kwargs(kwargs)
        snapshots = (
            await self.openapi_client.snapshots_api.list_snapshots(
                collection_name=collection_name
            )
        ).result
        assert snapshots is not None, "List snapshots API returned None result"
        return snapshots

    async def create_snapshot(
        self, collection_name: str, wait: bool = True, **kwargs: Any
    ) -> types.SnapshotDescription | None:
        validate_kwargs(kwargs)
        return (
            await self.openapi_client.snapshots_api.create_snapshot(
                collection_name=collection_name, wait=wait
            )
        ).result

    async def delete_snapshot(
        self, collection_name: str, snapshot_name: str, wait: bool = True, **kwargs: Any
    ) -> bool | None:
        validate_kwargs(kwargs)
        return (
            await self.openapi_client.snapshots_api.delete_snapshot(
                collection_name=collection_name, snapshot_name=snapshot_name, wait=wait
            )
        ).result

    async def list_full_snapshots(
        self, **kwargs: Any
    ) -> list[types.SnapshotDescription]:
        validate_kwargs(kwargs)
        snapshots = (
            await self.openapi_client.snapshots_api.list_full_snapshots()
        ).result
        assert snapshots is not None, "List full snapshots API returned None result"
        return snapshots

    async def create_full_snapshot(
        self, wait: bool = True, **kwargs: Any
    ) -> types.SnapshotDescription:
        validate_kwargs(kwargs)
        snapshot = (
            await self.openapi_client.snapshots_api.create_full_snapshot(wait=wait)
        ).result
        assert snapshot is not None, "Create full snapshot returned None result"
        return snapshot

    async def delete_full_snapshot(
        self, snapshot_name: str, wait: bool = True, **kwargs: Any
    ) -> bool | None:
        validate_kwargs(kwargs)
        return (
            await self.openapi_client.snapshots_api.delete_full_snapshot(
                snapshot_name=snapshot_name, wait=wait
            )
        ).result

    async def recover_snapshot(
        self,
        collection_name: str,
        location: str,
        api_key: str | None = None,
        checksum: str | None = None,
        priority: types.SnapshotPriority | None = None,
        wait: bool = True,
        **kwargs: Any,
    ) -> bool | None:
        validate_kwargs(kwargs)
        return (
            await self.openapi_client.snapshots_api.recover_from_snapshot(
                collection_name=collection_name,
                wait=wait,
                snapshot_recover=models.SnapshotRecover(
                    location=location,
                    priority=priority,
                    checksum=checksum,
                    api_key=api_key,
                ),
            )
        ).result

    async def list_shard_snapshots(
        self, collection_name: str, shard_id: int, **kwargs: Any
    ) -> list[types.SnapshotDescription]:
        validate_kwargs(kwargs)
        snapshots = (
            await self.openapi_client.snapshots_api.list_shard_snapshots(
                collection_name=collection_name, shard_id=shard_id
            )
        ).result
        assert snapshots is not None, "List snapshots API returned None result"
        return snapshots

    async def create_shard_snapshot(
        self, collection_name: str, shard_id: int, wait: bool = True, **kwargs: Any
    ) -> types.SnapshotDescription | None:
        validate_kwargs(kwargs)
        return (
            await self.openapi_client.snapshots_api.create_shard_snapshot(
                collection_name=collection_name, shard_id=shard_id, wait=wait
            )
        ).result

    async def delete_shard_snapshot(
        self,
        collection_name: str,
        shard_id: int,
        snapshot_name: str,
        wait: bool = True,
        **kwargs: Any,
    ) -> bool | None:
        validate_kwargs(kwargs)
        return (
            await self.openapi_client.snapshots_api.delete_shard_snapshot(
                collection_name=collection_name,
                shard_id=shard_id,
                snapshot_name=snapshot_name,
                wait=wait,
            )
        ).result

    async def recover_shard_snapshot(
        self,
        collection_name: str,
        shard_id: int,
        location: str,
        api_key: str | None = None,
        checksum: str | None = None,
        priority: types.SnapshotPriority | None = None,
        wait: bool = True,
        **kwargs: Any,
    ) -> bool | None:
        validate_kwargs(kwargs)
        return (
            await self.openapi_client.snapshots_api.recover_shard_from_snapshot(
                collection_name=collection_name,
                shard_id=shard_id,
                wait=wait,
                shard_snapshot_recover=models.ShardSnapshotRecover(
                    location=location,
                    priority=priority,
                    checksum=checksum,
                    api_key=api_key,
                ),
            )
        ).result

    async def get_optimizations(
        self, collection_name: str, completed_limit: int | None = None, **kwargs: Any
    ) -> types.OptimizationsResponse:
        validate_kwargs(kwargs)
        result = (
            await self.http.collections_api.get_optimizations(
                collection_name=collection_name, completed_limit=completed_limit
            )
        ).result
        assert result is not None, "Get optimizations returned None"
        return result

class AsyncQdrantClient(AsyncQdrantRemote):
    """Async entry point to communicate with a Qdrant service via REST API (HTTP only).

    Async HTTP data-plane client with the familiar Qdrant client interface. It
    only supports REST transport: no gRPC, numpy, or local (in-memory) mode.
    """

    def __init__(
        self,
        location: str | None = None,
        url: str | None = None,
        port: int | None = 6333,
        grpc_port: int = 6334,
        prefer_grpc: bool = False,
        https: bool | None = None,
        api_key: str | None = None,
        prefix: str | None = None,
        timeout: int | None = None,
        host: str | None = None,
        path: str | None = None,
        force_disable_check_same_thread: bool = False,
        grpc_options: dict[str, Any] | None = None,
        auth_token_provider: Callable[[], str]
        | Callable[[], Awaitable[str]]
        | None = None,
        cloud_inference: bool = False,
        local_inference_batch_size: int | None = None,
        check_compatibility: bool = True,
        max_retries: int = 3,
        pool_size: int | None = None,
        headers: dict[str, str] | None = None,
        **kwargs: Any,
    ):
        if location == ":memory:" or path is not None:
            raise ValueError(
                "qdrant-http-client is HTTP-only and does not support local "
                "(in-memory) Qdrant instances. Use `location`/`url`/`host` to "
                "point at a running Qdrant server instead."
            )
        if sum(value is not None for value in (location, url, host, path)) > 1:
            raise ValueError(
                "Only one of <location>, <url>, <host> or <path> should be specified."
            )
        if cloud_inference:
            raise ValueError(
                "cloud_inference is not supported by qdrant-http-client "
                "because inference models are excluded."
            )

        if location is not None and url is None:
            url = location

        super().__init__(
            url=url,
            port=port,
            grpc_port=grpc_port,
            prefer_grpc=prefer_grpc,
            https=https,
            api_key=api_key,
            prefix=prefix,
            timeout=timeout,
            host=host,
            grpc_options=grpc_options,
            auth_token_provider=auth_token_provider,
            check_compatibility=check_compatibility,
            max_retries=max_retries,
            pool_size=pool_size,
            headers=headers,
            **kwargs,
        )
