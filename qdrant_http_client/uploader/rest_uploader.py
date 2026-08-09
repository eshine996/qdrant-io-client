from collections.abc import Iterable
from time import sleep
from typing import Any
from uuid import uuid4

from qdrant_http_client import models as rest
from qdrant_http_client.common.client_exceptions import ResourceExhaustedResponse
from qdrant_http_client.common.client_warnings import show_warning
from qdrant_http_client.conversions import common_types as types
from qdrant_http_client.http import SyncApis
from qdrant_http_client.uploader.uploader import BaseUploader

type UploadBatch = tuple[
    Iterable[rest.ExtendedPointId] | None,
    Iterable[types.VectorStruct],
    Iterable[types.Payload | None] | None,
]


def upload_batch(
    openapi_client: SyncApis,
    collection_name: str,
    batch: UploadBatch,
    max_retries: int,
    shard_key_selector: rest.ShardKeySelector | None,  # type: ignore[name-defined]
    update_filter: rest.Filter | None,  # type: ignore[name-defined]
    update_mode: rest.UpdateMode | None = None,  # type: ignore[name-defined]
    wait: bool = False,
) -> bool:
    ids_batch, vectors_batch, payload_batch = batch
    vectors_list = list(vectors_batch)
    ids_list = None if ids_batch is None else list(ids_batch)
    payload_list = None if payload_batch is None else list(payload_batch)
    if ids_list is not None and len(ids_list) != len(vectors_list):
        raise ValueError("ids must have the same length as vectors")
    if payload_list is not None and len(payload_list) != len(vectors_list):
        raise ValueError("payload must have the same length as vectors")
    if not vectors_list:
        raise ValueError("vectors must not be empty")

    ids: Iterable[rest.ExtendedPointId] = (
        [str(uuid4()) for _ in range(len(vectors_list))]
        if ids_list is None
        else ids_list
    )
    payloads: Iterable[types.Payload | None] = (
        [None] * len(vectors_list) if payload_list is None else payload_list
    )

    points = [
        rest.PointStruct(
            id=idx,
            vector=vector or {},
            payload=payload,
        )
        for idx, vector, payload in zip(ids, vectors_list, payloads, strict=True)
    ]

    if max_retries < 1:
        raise ValueError("max_retries must be at least 1")

    attempt = 0
    while attempt < max_retries:
        try:
            openapi_client.points_api.upsert_points(
                collection_name=collection_name,
                point_insert_operations=rest.PointsList(  # type: ignore[attr-defined]
                    points=points,
                    shard_key=shard_key_selector,
                    update_filter=update_filter,
                    update_mode=update_mode,
                ),
                wait=wait,
            )
            break
        except ResourceExhaustedResponse as ex:
            show_warning(
                message=(
                    "Batch upload failed due to rate limit. Waiting for "
                    f"{ex.retry_after_s} seconds before retrying..."
                ),
                category=UserWarning,
                stacklevel=7,
            )
            sleep(ex.retry_after_s)
            attempt += 1
            if attempt >= max_retries:
                raise

        except Exception:
            show_warning(
                message=f"Batch upload failed {attempt + 1} times. Retrying...",
                category=UserWarning,
                stacklevel=7,
            )

            if attempt >= max_retries - 1:
                raise

            attempt += 1
    return True


class RestBatchUploader(BaseUploader):
    def __init__(
        self,
        uri: str,
        collection_name: str,
        max_retries: int,
        wait: bool = False,
        shard_key_selector: types.ShardKeySelector | None = None,
        update_filter: types.Filter | None = None,
        update_mode: types.UpdateMode | None = None,
        **kwargs: Any,
    ):
        self.collection_name = collection_name
        self.openapi_client: SyncApis = SyncApis(host=uri, **kwargs)
        self.max_retries = max_retries
        self._wait = wait
        self._shard_key_selector = shard_key_selector
        self._update_filter = update_filter
        self._update_mode = update_mode

    @classmethod
    def start(
        cls,
        collection_name: str | None = None,
        uri: str = "http://localhost:6333",
        max_retries: int = 3,
        **kwargs: Any,
    ) -> "RestBatchUploader":
        if not collection_name:
            raise RuntimeError("Collection name could not be empty")
        return cls(
            uri=uri, collection_name=collection_name, max_retries=max_retries, **kwargs
        )

    def process(self, items: Iterable[Any]) -> Iterable[bool]:
        try:
            for batch in items:
                yield upload_batch(
                    self.openapi_client,
                    self.collection_name,
                    batch,
                    shard_key_selector=self._shard_key_selector,
                    max_retries=self.max_retries,
                    update_filter=self._update_filter,
                    update_mode=self._update_mode,
                    wait=self._wait,
                )
        finally:
            self.close()

    def close(self) -> None:
        self.openapi_client.close()
