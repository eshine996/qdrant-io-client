import httpx
import pytest

from qdrant_http_client import QdrantClient, models
from qdrant_http_client.common.client_exceptions import ResourceExhaustedResponse


def make_client(transport, **kwargs) -> QdrantClient:
    return QdrantClient(
        url="http://localhost:6333",
        check_compatibility=False,
        transport=transport,
        **kwargs,
    )


def test_create_collection_sends_put_with_vectors_config(transport):
    requests = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return transport.handler(request)

    client = make_client(httpx.MockTransport(handler))
    result = client.create_collection(
        collection_name="test_collection",
        vectors_config=models.VectorParams(size=4, distance=models.Distance.COSINE),
    )
    assert result is True
    req = requests[-1]
    assert req.method == "PUT"
    assert req.url.path == "/collections/test_collection"
    body = req.read().decode()
    assert '"size":4' in body
    assert '"distance":"Cosine"' in body


def test_create_collection_with_named_vectors(transport):
    requests = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return transport.handler(request)

    client = make_client(httpx.MockTransport(handler))
    client.create_collection(
        collection_name="test_collection",
        vectors_config={
            "image": models.VectorParams(size=4, distance=models.Distance.DOT),
            "text": models.VectorParams(size=8, distance=models.Distance.COSINE),
        },
    )
    body = requests[-1].read().decode()
    assert '"image":{"size":4' in body
    assert '"text":{"size":8' in body


def test_upsert_sends_point_struct(transport):
    requests = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return transport.handler(request)

    client = make_client(httpx.MockTransport(handler))
    result = client.upsert(
        collection_name="test_collection",
        points=[
            models.PointStruct(
                id=1, vector=[0.1, 0.2, 0.3, 0.4], payload={"city": "London"}
            ),
            models.PointStruct(id=2, vector=[0.5, 0.6, 0.7, 0.8]),
        ],
    )
    assert result.status == models.UpdateStatus.COMPLETED
    assert result.operation_id == 1
    req = requests[-1]
    assert req.method == "PUT"
    assert req.url.path == "/collections/test_collection/points"
    body = req.read().decode()
    assert '"id":1' in body
    assert '"vector":[0.1,0.2,0.3,0.4]' in body
    assert '"city":"London"' in body


def test_query_points_with_filter(transport):
    requests = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return transport.handler(request)

    client = make_client(httpx.MockTransport(handler))
    resp = client.query_points(
        collection_name="test_collection",
        query=[0.1, 0.2, 0.3, 0.4],
        query_filter=models.Filter(
            must=[
                models.FieldCondition(
                    key="city", match=models.MatchValue(value="London")
                )
            ]
        ),
        limit=5,
    )
    assert len(resp.points) == 1
    assert resp.points[0].id == 1
    assert resp.points[0].score == 0.8
    assert resp.points[0].payload["city"] == "London"
    req = requests[-1]
    assert req.url.path == "/collections/test_collection/points/query"
    body = req.read().decode()
    assert '"limit":5' in body
    assert '"filter":{"must":[{"key":"city","match":{"value":"London"}}]}' in body


def test_query_points_by_id(transport):
    client = make_client(transport)
    resp = client.query_points(collection_name="test_collection", query=1)
    assert resp.points[0].id == 1


def test_scroll(transport):
    client = make_client(transport)
    points, next_offset = client.scroll(
        collection_name="test_collection",
        scroll_filter=models.Filter(
            must=[
                models.FieldCondition(
                    key="city", match=models.MatchValue(value="London")
                )
            ]
        ),
        limit=5,
    )
    assert len(points) == 1
    assert points[0].payload == {"city": "London"}
    assert next_offset is None


def test_count(transport):
    client = make_client(transport)
    assert client.count(collection_name="test_collection").count == 10


def test_retrieve(transport):
    client = make_client(transport)
    records = client.retrieve(collection_name="test_collection", ids=[1, 2])
    assert len(records) == 1
    assert records[0].id == 1
    assert records[0].vector == [0.1, 0.2, 0.3, 0.4]


def test_delete_points(transport):
    requests = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return transport.handler(request)

    client = make_client(httpx.MockTransport(handler))
    result = client.delete(collection_name="test_collection", points_selector=[1, 2, 3])
    assert result.operation_id == 2
    body = requests[-1].read().decode()
    assert '"points":[1,2,3]' in body


def test_get_collections(transport):
    client = make_client(transport)
    resp = client.get_collections()
    assert [c.name for c in resp.collections] == ["test_collection"]


def test_get_collection(transport):
    client = make_client(transport)
    info = client.get_collection("test_collection")
    assert info.points_count == 10
    assert info.config.params.vectors.size == 4  # type: ignore[union-attr]


def test_delete_collection(transport):
    client = make_client(transport)
    assert client.delete_collection("test_collection") is True


def test_404_raises_unexpected_response(transport):
    client = QdrantClient(
        url="http://localhost:6333", check_compatibility=False, transport=transport
    )
    from qdrant_http_client import UnexpectedResponse

    with pytest.raises(UnexpectedResponse) as exc:
        client.create_collection(
            collection_name="missing",
            vectors_config=models.VectorParams(size=4, distance=models.Distance.COSINE),
        )
    assert exc.value.status_code == 404
    assert exc.value.structured()["status"]["error"].startswith("not found")


def test_429_raises_resource_exhausted(transport):
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/collections/test_collection/points":
            return httpx.Response(
                429,
                headers={"Retry-After": "2"},
                json={"status": {"error": "rate limited"}},
                request=request,
            )
        return transport.handler(request)

    client = make_client(httpx.MockTransport(handler))
    from qdrant_http_client.common.client_exceptions import ResourceExhaustedResponse

    with pytest.raises(ResourceExhaustedResponse) as exc:
        client.upsert(
            collection_name="test_collection",
            points=[models.PointStruct(id=1, vector=[0.1, 0.2, 0.3, 0.4])],
        )
    assert exc.value.retry_after_s == 2


def test_api_key_sent_as_header(transport):
    requests = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return transport.handler(request)

    client = make_client(httpx.MockTransport(handler), api_key="secret-key")
    client.get_collections()
    assert requests[-1].headers.get("api-key") == "secret-key"


def test_auth_token_provider_sets_bearer(transport):
    requests = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return transport.handler(request)

    client = make_client(
        httpx.MockTransport(handler), auth_token_provider=lambda: "tok-123"
    )
    client.get_collections()
    assert requests[-1].headers.get("Authorization") == "Bearer tok-123"


def test_local_mode_not_supported():
    with pytest.raises(ValueError, match="HTTP-only"):
        QdrantClient(location=":memory:", check_compatibility=False)


def test_prefer_grpc_rejected():
    with pytest.raises(ValueError, match="HTTP-only"):
        QdrantClient(url="localhost:6333", prefer_grpc=True, check_compatibility=False)


def test_upload_points_batches(transport):
    requests = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return transport.handler(request)

    client = make_client(httpx.MockTransport(handler))
    client.upload_points(
        collection_name="test_collection",
        points=[
            models.PointStruct(id=i, vector=[0.1, 0.2, 0.3, 0.4], payload={"i": i})
            for i in range(10)
        ],
        batch_size=4,
        max_retries=1,
    )
    # 10 points / 4 per batch => 3 batches
    upserts = [
        r for r in requests if r.url.path == "/collections/test_collection/points"
    ]
    assert len(upserts) == 3


def test_upload_collection_validates_lengths_and_named_vectors(transport):
    requests = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return transport.handler(request)

    client = make_client(httpx.MockTransport(handler))
    with pytest.raises(ValueError, match="same length"):
        client.upload_collection(
            collection_name="test_collection",
            vectors=[[0.1], [0.2]],
            payload=[{"id": 1}],
        )

    client.upload_collection(
        collection_name="test_collection",
        vectors={"image": [[0.1], [0.2]], "text": [[0.3], [0.4]]},
    )
    body = requests[-1].read().decode()
    assert '"vector":{"image":[0.1],"text":[0.3]}' in body


def test_upload_rejects_invalid_batch_size(transport):
    client = make_client(transport)
    with pytest.raises(ValueError, match="batch_size"):
        client.upload_points(collection_name="test_collection", points=[], batch_size=0)


def test_raw_api_request_with_type_none_returns_parsed_json(transport):
    """Endpoints annotated with `file = None` (e.g. snapshot download) pass
    type_=None; parse_as_type must return the JSON payload instead of trying
    to parse it into a pydantic model. Regression test for parse_as_type(None)."""
    from qdrant_http_client.http import ApiClient

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/collections/test_collection/snapshots/snap1":
            return httpx.Response(200, json={"snapshot": "meta"}, request=request)
        return transport.handler(request)

    client = ApiClient(
        host="http://localhost:6333", transport=httpx.MockTransport(handler)
    )
    try:
        result = client.request(
            type_=None,
            method="GET",
            url="/collections/{collection_name}/snapshots/{snapshot_name}",
            path_params={
                "collection_name": "test_collection",
                "snapshot_name": "snap1",
            },
        )
    finally:
        client.close()
    assert result == b'{"snapshot":"meta"}'


def test_raw_api_returns_text_and_bytes(transport):
    from qdrant_http_client.http import SyncApis

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/healthz":
            return httpx.Response(200, text="healthz check passed", request=request)
        return httpx.Response(200, content=b"snapshot-bytes", request=request)

    api = SyncApis(host="http://localhost:6333", transport=httpx.MockTransport(handler))
    try:
        assert not hasattr(api, "service_api")
        assert (
            api.client.request(type_=str, method="GET", url="/healthz")
            == "healthz check passed"
        )
        assert (
            api.client.request(type_=bytes, method="GET", url="/snapshot")
            == b"snapshot-bytes"
        )
    finally:
        api.close()


def test_upload_max_retries_is_bounded(recorded_transport):
    requests = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(
            429,
            headers={"Retry-After": "0"},
            json={"status": {"error": "rate limited"}},
            request=request,
        )

    client = make_client(httpx.MockTransport(handler), max_retries=2)
    with pytest.raises(ResourceExhaustedResponse):
        client.upload_points(
            collection_name="test_collection",
            points=[models.PointStruct(id=1, vector=[0.1, 0.2, 0.3, 0.4])],
        )
    assert len(requests) == 2


def test_constructor_rejects_multiple_connection_targets():
    with pytest.raises(ValueError, match="Only one of"):
        QdrantClient(
            location="http://a",
            url="http://b",
            check_compatibility=False,
        )


def test_sync_constructor_rejects_async_token_provider():
    async def token_provider():
        return "token"

    with pytest.raises(ValueError, match="synchronous auth_token_provider"):
        QdrantClient(
            url="http://localhost:6333",
            auth_token_provider=token_provider,
            check_compatibility=False,
        )


def test_unknown_arguments_are_rejected(transport):
    client = make_client(transport)
    with pytest.raises(TypeError, match="Unknown arguments"):
        client.get_collections(typo=True)
    with pytest.raises(TypeError, match="Unknown arguments"):
        client.upsert(
            collection_name="test_collection",
            points=[],
            typo=True,
        )
