import httpx
import pytest

from qdrant_http_client import AsyncQdrantClient, models


async def make_client(transport, **kwargs) -> AsyncQdrantClient:
    return AsyncQdrantClient(
        url="http://localhost:6333",
        check_compatibility=False,
        transport=transport,
        **kwargs,
    )


@pytest.mark.asyncio
async def test_create_collection(transport):
    requests = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return transport.handler(request)

    client = await make_client(httpx.MockTransport(handler))
    result = await client.create_collection(
        collection_name="test_collection",
        vectors_config=models.VectorParams(size=4, distance=models.Distance.COSINE),
    )
    assert result is True
    req = requests[-1]
    assert req.method == "PUT"
    assert req.url.path == "/collections/test_collection"
    body = req.read().decode()
    assert '"distance":"Cosine"' in body
    await client.close()


@pytest.mark.asyncio
async def test_upsert(transport):
    requests = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return transport.handler(request)

    client = await make_client(httpx.MockTransport(handler))
    result = await client.upsert(
        collection_name="test_collection",
        points=[models.PointStruct(id=1, vector=[0.1, 0.2, 0.3, 0.4])],
    )
    assert result.status == models.UpdateStatus.COMPLETED
    body = requests[-1].read().decode()
    assert '"id":1' in body
    await client.close()


@pytest.mark.asyncio
async def test_async_upload_points_is_awaitable(transport):
    client = await make_client(transport)
    await client.upload_points(
        collection_name="test_collection",
        points=[models.PointStruct(id=1, vector=[0.1, 0.2])],
    )
    await client.close()


@pytest.mark.asyncio
async def test_query_points(transport):
    requests = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return transport.handler(request)

    client = await make_client(httpx.MockTransport(handler))
    resp = await client.query_points(
        collection_name="test_collection",
        query=[0.1, 0.2, 0.3, 0.4],
        query_filter=models.Filter(
            must=[
                models.FieldCondition(
                    key="city", match=models.MatchValue(value="London")
                )
            ]
        ),
    )
    assert resp.points[0].id == 1
    assert resp.points[0].score == 0.8
    body = requests[-1].read().decode()
    assert '"filter"' in body
    await client.close()


@pytest.mark.asyncio
async def test_scroll_and_count(transport):
    client = await make_client(transport)
    points, _ = await client.scroll(collection_name="test_collection", limit=5)
    assert len(points) == 1
    assert (await client.count(collection_name="test_collection")).count == 10
    await client.close()


@pytest.mark.asyncio
async def test_error_propagation(transport):
    client = await make_client(transport)
    from qdrant_http_client import UnexpectedResponse

    with pytest.raises(UnexpectedResponse) as exc:
        await client.create_collection(
            collection_name="missing",
            vectors_config=models.VectorParams(size=4, distance=models.Distance.COSINE),
        )
    assert exc.value.status_code == 404
    await client.close()


@pytest.mark.asyncio
async def test_api_key_header(transport):
    requests = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return transport.handler(request)

    client = await make_client(httpx.MockTransport(handler), api_key="secret")
    await client.get_collections()
    assert requests[-1].headers.get("api-key") == "secret"
    await client.close()


@pytest.mark.asyncio
async def test_async_token_provider(transport):
    requests = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return transport.handler(request)

    async def get_token():
        return "async-tok"

    client = await make_client(
        httpx.MockTransport(handler), auth_token_provider=get_token
    )
    await client.get_collections()
    assert requests[-1].headers.get("Authorization") == "Bearer async-tok"
    await client.close()
