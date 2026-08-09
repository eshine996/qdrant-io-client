"""End-to-end behavior tests ported from the official qdrant-client test suite.

These exercise the same high-level client flows the official tests cover
(test_qdrant_client.py / test_async_qdrant_client.py), against the mock
Qdrant API surface defined in conftest.build_handler().
"""

import json

import httpx
import pytest

from qdrant_http_client import AsyncQdrantClient, QdrantClient, models
from qdrant_http_client.common.client_exceptions import ResourceExhaustedResponse


def make_client(transport, **kwargs) -> QdrantClient:
    return QdrantClient(
        url="http://localhost:6333",
        check_compatibility=False,
        transport=transport,
        **kwargs,
    )


def recorded(recorded_transport):
    """Client wrapping a recorded transport."""
    return make_client(httpx.MockTransport(recorded_transport.handler))


# ---------------------------------------------------------------------------
# collections
# ---------------------------------------------------------------------------


def test_collection_exists(transport):
    client = make_client(transport)
    assert client.collection_exists("test_collection") is True
    assert client.collection_exists("missing") is False


def test_recreate_collection_does_delete_then_create(recorded_transport):
    client = recorded(recorded_transport)
    client.recreate_collection(
        collection_name="test_collection",
        vectors_config=models.VectorParams(size=4, distance=models.Distance.COSINE),
    )
    assert [r.method for r in recorded_transport.requests] == ["DELETE", "PUT"]


def test_update_collection_patch(recorded_transport):
    client = recorded(recorded_transport)
    client.update_collection(
        collection_name="test_collection",
        vectors_config={
            "image": models.VectorParamsDiff(hnsw_config=models.HnswConfigDiff(m=32))
        },
    )
    req = recorded_transport.requests[-1]
    assert req.method == "PATCH"
    body = json.loads(req.content)
    assert body["vectors"]["image"]["hnsw_config"]["m"] == 32


def test_get_collections_and_aliases(transport):
    client = make_client(transport)
    resp = client.get_collections()
    assert [c.name for c in resp.collections] == ["test_collection"]
    aliases = client.get_aliases()
    assert aliases.aliases[0].alias_name == "alias1"
    coll_aliases = client.get_collection_aliases("test_collection")
    assert coll_aliases.aliases[0].collection_name == "test_collection"


def test_update_collection_aliases(recorded_transport):
    client = recorded(recorded_transport)
    client.update_collection_aliases(
        change_aliases_operations=[
            models.CreateAliasOperation(
                create_alias=models.CreateAlias(
                    collection_name="test_collection", alias_name="alias1"
                )
            )
        ]
    )
    req = recorded_transport.requests[-1]
    assert req.method == "POST"
    assert req.url.path == "/collections/aliases"
    body = json.loads(req.content)
    assert body["actions"][0]["create_alias"]["alias_name"] == "alias1"


def test_payload_index_lifecycle(recorded_transport):
    client = recorded(recorded_transport)
    client.create_payload_index(
        collection_name="test_collection",
        field_name="city",
        field_schema=models.PayloadSchemaType.KEYWORD,
    )
    req = recorded_transport.requests[-1]
    assert req.method == "PUT"
    assert req.url.path == "/collections/test_collection/index"
    body = json.loads(req.content)
    assert body["field_name"] == "city"
    assert body["field_schema"] == "keyword"

    client.delete_payload_index(collection_name="test_collection", field_name="city")
    assert recorded_transport.requests[-1].method == "DELETE"
    assert (
        recorded_transport.requests[-1].url.path
        == "/collections/test_collection/index/city"
    )


def test_collection_optimizations(transport):
    client = make_client(transport)
    opts = client.get_optimizations("test_collection")
    assert opts.summary.idle_segments == 1


# ---------------------------------------------------------------------------
# points
# ---------------------------------------------------------------------------


def test_batch_upsert(recorded_transport):
    client = recorded(recorded_transport)
    client.upsert(
        collection_name="test_collection",
        points=models.Batch(
            ids=[1, 2],
            vectors=[[0.1, 0.2, 0.3, 0.4], [0.5, 0.6, 0.7, 0.8]],
            payloads=[{"city": "London"}, {"city": "Paris"}],
        ),
    )
    req = recorded_transport.requests[-1]
    assert req.method == "PUT"
    body = json.loads(req.content)
    assert "batch" in body
    assert body["batch"]["ids"] == [1, 2]


def test_query_points_with_payload_whitelist(recorded_transport):
    client = recorded(recorded_transport)
    client.query_points(
        collection_name="test_collection",
        query=[0.1, 0.2, 0.3, 0.4],
        with_payload=["city"],
        with_vectors=False,
        limit=3,
    )
    body = json.loads(recorded_transport.requests[-1].content)
    assert body["with_payload"] == ["city"]
    assert body["with_vector"] is False
    assert body["limit"] == 3


def test_query_points_read_consistency_query_param(recorded_transport):
    client = recorded(recorded_transport)
    client.query_points(
        collection_name="test_collection",
        query=[0.1, 0.2, 0.3, 0.4],
        consistency=models.ReadConsistencyType.MAJORITY,
    )
    params = dict(recorded_transport.requests[-1].url.params)
    assert params.get("consistency") == "majority"


def test_query_points_groups(recorded_transport):
    client = recorded(recorded_transport)
    resp = client.query_points_groups(
        collection_name="test_collection",
        group_by="rand_digit",
        query=[0.1, 0.2, 0.3, 0.4],
        limit=4,
    )
    assert len(resp.groups) == 1
    assert resp.groups[0].id == 3
    body = json.loads(recorded_transport.requests[-1].content)
    assert body["group_by"] == "rand_digit"
    assert body["limit"] == 4


def test_query_batch_points(transport):
    client = make_client(transport)
    resp = client.query_batch_points(
        collection_name="test_collection",
        requests=[
            models.QueryRequest(query=[0.1, 0.2, 0.3, 0.4], limit=5),
            models.QueryRequest(query=[0.4, 0.3, 0.2, 0.1], limit=5),
        ],
    )
    assert len(resp) == 2
    assert resp[0].points[0].id == 1


def test_facet(recorded_transport):
    client = recorded(recorded_transport)
    resp = client.facet(
        collection_name="test_collection",
        key="city",
        facet_filter=models.Filter(
            must=[
                models.FieldCondition(
                    key="rand_digit", match=models.MatchValue(value=3)
                )
            ]
        ),
        limit=5,
        exact=True,
    )
    assert resp.hits[0].value == "London"
    assert resp.hits[0].count == 10
    body = json.loads(recorded_transport.requests[-1].content)
    assert body["key"] == "city"
    assert body["exact"] is True
    assert body["limit"] == 5


def test_scroll_with_offset(recorded_transport):
    client = recorded(recorded_transport)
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
        offset=1,
    )
    assert len(points) == 1
    assert next_offset is None
    body = json.loads(recorded_transport.requests[-1].content)
    assert body["offset"] == 1
    assert body["limit"] == 5


def test_set_payload_filter_points(recorded_transport):
    client = recorded(recorded_transport)
    client.set_payload(
        collection_name="test_collection",
        payload={"color": "red"},
        points=models.Filter(
            must=[models.FieldCondition(key="rand_digit", range=models.Range(gte=5))]
        ),
    )
    body = json.loads(recorded_transport.requests[-1].content)
    assert body["payload"] == {"color": "red"}
    assert "filter" in body


def test_delete_payload_and_clear(recorded_transport):
    client = recorded(recorded_transport)
    client.delete_payload(
        collection_name="test_collection", keys=["color"], points=[1, 2]
    )
    body = json.loads(recorded_transport.requests[-1].content)
    assert body["keys"] == ["color"]
    assert body["points"] == [1, 2]

    client.clear_payload(collection_name="test_collection", points_selector=[1, 2])
    assert json.loads(recorded_transport.requests[-1].content)["points"] == [1, 2]


def test_update_vectors(recorded_transport):
    client = recorded(recorded_transport)
    client.update_vectors(
        collection_name="test_collection",
        points=[models.PointVectors(id=1, vector=[1.0, 1.0, 1.0, 1.0])],
    )
    req = recorded_transport.requests[-1]
    assert req.method == "PUT"
    assert req.url.path == "/collections/test_collection/points/vectors"
    body = json.loads(req.content)
    assert body["points"][0]["id"] == 1


def test_delete_vectors(recorded_transport):
    client = recorded(recorded_transport)
    client.delete_vectors(
        collection_name="test_collection",
        vectors=[""],
        points=models.Filter(
            must=[models.FieldCondition(key="rand_digit", range=models.Range(gte=1))]
        ),
    )
    req = recorded_transport.requests[-1]
    assert req.method == "POST"
    assert req.url.path == "/collections/test_collection/points/vectors/delete"
    body = json.loads(req.content)
    assert body["vector"] == [""]


def test_batch_update_points_with_ordering(recorded_transport):
    client = recorded(recorded_transport)
    point = models.PointStruct(id=1, vector=[1.0, 2.0])
    operations = [
        models.UpsertOperation(upsert=models.PointsList(points=[point])),
        models.DeleteOperation(delete=models.PointIdsList(points=[2])),
        models.SetPayloadOperation(
            set_payload=models.SetPayload(payload={"a": 1}, points=[1])
        ),
        models.DeleteVectorsOperation(
            delete_vectors=models.DeleteVectors(points=[3], vector=[""])
        ),
    ]
    result = client.batch_update_points(
        collection_name="test_collection",
        update_operations=operations,
        ordering=models.WriteOrdering.STRONG,
    )
    assert len(result) == 2
    req = recorded_transport.requests[-1]
    assert req.method == "POST"
    assert req.url.path == "/collections/test_collection/points/batch"
    assert dict(req.url.params).get("ordering") == "strong"
    body = json.loads(req.content)
    assert len(body["operations"]) == 4


def test_sparse_vector_upsert_and_query(recorded_transport):
    client = recorded(recorded_transport)
    client.upsert(
        collection_name="test_collection",
        points=[
            models.PointStruct(
                id=1,
                vector={
                    "text": models.SparseVector(
                        indices=[1, 2, 3], values=[1.0, 2.0, 3.0]
                    )
                },
            )
        ],
    )
    body = json.loads(recorded_transport.requests[-1].content)
    assert body["points"][0]["vector"] == {
        "text": {"indices": [1, 2, 3], "values": [1.0, 2.0, 3.0]}
    }

    client.query_points(
        collection_name="test_collection",
        query=models.SparseVector(indices=[1, 2], values=[0.5, 0.5]),
        using="text",
    )
    body = json.loads(recorded_transport.requests[-1].content)
    assert body["query"] == {"indices": [1, 2], "values": [0.5, 0.5]}
    assert body["using"] == "text"


def test_empty_vector_config(recorded_transport):
    client = recorded(recorded_transport)
    client.create_collection(collection_name="test_collection", vectors_config={})
    body = json.loads(recorded_transport.requests[-1].content)
    assert body["vectors"] == {}


# ---------------------------------------------------------------------------
# snapshots
# ---------------------------------------------------------------------------


def test_snapshot_lifecycle(transport):
    client = make_client(transport)
    snap = client.create_snapshot(collection_name="test_collection")
    assert snap is not None and snap.name == "snap-0"
    snaps = client.list_snapshots(collection_name="test_collection")
    assert len(snaps) == 1
    assert (
        client.delete_snapshot(
            collection_name="test_collection", snapshot_name="snap-0"
        )
        is True
    )


def test_full_snapshot_lifecycle(transport):
    client = make_client(transport)
    snap = client.create_full_snapshot()
    assert snap.name == "full-0"
    assert len(client.list_full_snapshots()) == 1
    assert client.delete_full_snapshot("full-0") is True


def test_shard_snapshot_lifecycle(transport):
    client = make_client(transport)
    snap = client.create_shard_snapshot(collection_name="test_collection", shard_id=0)
    assert snap.name == "shard-0"
    assert (
        len(client.list_shard_snapshots(collection_name="test_collection", shard_id=0))
        == 1
    )
    assert client.delete_shard_snapshot("test_collection", 0, "shard-0") is True


# ---------------------------------------------------------------------------
# rate limiting (official test_upsert_hits_write_rate_limit / read rate limit)
# ---------------------------------------------------------------------------


def test_upsert_rate_limit_raises_resource_exhausted():
    def handler(request):
        if request.url.path == "/collections/test_collection/points":
            return httpx.Response(
                429,
                headers={"Retry-After": "1"},
                json={"status": {"error": "rate limited"}},
                request=request,
            )
        return httpx.Response(404, json={"status": {"error": "nf"}}, request=request)

    client = make_client(httpx.MockTransport(handler))
    with pytest.raises(ResourceExhaustedResponse) as exc:
        client.upsert(
            collection_name="test_collection",
            points=[models.PointStruct(id=1, vector=[0.1, 0.2, 0.3, 0.4])],
        )
    assert exc.value.retry_after_s == 1


# ---------------------------------------------------------------------------
# async counterparts (official test_async_qdrant_client)
# ---------------------------------------------------------------------------


def _async_client(transport, **kwargs) -> AsyncQdrantClient:
    return AsyncQdrantClient(
        url="http://localhost:6333",
        check_compatibility=False,
        transport=transport,
        **kwargs,
    )


@pytest.mark.asyncio
async def test_async_full_flow(transport):
    client = _async_client(transport)
    assert (
        await client.create_collection(
            "test_collection",
            models.VectorParams(size=4, distance=models.Distance.COSINE),
        )
        is True
    )
    assert await client.collection_exists("test_collection") is True
    assert (
        await client.upsert(
            "test_collection", [models.PointStruct(id=1, vector=[0.1, 0.2, 0.3, 0.4])]
        )
    ).status == "completed"
    resp = await client.query_points(
        "test_collection", query=[0.1, 0.2, 0.3, 0.4], with_payload=["city"]
    )
    assert resp.points[0].payload["city"] == "London"
    points, _ = await client.scroll("test_collection", limit=5)
    assert len(points) == 1
    assert (await client.count("test_collection")).count == 10
    groups = await client.query_points_groups(
        "test_collection", group_by="rand_digit", query=[0.1, 0.2, 0.3, 0.4]
    )
    assert groups.groups[0].id == 3
    await client.update_collection_aliases(
        [
            models.CreateAliasOperation(
                create_alias=models.CreateAlias(
                    collection_name="test_collection", alias_name="alias1"
                )
            )
        ]
    )
    snap = await client.create_snapshot("test_collection")
    assert snap.name == "snap-0"
    assert len(await client.list_snapshots("test_collection")) == 1
    assert await client.delete_snapshot("test_collection", "snap-0") is True
    await client.delete("test_collection", points_selector=[1, 2])
    await client.set_payload("test_collection", {"k": "v"}, points=[1])
    await client.delete_payload("test_collection", ["k"], points=[1])
    await client.clear_payload("test_collection", points_selector=[1])
    assert await client.delete_collection("test_collection") is True
    await client.close()


@pytest.mark.asyncio
async def test_async_batch_and_groups(recorded_transport):
    client = _async_client(httpx.MockTransport(recorded_transport.handler))
    resp = await client.query_batch_points(
        "test_collection",
        [
            models.QueryRequest(query=[0.1, 0.2, 0.3, 0.4]),
            models.QueryRequest(query=[0.4, 0.3, 0.2, 0.1]),
        ],
    )
    assert len(resp) == 2
    await client.close()
