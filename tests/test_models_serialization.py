"""Model serialization tests ported from the official qdrant-client test suite.

These are pure structural assertions (no server required) that pin the exact
JSON shapes sent to the REST API — ported from:
- tests/test_qdrant_client.py::test_has_id_condition
- tests/conversions/test_validate_conversions.py (UpdateOperation structures,
  flat filter, query request)
"""

import pytest

from qdrant_http_client import models
from qdrant_http_client.http.api.search_api import jsonable_encoder


def test_has_id_condition_serialization():
    """Official test_has_id_condition: has_id must serialize as a bare list."""
    flt = models.Filter(must=[models.HasIdCondition(has_id=[42, 43])])
    encoded = jsonable_encoder(flt)
    assert '"has_id":[42,43]' in encoded


def test_flat_filter_serialization():
    """Test must/should/must_not/min_should as single conditions."""
    flt = models.Filter(
        must=models.FieldCondition(key="mandatory", match=models.MatchValue(value=1)),
        should=models.FieldCondition(key="desirable", range=models.Range(lt=3.0)),
        must_not=models.HasIdCondition(has_id=[1, 2, 3]),
        min_should=models.MinShould(
            conditions=[
                models.FieldCondition(
                    key="at_least_one", values_count=models.ValuesCount(gte=1)
                ),
                models.FieldCondition(
                    key="fallback", match=models.MatchValue(value=42)
                ),
            ],
            min_count=1,
        ),
    )
    encoded = jsonable_encoder(flt)
    assert '"must":{"key":"mandatory","match":{"value":1}}' in encoded
    assert '"should":{"key":"desirable","range":{"lt":3.0}}' in encoded
    assert '"must_not":{"has_id":[1,2,3]}' in encoded
    assert '"min_should":{"conditions":[' in encoded
    assert '"min_count":1' in encoded


def test_match_variants():
    flt = models.Filter(
        should=[
            models.FieldCondition(key="a", match=models.MatchAny(any=[1, 2])),
            models.FieldCondition(key="b", match=models.MatchText(text="word")),
            models.FieldCondition(key="c", match=models.MatchValue(value="exact")),
        ]
    )
    encoded = jsonable_encoder(flt)
    assert '"any":[1,2]' in encoded
    assert '"text":"word"' in encoded
    assert '"value":"exact"' in encoded


def test_range_and_geo_conditions():
    flt = models.Filter(
        must=[
            models.FieldCondition(key="n", range=models.Range(gte=0.5, lt=1.0)),
            models.FieldCondition(
                key="loc",
                geo_radius=models.GeoRadius(
                    center=models.GeoPoint(lat=51.5, lon=-0.1), radius=1000.0
                ),
            ),
            models.FieldCondition(key="x", is_empty=True),
            models.FieldCondition(key="y", is_null=True),
        ]
    )
    encoded = jsonable_encoder(flt)
    import json as _json

    must = _json.loads(encoded)["must"]
    assert must[0]["range"] == {"gte": 0.5, "lt": 1.0}
    assert must[1]["geo_radius"] == {
        "center": {"lat": 51.5, "lon": -0.1},
        "radius": 1000.0,
    }
    assert '"is_empty":true' in encoded
    assert '"is_null":true' in encoded


def test_query_request_with_prefetch():
    """Official test_query_points: QueryRequest with prefetch + nearest query."""
    prefetch = models.Prefetch(query=models.NearestQuery(nearest=[1.0, 2.0]))
    q = models.QueryRequest(
        query=1, limit=5, using="test", with_payload=True, prefetch=prefetch
    )
    encoded = jsonable_encoder(q)
    assert '"prefetch":{"query":{"nearest":[1.0,2.0]}}' in encoded
    assert '"query":1' in encoded
    assert '"using":"test"' in encoded
    assert '"limit":5' in encoded
    assert '"with_payload":true' in encoded


@pytest.mark.parametrize("shard_key", [0, ""])
def test_update_operations_keep_falsy_shard_key(shard_key):
    """Official test_convert_points_update_operation_falsy_shard_key:
    all 8 UpdateOperation variants must keep a falsy shard_key (0 / "")."""
    point = models.PointStruct(id=1, vector=[1.0, 2.0], payload={"my_payload": 1})
    point_vector = models.PointVectors(id=1, vector=[1.0, 2.0])

    operations = [
        models.UpsertOperation(
            upsert=models.PointsList(points=[point], shard_key=shard_key)
        ),
        models.DeleteOperation(
            delete=models.PointIdsList(points=[1], shard_key=shard_key)
        ),
        models.SetPayloadOperation(
            set_payload=models.SetPayload(
                payload={"my_payload": 1}, points=[1], shard_key=shard_key
            )
        ),
        models.OverwritePayloadOperation(
            overwrite_payload=models.SetPayload(
                payload={"my_payload": 1}, points=[1], shard_key=shard_key
            )
        ),
        models.DeletePayloadOperation(
            delete_payload=models.DeletePayload(
                keys=["my_payload"], points=[1], shard_key=shard_key
            )
        ),
        models.ClearPayloadOperation(
            clear_payload=models.PointIdsList(points=[1], shard_key=shard_key)
        ),
        models.UpdateVectorsOperation(
            update_vectors=models.UpdateVectors(
                points=[point_vector], shard_key=shard_key
            )
        ),
        models.DeleteVectorsOperation(
            delete_vectors=models.DeleteVectors(
                points=[1], vector=["image"], shard_key=shard_key
            )
        ),
    ]
    for op in operations:
        encoded = jsonable_encoder(op)
        if shard_key == 0:
            assert '"shard_key":0' in encoded, encoded
        else:
            assert '"shard_key":""' in encoded, encoded


def test_batch_update_operations_full_structure():
    """The 8-operation mixed batch from test_qdrant_client_integration."""
    point = models.PointStruct(id=1, vector=[1.0, 2.0], payload={"my_payload": 1})
    operations = [
        models.UpsertOperation(upsert=models.PointsList(points=[point])),
        models.DeleteOperation(delete=models.PointIdsList(points=[1])),
        models.SetPayloadOperation(
            set_payload=models.SetPayload(payload={"a": 1}, points=[1])
        ),
        models.OverwritePayloadOperation(
            overwrite_payload=models.SetPayload(payload={"a": 2}, points=[1])
        ),
        models.DeletePayloadOperation(
            delete_payload=models.DeletePayload(keys=["a"], points=[1])
        ),
        models.ClearPayloadOperation(clear_payload=models.PointIdsList(points=[1])),
        models.UpdateVectorsOperation(
            update_vectors=models.UpdateVectors(
                points=[models.PointVectors(id=1, vector=[3.0, 4.0])]
            )
        ),
        models.DeleteVectorsOperation(
            delete_vectors=models.DeleteVectors(points=[1], vector=[""])
        ),
    ]
    encoded = jsonable_encoder(models.UpdateOperations(operations=operations))
    assert '"upsert"' in encoded
    assert '"delete"' in encoded
    assert '"set_payload"' in encoded
    assert '"overwrite_payload"' in encoded
    assert '"delete_payload"' in encoded
    assert '"clear_payload"' in encoded
    assert '"update_vectors"' in encoded
    assert '"delete_vectors"' in encoded


def test_batch_struct_serialization():
    """Upsert with the Batch (ids/vectors/payloads) structure."""
    batch = models.Batch(
        ids=[1, 2],
        vectors=[[0.1, 0.2], [0.3, 0.4]],
        payloads=[{"a": 1}, {"b": 2}],
    )
    encoded = jsonable_encoder(batch)
    assert '"ids":[1,2]' in encoded
    assert '"vectors":[[0.1,0.2],[0.3,0.4]]' in encoded
