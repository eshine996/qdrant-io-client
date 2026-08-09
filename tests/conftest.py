import json
import re

import httpx
import pytest

COLLECTION = "test_collection"
DIM = 4


def ok_payload(result):
    return {"result": result, "status": "ok", "time": 0.001}


def update_result(operation_id=1):
    return ok_payload({"operation_id": operation_id, "status": "completed"})


def query_response(**overrides):
    body = {
        "points": [
            {
                "id": 1,
                "version": 0,
                "score": 0.8,
                "payload": {"city": "London", "rand_digit": 3},
                "vector": [0.1, 0.2, 0.3, 0.4],
            }
        ]
    }
    body.update(overrides)
    return ok_payload(body)


def collection_info():
    return {
        "status": "green",
        "optimizer_status": "ok",
        "vectors_count": 10,
        "indexed_vectors_count": 10,
        "points_count": 10,
        "segments_count": 1,
        "payload_schema": {},
        "config": {
            "params": {
                "vectors": {"size": 4, "distance": "Cosine"},
                "shard_number": 1,
                "replication_factor": 1,
                "write_consistency_factor": 1,
                "on_disk_payload": False,
            },
            "hnsw_config": {"m": 16, "ef_construct": 100, "full_scan_threshold": 10000},
            "optimizer_config": {
                "deleted_threshold": 0.2,
                "default_segment_number": 0,
                "flush_interval_sec": 5,
            },
            "wal_config": {"wal_capacity_mb": 32, "wal_segments_ahead": 0},
            "quantization_config": None,
        },
    }


def snapshot(name="snap-0"):
    return {
        "name": name,
        "creation_time": "2024-01-01T00:00:00",
        "size": 1024,
        "checksum": None,
    }


def build_handler():
    """A Qdrant-like API surface covering every REST endpoint used by the tests.

    Collection name is fixed to `test_collection`; `missing` answers exists=false.
    """

    def handler(request: httpx.Request) -> httpx.Response:
        method = request.method
        path = request.url.path

        def route(pat, methods, body):
            if path == pat and method in methods:
                return httpx.Response(200, json=body, request=request)
            return None

        def route_re(pat, methods, body):
            if re.match(pat, path) and method in methods:
                return httpx.Response(200, json=body, request=request)
            return None

        # --- service ---
        r = route("/", ["GET"], ok_payload({"title": "qdrant", "version": "1.9.0"}))
        if r:
            return r
        r = route("/cluster", ["GET"], ok_payload({"status": "disabled"}))
        if r:
            return r

        # --- collections ---
        r = route(
            f"/collections/{COLLECTION}", ["PUT", "DELETE", "PATCH"], ok_payload(True)
        )
        if r:
            return r
        r = route(
            "/collections",
            ["GET"],
            ok_payload({"collections": [{"name": COLLECTION, "status": "green"}]}),
        )
        if r:
            return r
        r = route(f"/collections/{COLLECTION}", ["GET"], ok_payload(collection_info()))
        if r:
            return r
        r = route(
            f"/collections/{COLLECTION}/exists", ["GET"], ok_payload({"exists": True})
        )
        if r:
            return r
        r = route("/collections/missing/exists", ["GET"], ok_payload({"exists": False}))
        if r:
            return r
        r = route(
            f"/collections/{COLLECTION}/aliases",
            ["GET"],
            ok_payload(
                {"aliases": [{"alias_name": "alias1", "collection_name": COLLECTION}]}
            ),
        )
        if r:
            return r
        r = route(
            "/aliases",
            ["GET"],
            ok_payload(
                {"aliases": [{"alias_name": "alias1", "collection_name": COLLECTION}]}
            ),
        )
        if r:
            return r
        r = route("/collections/aliases", ["POST"], ok_payload(True))
        if r:
            return r
        r = route(
            f"/collections/{COLLECTION}/cluster",
            ["GET"],
            ok_payload(
                {
                    "peer_id": 1,
                    "shard_count": 1,
                    "local_shards": [
                        {"shard_id": 0, "points_count": 10, "state": "Active"}
                    ],
                    "remote_shards": [],
                    "shard_transfers": [],
                }
            ),
        )
        if r:
            return r
        r = route(
            f"/collections/{COLLECTION}/optimizations",
            ["GET"],
            ok_payload(
                {
                    "summary": {
                        "queued_optimizations": 0,
                        "queued_segments": 0,
                        "queued_points": 0,
                        "idle_segments": 1,
                    },
                    "running": [],
                }
            ),
        )
        if r:
            return r
        r = route(
            f"/collections/{COLLECTION}/index",
            ["PUT"],
            ok_payload({"operation_id": 5, "status": "completed"}),
        )
        if r:
            return r
        r = route_re(
            rf"/collections/{COLLECTION}/index/[^/]+",
            ["DELETE"],
            ok_payload({"operation_id": 6, "status": "completed"}),
        )
        if r:
            return r

        # --- points ---
        r = route(f"/collections/{COLLECTION}/points", ["PUT"], update_result(1))
        if r:
            return r
        r = route(
            f"/collections/{COLLECTION}/points",
            ["POST"],
            ok_payload(
                [
                    {
                        "id": 1,
                        "version": 0,
                        "payload": {"city": "London"},
                        "vector": [0.1, 0.2, 0.3, 0.4],
                    }
                ]
            ),
        )
        if r:
            return r
        r = route(f"/collections/{COLLECTION}/points/query", ["POST"], query_response())
        if r:
            return r
        r = route(
            f"/collections/{COLLECTION}/points/query/batch",
            ["POST"],
            ok_payload([query_response()["result"], query_response()["result"]]),
        )
        if r:
            return r
        r = route(
            f"/collections/{COLLECTION}/points/query/groups",
            ["POST"],
            ok_payload(
                {
                    "groups": [
                        {
                            "hits": [
                                {
                                    "id": 1,
                                    "version": 0,
                                    "score": 0.8,
                                    "payload": {"rand_digit": 3},
                                }
                            ],
                            "id": 3,
                        }
                    ]
                }
            ),
        )
        if r:
            return r
        r = route(
            f"/collections/{COLLECTION}/points/scroll",
            ["POST"],
            ok_payload(
                {
                    "points": [{"id": 1, "version": 0, "payload": {"city": "London"}}],
                    "next_page_offset": None,
                }
            ),
        )
        if r:
            return r
        r = route(
            f"/collections/{COLLECTION}/points/count",
            ["POST"],
            ok_payload({"count": 10}),
        )
        if r:
            return r
        r = route(
            f"/collections/{COLLECTION}/points/delete", ["POST"], update_result(2)
        )
        if r:
            return r
        r = route(
            f"/collections/{COLLECTION}/points/payload", ["POST"], update_result(3)
        )
        if r:
            return r
        r = route(
            f"/collections/{COLLECTION}/points/payload/delete",
            ["POST"],
            update_result(4),
        )
        if r:
            return r
        r = route(
            f"/collections/{COLLECTION}/points/payload/clear",
            ["POST"],
            update_result(5),
        )
        if r:
            return r
        r = route(
            f"/collections/{COLLECTION}/points/batch",
            ["POST"],
            ok_payload([update_result(7)["result"], update_result(8)["result"]]),
        )
        if r:
            return r
        r = route(
            f"/collections/{COLLECTION}/points/vectors", ["PUT"], update_result(9)
        )
        if r:
            return r
        r = route(
            f"/collections/{COLLECTION}/points/vectors/delete",
            ["POST"],
            update_result(10),
        )
        if r:
            return r
        r = route(
            f"/collections/{COLLECTION}/facet",
            ["POST"],
            ok_payload({"hits": [{"value": "London", "count": 10}]}),
        )
        if r:
            return r

        # --- snapshots ---
        r = route(
            f"/collections/{COLLECTION}/snapshots", ["GET"], ok_payload([snapshot()])
        )
        if r:
            return r
        r = route(
            f"/collections/{COLLECTION}/snapshots", ["POST"], ok_payload(snapshot())
        )
        if r:
            return r
        r = route_re(
            rf"/collections/{COLLECTION}/snapshots/[^/]+", ["DELETE"], ok_payload(True)
        )
        if r:
            return r
        r = route("/snapshots", ["GET"], ok_payload([snapshot("full-0")]))
        if r:
            return r
        r = route("/snapshots", ["POST"], ok_payload(snapshot("full-0")))
        if r:
            return r
        r = route_re(r"/snapshots/[^/]+", ["DELETE"], ok_payload(True))
        if r:
            return r
        r = route_re(
            rf"/collections/{COLLECTION}/shards/[0-9]+/snapshots",
            ["GET"],
            ok_payload([snapshot("shard-0")]),
        )
        if r:
            return r
        r = route_re(
            rf"/collections/{COLLECTION}/shards/[0-9]+/snapshots",
            ["POST"],
            ok_payload(snapshot("shard-0")),
        )
        if r:
            return r
        r = route_re(
            rf"/collections/{COLLECTION}/shards/[0-9]+/snapshots/[^/]+",
            ["DELETE"],
            ok_payload(True),
        )
        if r:
            return r

        return httpx.Response(
            404,
            json={"status": {"error": f"not found: {method} {path}"}},
            request=request,
        )

    return handler


@pytest.fixture
def transport():
    """Default transport with a Qdrant-like API surface (records nothing)."""
    return httpx.MockTransport(build_handler())


@pytest.fixture
def recorded_transport():
    """Transport that records every request; routes via build_handler."""

    class RecordingTransport:
        def __init__(self):
            self.requests = []

        @property
        def handler(self):
            base = build_handler()

            def handler(request: httpx.Request) -> httpx.Response:
                self.requests.append(request)
                return base(request)

            return handler

    rec = RecordingTransport()
    return rec


def last_json(requests):
    req = requests[-1]
    return json.loads(req.content) if req.content else None


def last_query_params(requests):
    return dict(requests[-1].url.params)


def model_dump_exclude_none(obj):
    return obj.model_dump(exclude_none=True)
