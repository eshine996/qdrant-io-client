# qdrant-http-client

Lightweight **HTTP-only** client for the [Qdrant](https://qdrant.tech) vector search engine.

An HTTP data-plane client for Qdrant with the familiar `QdrantClient` /
`AsyncQdrantClient` interface and Pydantic models. It intentionally focuses on
collections, points, aliases, snapshots and search data operations; it is not
a complete replacement for every helper in `qdrant-client`.

## What's different from `qdrant-client`

| | `qdrant-client` | `qdrant-http-client` |
|---|---|---|
| Transport | REST + gRPC | **REST only** (`httpx`) |
| `numpy` | required | **not required** |
| `grpcio` / `protobuf` | required | **not required** |
| `portalocker` / `urllib3` | required | **not required** |
| Local in-memory mode | supported | **not supported** (raises `ValueError`) |
| `fastembed` / inference | optional | **not supported** |
| Sync client | `QdrantClient` | `QdrantClient` |
| Async client | `AsyncQdrantClient` | `AsyncQdrantClient` |
| Models | pydantic (from OpenAPI) | pydantic (same generated models) |

Runtime dependencies: **`httpx`** and **`pydantic`** only.

## Install

```bash
pip install qdrant-http-client
# or
uv add qdrant-http-client
```

## Quick start

```python
from qdrant_http_client import QdrantClient, models

client = QdrantClient(url="http://localhost:6333")

client.create_collection(
    collection_name="my_collection",
    vectors_config=models.VectorParams(size=768, distance=models.Distance.COSINE),
)

client.upsert(
    collection_name="my_collection",
    points=[
        models.PointStruct(
            id=1,
            vector=[0.1, 0.2, 0.3, 0.4],
            payload={"city": "London"},
        ),
    ],
)

hits = client.query_points(
    collection_name="my_collection",
    query=[0.1, 0.2, 0.3, 0.4],
    query_filter=models.Filter(
        must=[models.FieldCondition(key="city", match=models.MatchValue(value="London"))]
    ),
    limit=5,
)
for hit in hits.points:
    print(hit.id, hit.score, hit.payload)
```

Async:

```python
import asyncio
from qdrant_http_client import AsyncQdrantClient, models

async def main():
    client = AsyncQdrantClient(url="http://localhost:6333")
    await client.create_collection(
        collection_name="my_collection",
        vectors_config=models.VectorParams(size=4, distance=models.Distance.COSINE),
    )
    await client.upsert(
        collection_name="my_collection",
        points=[models.PointStruct(id=1, vector=[0.1, 0.2, 0.3, 0.4])],
    )
    await client.close()

asyncio.run(main())
```

## Migrating from `qdrant-client`

For the supported data-plane subset, change the import:

```diff
- from qdrant_client import QdrantClient, models
+ from qdrant_http_client import QdrantClient, models
```

For the supported data operations, method names, signatures, model classes,
filters and query requests remain compatible.
The supported REST schema is Qdrant `1.18.x` and the adjacent compatible minor
version. The schema version is independent of this package's version.

Notes on unsupported features:

- `location=":memory:"` / `path=...` (local mode) raise `ValueError`.
- `prefer_grpc=True` / `grpc_options=...` raise `ValueError` (HTTP only).
- `max_retries=3` configures the upload retry limit at client initialization;
  `upload_points` and `upload_collection` may override it per call.
- `upload_collection(...)` accepts `list`/iterables instead of numpy arrays.
- `query_points(...)` query input accepts `list[float]` / `list[list[float]]` / `PointId` / model query objects
  (no `numpy.ndarray`).

## API surface

The supported data-plane operations include:

- **Collections**: `create_collection`, `get_collection`, `get_collections`, `update_collection`,
  `delete_collection`, `collection_exists`, `recreate_collection`
- **Points / search**: `upsert`, `query_points` (the current REST replacement for legacy `search`),
  `query_batch_points`, `query_points_groups`, `retrieve`,
  `scroll`, `count`, `facet`, `delete`, `set_payload`, `overwrite_payload`, `delete_payload`,
  `clear_payload`, `update_vectors`, `delete_vectors`, `batch_update_points`
- **Search matrix**: `search_matrix_pairs`, `search_matrix_offsets`
- **Aliases**: `update_collection_aliases`, `get_collection_aliases`, `get_aliases`
- **Snapshots**: collection / full / shard snapshot listing, creation, deletion, recovery
- **Collection maintenance**: `get_optimizations`
- **Uploads**: `upload_points` (batched with retry, `parallel>1` uses worker processes)

## Authentication

```python
# API key (Qdrant Cloud / API key auth)
client = QdrantClient(url="https://xxx.cloud.qdrant.io", api_key="...")

# Dynamic bearer token
client = QdrantClient(url="...", auth_token_provider=lambda: get_token())
```

## Development

```bash
uv sync --extra dev
uv run pytest
uv build
```

## License

Apache-2.0. This project is derived from [`qdrant-client`](https://github.com/qdrant/qdrant-client)
(Apache-2.0): the pydantic models and the OpenAPI-generated REST endpoint code are redistributed
with attribution under the same license. See `LICENSE`.
