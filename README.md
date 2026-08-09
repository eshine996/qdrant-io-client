# qdrant-http-client

一个只使用 HTTP REST API 的 Qdrant Python 客户端。

项目保留了常用的 `QdrantClient`、`AsyncQdrantClient` 和 Pydantic 模型，主要用于
collection、point、查询、索引、别名和快照等数据操作。不包含 gRPC、本地内存模式和
向量推理功能。

## 与 qdrant-client 的区别

| 功能 | `qdrant-client` | `qdrant-http-client` |
|---|---|---|
| 传输协议 | REST、gRPC | 仅 REST（`httpx`） |
| 同步客户端 | `QdrantClient` | `QdrantClient` |
| 异步客户端 | `AsyncQdrantClient` | `AsyncQdrantClient` |
| Pydantic 模型 | 支持 | 支持 |
| 本地内存模式 | 支持 | 不支持 |
| gRPC、protobuf | 支持 | 不包含 |
| numpy | 依赖 | 不依赖 |
| fastembed、推理 | 可选 | 不支持 |

运行时只依赖 `httpx` 和 `pydantic`，要求 Python 3.12 及以上版本。

## 安装

```bash
pip install qdrant-http-client
```

使用 uv：

```bash
uv add qdrant-http-client
```

## 基本用法

```python
from qdrant_http_client import QdrantClient, models

client = QdrantClient(url="http://localhost:6333")

client.create_collection(
    collection_name="my_collection",
    vectors_config=models.VectorParams(
        size=4,
        distance=models.Distance.COSINE,
    ),
)

client.upsert(
    collection_name="my_collection",
    points=[
        models.PointStruct(
            id=1,
            vector=[0.1, 0.2, 0.3, 0.4],
            payload={"city": "London"},
        )
    ],
)

result = client.query_points(
    collection_name="my_collection",
    query=[0.1, 0.2, 0.3, 0.4],
    query_filter=models.Filter(
        must=[
            models.FieldCondition(
                key="city",
                match=models.MatchValue(value="London"),
            )
        ]
    ),
    limit=5,
)

for point in result.points:
    print(point.id, point.score, point.payload)

client.close()
```

## 异步客户端

```python
import asyncio

from qdrant_http_client import AsyncQdrantClient, models


async def main() -> None:
    client = AsyncQdrantClient(url="http://localhost:6333")
    try:
        await client.upsert(
            collection_name="my_collection",
            points=[
                models.PointStruct(
                    id=1,
                    vector=[0.1, 0.2, 0.3, 0.4],
                )
            ],
        )
    finally:
        await client.close()


asyncio.run(main())
```

`AsyncQdrantClient.upload_points()` 和 `upload_collection()` 也需要使用 `await`。

## 从 qdrant-client 迁移

对于本项目支持的数据操作，可以先替换导入路径：

```diff
- from qdrant_client import QdrantClient, models
+ from qdrant_http_client import QdrantClient, models
```

常用数据操作的方法名、参数和模型尽量与官方客户端保持一致，但本项目不是完整的
`qdrant-client` 替代品。当前模型和 REST 接口以 Qdrant 1.18.x 为基准，并兼容相邻
minor 版本。

以下功能不支持：

- `location=":memory:"` 和 `path=...` 本地模式
- `prefer_grpc=True` 和 `grpc_options=...`
- numpy 数组输入
- fastembed 和本地、云端推理
- service、cluster、quotas 和 beta 管理接口
- metrics、healthz、livez 和 readyz

## 支持的操作

- Collection：创建、查询、更新、删除和存在性检查
- Point：写入、读取、删除、滚动、计数和批量更新
- Query：普通查询、批量查询、分组查询和距离矩阵
- Payload：设置、覆盖、删除和清空
- Vector：更新、删除和 named vector 管理
- Index：创建和删除 payload index
- Alias：创建、更新、删除和查询
- Snapshot：collection、full storage 和 shard 快照操作
- Collection optimization：查询优化进度
- Upload：分批上传 point 或 vector 数据

当前搜索入口是 `query_points()`。它对应 Qdrant 的 `/points/query` 接口，可用于普通
向量搜索、过滤查询、recommend、discover、hybrid query 和多阶段查询。

## 批量上传

```python
client = QdrantClient(
    url="http://localhost:6333",
    max_retries=3,
)

client.upload_points(
    collection_name="my_collection",
    points=points,
    batch_size=128,
    parallel=2,
    wait=True,
)
```

`max_retries` 默认是 3，也可以在 `upload_points()` 或 `upload_collection()` 中单独设置。
批量上传会检查 `vectors`、`ids` 和 `payload` 的数量是否一致。`parallel > 1` 使用多进程，
不能与动态 `auth_token_provider` 同时使用。

## 认证

API key：

```python
client = QdrantClient(
    url="https://example.cloud.qdrant.io",
    api_key="your-api-key",
)
```

动态 Bearer token：

```python
client = QdrantClient(
    url="https://example.com",
    auth_token_provider=get_token,
)
```

异步 token provider 只能用于 `AsyncQdrantClient`。

## 开发

安装开发依赖：

```bash
uv sync --extra dev
```

运行检查：

```bash
uv run pytest
uv run ruff check qdrant_http_client tests
uv build
```

## 许可证

使用 Apache-2.0 许可证。

本项目基于 [qdrant-client](https://github.com/qdrant/qdrant-client) 的 Apache-2.0
代码实现。Pydantic 模型和 OpenAPI REST 接口代码保留相同许可证和来源说明，详见
`LICENSE`。
