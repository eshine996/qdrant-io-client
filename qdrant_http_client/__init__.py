# qdrant-http-client: lightweight HTTP-only client for Qdrant.
#
# Compatible HTTP data-plane subset of `qdrant-client`; it exposes the familiar
# `QdrantClient` / `AsyncQdrantClient` entry points and Pydantic models.
#
# Differences from the official client:
#   - HTTP (REST) only: no gRPC, no protobuf
#   - no numpy dependency
#   - no local (in-memory) mode
#   - no fastembed / inference
# Runtime dependencies: httpx, pydantic.

from qdrant_http_client.async_qdrant_client import (
    AsyncQdrantClient as AsyncQdrantClient,
)
from qdrant_http_client.client_base import QdrantBase as QdrantBase
from qdrant_http_client.http.exceptions import ApiException as ApiException
from qdrant_http_client.http.exceptions import (
    ResponseHandlingException as ResponseHandlingException,
)
from qdrant_http_client.http.exceptions import UnexpectedResponse as UnexpectedResponse
from qdrant_http_client.qdrant_client import QdrantClient as QdrantClient

from qdrant_http_client import models as models  # isort:skip

__version__ = "0.1.0"

__all__ = [
    "ApiException",
    "AsyncQdrantClient",
    "QdrantBase",
    "QdrantClient",
    "ResponseHandlingException",
    "UnexpectedResponse",
    "models",
]
