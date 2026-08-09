# Derived from qdrant-client (Apache-2.0): qdrant_client/http/__init__.py
# Simplified for qdrant-http-client: pydantic v2 only.
import inspect

from pydantic import BaseModel

from qdrant_http_client.http.api_client import (
    ApiClient as ApiClient,
)
from qdrant_http_client.http.api_client import (
    AsyncApiClient as AsyncApiClient,
)
from qdrant_http_client.http.api_client import (
    AsyncApis as AsyncApis,
)
from qdrant_http_client.http.api_client import (
    SyncApis as SyncApis,
)
from qdrant_http_client.models import models as models

# Resolve forward references for all model classes so that nested/recursive
# models can be instantiated and validated. model_rebuild() is idempotent in
# pydantic v2 (no-op for models that are already fully defined).
for model in inspect.getmembers(models, inspect.isclass):
    if model[1].__module__ == "qdrant_http_client.models.models":
        model_class = model[1]
        if issubclass(model_class, BaseModel):
            model_class.model_rebuild()
