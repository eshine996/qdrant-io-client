from abc import ABC
from collections.abc import Generator, Iterable
from itertools import islice
from typing import cast

from qdrant_http_client.conversions import common_types as types
from qdrant_http_client.conversions.common_types import Record
from qdrant_http_client.models import ExtendedPointId
from qdrant_http_client.parallel_processor import Worker


def iter_batch(iterable: Iterable | Generator, size: int) -> Iterable:
    """
    >>> list(iter_batch([1,2,3,4,5], 3))
    [[1, 2, 3], [4, 5]]
    """
    if size < 1:
        raise ValueError("batch_size must be at least 1")

    source_iter = iter(iterable)
    while source_iter:
        b = list(islice(source_iter, size))
        if len(b) == 0:
            break
        yield b


class BaseUploader(Worker, ABC):
    @classmethod
    def iterate_records_batches(
        cls,
        records: Iterable[Record | types.PointStruct],
        batch_size: int,
    ) -> Iterable:
        record_batches = iter_batch(records, batch_size)
        for record_batch in record_batches:
            ids_batch, vectors_batch, payload_batch = [], [], []

            for record in record_batch:
                ids_batch.append(record.id)
                vectors_batch.append(record.vector)
                payload_batch.append(record.payload)

            yield ids_batch, vectors_batch, payload_batch

    @classmethod
    def iterate_batches(
        cls,
        vectors: dict[str, list[list[float]]]
        | list[list[float]]
        | Iterable[types.VectorStruct],
        payload: Iterable[dict] | None,
        ids: Iterable[ExtendedPointId] | None,
        batch_size: int,
    ) -> Iterable:
        if isinstance(vectors, dict):
            named_vector_batches = cast(dict[str, list[list[float]]], vectors)
            named_vectors: dict[str, list[list[float]]] = {
                name: list(values) for name, values in named_vector_batches.items()
            }
            lengths = {len(values) for values in named_vectors.values()}
            if len(lengths) > 1:
                raise ValueError("named vector arrays must have the same length")
            named_vector_items: list[types.VectorStruct] = []
            for index in range(next(iter(lengths), 0)):
                point_vectors: dict[str, types.Vector] = {}
                for name, values in named_vectors.items():
                    point_vectors[name] = values[index]
                named_vector_items.append(point_vectors)
            vector_items: Iterable[types.VectorStruct] = named_vector_items
        else:
            vector_items = vectors

        vector_batches = iter(iter_batch(vector_items, batch_size))
        ids_batches = None if ids is None else iter(iter_batch(ids, batch_size))
        payload_batches = (
            None if payload is None else iter(iter_batch(payload, batch_size))
        )

        for vector_batch in vector_batches:
            ids_batch = next(ids_batches, None) if ids_batches is not None else None
            payload_batch = (
                next(payload_batches, None) if payload_batches is not None else None
            )
            if ids is not None and ids_batch is None:
                raise ValueError("ids must have the same length as vectors")
            if payload is not None and payload_batch is None:
                raise ValueError("payload must have the same length as vectors")
            if ids_batch is not None and len(ids_batch) != len(vector_batch):
                raise ValueError("ids must have the same length as vectors")
            if payload_batch is not None and len(payload_batch) != len(vector_batch):
                raise ValueError("payload must have the same length as vectors")
            yield ids_batch, vector_batch, payload_batch

        if ids_batches is not None and next(ids_batches, None) is not None:
            raise ValueError("ids must have the same length as vectors")
        if payload_batches is not None and next(payload_batches, None) is not None:
            raise ValueError("payload must have the same length as vectors")
