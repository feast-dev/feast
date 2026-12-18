"""Unit tests for batching MongoDB online reads across feature views."""

import copy
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple
from unittest.mock import patch

import pytest

pytest.importorskip("pymongo")

from pydantic import ValidationError  # noqa: E402

from feast import Entity, FeatureView  # noqa: E402
from feast.field import Field  # noqa: E402
from feast.infra.key_encoding_utils import serialize_entity_key  # noqa: E402
from feast.infra.online_stores.mongodb_online_store.mongodb import (  # noqa: E402
    MAX_BATCHED_RESULT_ROWS,
    MongoDBOnlineStore,
    MongoDBOnlineStoreConfig,
    _BatchedRead,
)
from feast.infra.online_stores.online_store import OnlineStore  # noqa: E402
from feast.protos.feast.serving.ServingService_pb2 import (  # noqa: E402
    FieldStatus,
    GetOnlineFeaturesResponse,
)
from feast.protos.feast.types.EntityKey_pb2 import (  # noqa: E402
    EntityKey as EntityKeyProto,
)
from feast.protos.feast.types.Value_pb2 import Value as ValueProto  # noqa: E402
from feast.repo_config import RepoConfig  # noqa: E402
from feast.types import Int64  # noqa: E402
from feast.value_type import ValueType  # noqa: E402

DRIVER = Entity(name="driver", join_keys=["driver_id"], value_type=ValueType.INT64)
CUSTOMER = Entity(
    name="customer", join_keys=["customer_id"], value_type=ValueType.INT64
)
JOIN_KEY_MAP = {"driver": "driver_id", "customer": "customer_id"}
TS = datetime(2026, 1, 1, tzinfo=timezone.utc)


def _feature_view(
    name: str, features: List[str], entity: Entity = DRIVER
) -> FeatureView:
    return FeatureView(
        name=name,
        entities=[entity],
        ttl=timedelta(0),
        schema=[Field(name=feature, dtype=Int64) for feature in features],
    )


def _config(**online_store) -> RepoConfig:
    return RepoConfig(
        project="test_mongodb",
        provider="local",
        online_store={"type": "mongodb", **online_store},
        registry="memory://",
        entity_key_serialization_version=3,
    )


def _entity_id(join_key: str, value: int) -> bytes:
    return serialize_entity_key(
        EntityKeyProto(
            join_keys=[join_key], entity_values=[ValueProto(int64_val=value)]
        ),
        entity_key_serialization_version=3,
    )


def _project(doc: Dict[str, Any], projection: Dict[str, int]) -> Dict[str, Any]:
    """Apply an inclusion projection the way MongoDB does.

    Embedded documents on a projected path are kept, even when the projected field
    is missing from them, and a projection naming both a document and one of its
    fields is rejected.
    """
    paths = [path for path in projection if path != "_id"]
    for path in paths:
        for other in paths:
            assert not other.startswith(path + "."), f"Path collision at {path}"
    projected: Dict[str, Any] = {"_id": doc["_id"]}
    for path in paths:
        source, target = doc, projected
        *parents, leaf = path.split(".")
        for part in parents:
            if not isinstance(source.get(part), dict):
                break
            source = source[part]
            target = target.setdefault(part, {})
        else:
            if leaf in source:
                target[leaf] = copy.deepcopy(source[leaf])
    return projected


class _AsyncCursor:
    def __init__(self, docs: List[Dict[str, Any]]):
        self._docs = iter(docs)

    def __aiter__(self):
        return self

    async def __anext__(self):
        try:
            return next(self._docs)
        except StopIteration:
            raise StopAsyncIteration


class _FakeCollection:
    """Serves find() from in-memory documents and records every call."""

    def __init__(self):
        self.docs: Dict[bytes, Dict[str, Any]] = {}
        self.finds: List[Tuple[Dict[str, Any], Dict[str, int]]] = []

    def write(
        self, fv: FeatureView, join_key: str, rows: Dict[int, Dict[str, int]]
    ) -> None:
        """Store ``{entity value: {feature: value}}`` in the store's document layout."""
        for entity_value, values in rows.items():
            doc = self.docs.setdefault(
                _entity_id(join_key, entity_value),
                {"_id": _entity_id(join_key, entity_value)},
            )
            doc.setdefault("features", {}).setdefault(fv.name, {}).update(values)
            doc.setdefault("event_timestamps", {})[fv.name] = TS

    def _find(self, query_filter, projection) -> List[Dict[str, Any]]:
        self.finds.append((query_filter, projection))
        ids = set(query_filter["_id"]["$in"])
        return [
            _project(doc, projection)
            for entity_id, doc in self.docs.items()
            if entity_id in ids
        ]

    def find(self, query_filter, projection):
        return iter(self._find(query_filter, projection))


class _FakeAsyncCollection(_FakeCollection):
    def find(self, query_filter, projection):
        return _AsyncCursor(self._find(query_filter, projection))


def _args(config, grouped_refs, join_key_values, response):
    return dict(
        config=config,
        grouped_refs=grouped_refs,
        join_key_values=join_key_values,
        entity_name_to_join_key_map=JOIN_KEY_MAP,
        online_features_response=response,
        full_feature_names=True,
        include_feature_view_version_metadata=False,
    )


async def _read_sync(store, config, grouped_refs, join_key_values, generic=False):
    """Await-compatible, so that the sync and async overrides share one test body."""
    response = GetOnlineFeaturesResponse()
    read = (
        OnlineStore._read_features_per_fv
        if generic
        else MongoDBOnlineStore._read_features_per_fv
    )
    read(store, **_args(config, grouped_refs, join_key_values, response))
    return response


async def _read_async(store, config, grouped_refs, join_key_values, generic=False):
    response = GetOnlineFeaturesResponse()
    read = (
        OnlineStore._read_features_per_fv_async
        if generic
        else MongoDBOnlineStore._read_features_per_fv_async
    )
    await read(store, **_args(config, grouped_refs, join_key_values, response))
    return response


READERS = [
    pytest.param((_read_sync, _FakeCollection), id="sync"),
    pytest.param((_read_async, _FakeAsyncCollection), id="async"),
]


def _store(collection: _FakeCollection) -> MongoDBOnlineStore:
    store = MongoDBOnlineStore()
    store._collection = collection  # type: ignore[assignment]
    store._collection_async = collection  # type: ignore[assignment]
    return store


def _drivers(*ids: int) -> Dict[str, List[ValueProto]]:
    return {"driver_id": [ValueProto(int64_val=i) for i in ids]}


def _values(response: GetOnlineFeaturesResponse) -> dict:
    """Map each feature name to its (values, statuses) across entity rows."""
    return {
        name: (
            [value.int64_val for value in vector.values],
            list(vector.statuses),
        )
        for name, vector in zip(response.metadata.feature_names.val, response.results)
    }


@pytest.mark.parametrize("reader", READERS)
async def test_views_read_in_one_find_match_generic_path(reader):
    """Views sharing an entity AND a feature name come back from one find.

    Distinct feature names would hide a view reading another view's features,
    since the response is keyed by feature name.
    """
    read, collection_type = reader
    collection = collection_type()
    store = _store(collection)
    config = _config()
    fv_a = _feature_view("fv_a", ["feat", "unrequested"])
    fv_b = _feature_view("fv_b", ["feat"])
    fv_c = _feature_view("fv_c", ["visits"], entity=CUSTOMER)
    collection.write(fv_a, "driver_id", {1: {"feat": 11, "unrequested": 1}})
    collection.write(fv_a, "driver_id", {2: {"feat": 12, "unrequested": 2}})
    # Driver 2 has a document, written by fv_a, but fv_b must report it as not found.
    collection.write(fv_b, "driver_id", {1: {"feat": 21}})
    # Customer 8 has no document at all.
    collection.write(fv_c, "customer_id", {7: {"visits": 70}})

    grouped_refs = [(fv_a, ["feat"]), (fv_b, ["feat"]), (fv_c, ["visits"])]
    join_key_values = {
        **_drivers(1, 2, 1),
        "customer_id": [ValueProto(int64_val=i) for i in (7, 8, 7)],
    }

    batched = await read(store, config, grouped_refs, join_key_values)

    assert len(collection.finds) == 1
    query_filter, projection = collection.finds[0]
    assert sorted(query_filter["_id"]["$in"]) == sorted(
        [
            _entity_id("driver_id", 1),
            _entity_id("driver_id", 2),
            _entity_id("customer_id", 7),
            _entity_id("customer_id", 8),
        ]
    )
    assert projection == {
        "_id": 1,
        "event_timestamps.fv_a": 1,
        "features.fv_a.feat": 1,
        "event_timestamps.fv_b": 1,
        "features.fv_b.feat": 1,
        "event_timestamps.fv_c": 1,
        "features.fv_c.visits": 1,
    }

    generic = await read(store, config, grouped_refs, join_key_values, generic=True)
    assert len(collection.finds) == 4
    assert batched == generic

    found, missing = FieldStatus.PRESENT, FieldStatus.NOT_FOUND
    assert _values(batched) == {
        "fv_a__feat": ([11, 12, 11], [found, found, found]),
        "fv_b__feat": ([21, 0, 21], [found, missing, found]),
        "fv_c__visits": ([70, 0, 70], [found, missing, found]),
    }


@pytest.mark.parametrize("reader", READERS)
async def test_aliases_of_one_view_are_projected_once(reader):
    """One view under two aliases reads the union of the aliases' features."""
    read, collection_type = reader
    collection = collection_type()
    store = _store(collection)
    config = _config()
    fv = _feature_view("fv", ["feat_x", "feat_y", "feat_z"])
    collection.write(fv, "driver_id", {1: {"feat_x": 1, "feat_y": 2, "feat_z": 3}})
    grouped_refs = [
        (fv.with_name("first"), ["feat_x"]),
        (fv.with_name("second"), ["feat_y"]),
    ]

    batched = await read(store, config, grouped_refs, _drivers(1))

    assert len(collection.finds) == 1
    query_filter, projection = collection.finds[0]
    assert query_filter == {"_id": {"$in": [_entity_id("driver_id", 1)]}}
    assert projection == {
        "_id": 1,
        "event_timestamps.fv": 1,
        "features.fv.feat_x": 1,
        "features.fv.feat_y": 1,
    }
    assert _values(batched) == {
        "first__feat_x": ([1], [FieldStatus.PRESENT]),
        "second__feat_y": ([2], [FieldStatus.PRESENT]),
    }
    generic = await read(store, config, grouped_refs, _drivers(1), generic=True)
    assert batched == generic


@pytest.mark.parametrize("whole_view_first", [True, False])
def test_view_read_whole_is_not_also_projected_by_feature(whole_view_first):
    """MongoDB rejects a projection naming a document and one of its fields."""
    fv = _feature_view("fv", ["feat_x"])
    reads = [
        _BatchedRead(fv, [], [b"1"], ([0],), 1),
        _BatchedRead(fv.with_name("alias"), ["feat_x"], [b"1"], ([0],), 1),
    ]
    if not whole_view_first:
        reads.reverse()

    query_filter, projection = MongoDBOnlineStore._batched_query(reads)

    assert query_filter == {"_id": {"$in": [b"1"]}}
    assert projection == {"_id": 1, "event_timestamps.fv": 1, "features.fv": 1}


@pytest.mark.parametrize(
    "online_store, n_views, n_rows",
    [
        pytest.param({}, 1, 1, id="single_view"),
        pytest.param({"max_batched_result_rows": 0}, 2, 1, id="disabled"),
        pytest.param({"max_batched_result_rows": 5}, 2, 3, id="over_limit"),
    ],
)
@pytest.mark.parametrize("reader", READERS)
async def test_generic_path_reads_each_view(reader, online_store, n_views, n_rows):
    """Outside the gate, every view is read by its own online_read call."""
    read, collection_type = reader
    store = _store(collection_type())
    config = _config(**online_store)
    grouped_refs = [
        (_feature_view(f"fv_{i}", ["feat"]), ["feat"]) for i in range(n_views)
    ]
    read_views: List[str] = []

    def online_read(
        self, config, table, entity_keys, requested_features: Optional[List] = None
    ):
        read_views.append(table.name)
        return [(None, None)] * len(entity_keys)

    async def online_read_async(self, *args, **kwargs):
        return online_read(self, *args, **kwargs)

    with (
        patch.object(MongoDBOnlineStore, "online_read", online_read),
        patch.object(MongoDBOnlineStore, "online_read_async", online_read_async),
        patch.object(MongoDBOnlineStore, "_batched_query", side_effect=AssertionError),
    ):
        await read(store, config, grouped_refs, _drivers(*range(n_rows)))

    assert read_views == [f"fv_{i}" for i in range(n_views)]


def test_batching_at_the_limit():
    grouped_refs = [(None, []), (None, [])]
    config = _config(max_batched_result_rows=4)
    assert MongoDBOnlineStore._should_batch(config, grouped_refs, _drivers(1, 2))
    assert not MongoDBOnlineStore._should_batch(config, grouped_refs, _drivers(1, 2, 3))


def test_max_batched_result_rows_config():
    assert MongoDBOnlineStoreConfig().max_batched_result_rows == MAX_BATCHED_RESULT_ROWS
    assert (
        MongoDBOnlineStoreConfig(max_batched_result_rows=0).max_batched_result_rows == 0
    )
    with pytest.raises(ValidationError):
        MongoDBOnlineStoreConfig(max_batched_result_rows=-1)
