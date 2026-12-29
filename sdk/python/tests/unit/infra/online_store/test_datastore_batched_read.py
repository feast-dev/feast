"""Unit tests for batching Datastore online reads across feature views."""

from contextlib import nullcontext
from datetime import timedelta
from typing import Dict, List
from unittest.mock import patch

import pytest

pytest.importorskip("google.cloud.datastore")

from google.cloud import datastore  # noqa: E402
from pydantic import ValidationError  # noqa: E402

from feast import Entity, FeatureView  # noqa: E402
from feast.field import Field  # noqa: E402
from feast.infra.offline_stores.dask import DaskOfflineStoreConfig  # noqa: E402
from feast.infra.online_stores.datastore import (  # noqa: E402
    MAX_BATCHED_RESULT_ROWS,
    MAX_KEYS_PER_LOOKUP,
    DatastoreOnlineStore,
    DatastoreOnlineStoreConfig,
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
from feast.utils import _utc_now  # noqa: E402
from feast.value_type import ValueType  # noqa: E402

DRIVER = Entity(name="driver", join_keys=["driver_id"], value_type=ValueType.INT64)
CUSTOMER = Entity(
    name="customer", join_keys=["customer_id"], value_type=ValueType.INT64
)
JOIN_KEY_MAP = {"driver": "driver_id", "customer": "customer_id"}


def _feature_view(
    name: str, features: List[str], entity: Entity = DRIVER
) -> FeatureView:
    return FeatureView(
        name=name,
        entities=[entity],
        ttl=timedelta(days=1),
        schema=[Field(name=feature, dtype=Int64) for feature in features],
    )


def _config(**online_store) -> RepoConfig:
    return RepoConfig(
        registry="s3://test_registry/registry.db",
        project="test_datastore",
        provider="gcp",
        online_store=DatastoreOnlineStoreConfig(**online_store),
        offline_store=DaskOfflineStoreConfig(),
        entity_key_serialization_version=3,
    )


class _FakeDatastore:
    """Stores entities in memory and records the keys of every lookup."""

    def __init__(self):
        self.entities: Dict[datastore.Key, datastore.Entity] = {}
        self.lookups: List[List[datastore.Key]] = []

    def key(self, *path):
        return datastore.Key(*path, project="test-project")

    def transaction(self):
        return nullcontext()

    def put_multi(self, entities):
        self.entities.update({entity.key: entity for entity in entities})

    def get_multi(self, keys):
        # Like the service: too many keys fail the request, and entities come back in
        # no particular order, without those that don't exist.
        assert len(keys) <= 1000, "cannot get more than 1000 keys in a single call"
        self.lookups.append(list(keys))
        return [self.entities[key] for key in reversed(keys) if key in self.entities]


def _entity_key(join_key: str, value: int) -> EntityKeyProto:
    return EntityKeyProto(
        join_keys=[join_key], entity_values=[ValueProto(int64_val=value)]
    )


def _write(store, config, fv: FeatureView, join_key: str, rows: dict) -> None:
    """Store ``{entity value: {feature: value}}``."""
    store.online_write_batch(
        config,
        fv,
        [
            (
                _entity_key(join_key, entity_value),
                {name: ValueProto(int64_val=value) for name, value in values.items()},
                _utc_now(),
                None,
            )
            for entity_value, values in rows.items()
        ],
        progress=None,
    )


def _drivers(*ids) -> dict:
    return {"driver_id": [ValueProto(int64_val=i) for i in ids]}


def _read(store, config, fake, grouped_refs, join_key_values, generic=False):
    """Run one read and return the response and the lookups it made."""
    fake.lookups.clear()
    response = GetOnlineFeaturesResponse()
    read = OnlineStore if generic else DatastoreOnlineStore
    read._read_features_per_fv(
        store,
        config,
        grouped_refs,
        join_key_values,
        JOIN_KEY_MAP,
        response,
        True,
        False,
    )
    return response, list(fake.lookups)


def _values(response) -> Dict[str, list]:
    names = response.metadata.feature_names.val
    return {
        name: [
            (value.int64_val if status == FieldStatus.PRESENT else None)
            for value, status in zip(vector.values, vector.statuses)
        ]
        for name, vector in zip(names, response.results)
    }


@pytest.fixture
def setup():
    store, config, fake = DatastoreOnlineStore(), _config(), _FakeDatastore()
    with patch.object(DatastoreOnlineStore, "_get_client", return_value=fake):
        yield store, config, fake


def test_views_share_one_lookup(setup):
    store, config, fake = setup
    # Two views on the same entity share a feature name, and a third one is keyed on
    # another entity.
    trips = _feature_view("trips", ["count", "score"])
    rating = _feature_view("rating", ["score"])
    orders = _feature_view("orders", ["total"], entity=CUSTOMER)
    _write(store, config, trips, "driver_id", {1: {"count": 5, "score": 6}})
    _write(store, config, rating, "driver_id", {1: {"score": 4}, 2: {"score": 3}})
    _write(store, config, orders, "customer_id", {1: {"total": 9}})
    grouped_refs = [
        (trips, ["score", "count"]),
        (orders, ["total"]),
        (rating, ["score"]),
    ]
    join_key_values = {
        **_drivers(2, 1, 2),
        "customer_id": [ValueProto(int64_val=i) for i in (1, 1, 7)],
    }

    response, lookups = _read(store, config, fake, grouped_refs, join_key_values)
    generic, generic_lookups = _read(
        store, config, fake, grouped_refs, join_key_values, generic=True
    )

    # Two unique entities in each of the three views.
    assert [len(keys) for keys in lookups] == [6]
    assert [len(keys) for keys in generic_lookups] == [2, 2, 2]
    assert response == generic
    assert _values(response) == {
        "trips__score": [None, 6, None],
        "trips__count": [None, 5, None],
        "orders__total": [9, 9, None],
        "rating__score": [3, 4, 3],
    }


def test_one_view_under_two_aliases_reads_its_rows_once(setup):
    store, config, fake = setup
    fv = _feature_view("fv", ["a", "b"])
    _write(store, config, fv, "driver_id", {1: {"a": 1, "b": 2}})
    grouped_refs = [(fv.with_name("first"), ["a"]), (fv.with_name("second"), ["b"])]

    response, lookups = _read(store, config, fake, grouped_refs, _drivers(1, 3))
    generic, _ = _read(store, config, fake, grouped_refs, _drivers(1, 3), generic=True)

    assert [len(keys) for keys in lookups] == [2]
    assert response == generic
    assert _values(response) == {"first__a": [1, None], "second__b": [2, None]}


def test_keys_over_the_lookup_limit_are_split(setup):
    store, config, fake = setup
    views = [_feature_view(f"fv{i}", ["f"]) for i in range(3)]
    ids = range(400)
    for i, fv in enumerate(views):
        rows = {n: {"f": 1000 * i + n} for n in ids if n % 7}
        _write(store, config, fv, "driver_id", rows)
    grouped_refs = [(fv, ["f"]) for fv in views]

    response, lookups = _read(store, config, fake, grouped_refs, _drivers(*ids))
    generic, _ = _read(store, config, fake, grouped_refs, _drivers(*ids), generic=True)

    assert [len(keys) for keys in lookups] == [MAX_KEYS_PER_LOOKUP, 200]
    assert response == generic
    assert _values(response) == {
        f"fv{i}__f": [1000 * i + n if n % 7 else None for n in ids] for i in range(3)
    }


def test_online_read_splits_keys_over_the_lookup_limit(setup):
    store, config, fake = setup
    fv = _feature_view("fv", ["f"])
    _write(store, config, fv, "driver_id", {n: {"f": n} for n in range(1, 1500)})

    rows = store.online_read(
        config, fv, [_entity_key("driver_id", n) for n in range(1500)]
    )

    assert [len(keys) for keys in fake.lookups] == [MAX_KEYS_PER_LOOKUP, 500]
    assert rows[0] == (None, None)
    assert [values["f"].int64_val for _, values in rows[1:]] == list(range(1, 1500))


def test_single_view_keeps_the_generic_path(setup):
    store, config, fake = setup
    fv = _feature_view("fv", ["a"])

    with patch.object(
        OnlineStore, "_read_features_per_fv", autospec=True
    ) as generic_read:
        _read(store, config, fake, [(fv, ["a"])], _drivers(1))

    generic_read.assert_called_once()


@pytest.mark.parametrize("limit, expected_lookups", [(0, 2), (3, 2), (4, 1)])
def test_max_batched_result_rows_limits_batching(setup, limit, expected_lookups):
    store, _, fake = setup
    config = _config(max_batched_result_rows=limit)
    grouped_refs = [
        (_feature_view("fv_x", ["x"]), ["x"]),
        (_feature_view("fv_y", ["y"]), ["y"]),
    ]

    # 2 entity rows x 2 feature views = 4 result rows.
    _, lookups = _read(store, config, fake, grouped_refs, _drivers(1, 2))

    assert len(lookups) == expected_lookups


def test_max_batched_result_rows_default_and_validation():
    config = DatastoreOnlineStoreConfig()
    assert config.max_batched_result_rows == MAX_BATCHED_RESULT_ROWS == 2048
    with pytest.raises(ValidationError):
        DatastoreOnlineStoreConfig(max_batched_result_rows=-1)
