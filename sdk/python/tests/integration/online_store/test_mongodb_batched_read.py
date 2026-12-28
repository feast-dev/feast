"""Integration tests for batched MongoDB online reads.

The batched path must return exactly what the generic per-feature-view path
returns. These run against a real server because the combined projection is the
part worth checking, and MongoDB rejects projections that a mock would accept.

Run with: pytest --integration sdk/python/tests/integration/online_store/test_mongodb_batched_read.py
"""

import uuid
from datetime import datetime, timedelta, timezone
from typing import Dict, List
from unittest.mock import patch

import pytest

from feast import Entity, FeatureView
from feast.field import Field
from feast.infra.online_stores.online_store import OnlineStore
from feast.protos.feast.serving.ServingService_pb2 import (
    FieldStatus,
    GetOnlineFeaturesResponse,
)
from feast.protos.feast.types.EntityKey_pb2 import EntityKey as EntityKeyProto
from feast.protos.feast.types.Value_pb2 import Value as ValueProto
from feast.repo_config import RepoConfig
from feast.types import Int64
from feast.value_type import ValueType

pytestmark = pytest.mark.integration
pytest.importorskip("pymongo")

from pymongo.asynchronous.collection import AsyncCollection  # noqa: E402
from pymongo.collection import Collection  # noqa: E402

from feast.infra.online_stores.mongodb_online_store.mongodb import (  # noqa: E402
    MongoDBOnlineStore,
    MongoDBOnlineStoreConfig,
)

docker_available = False
try:
    import docker
    from testcontainers.mongodb import MongoDbContainer

    try:
        client = docker.from_env()
        client.ping()
        docker_available = True
    except Exception:
        pass
except ImportError:
    pass

_requires_docker = pytest.mark.skipif(
    not docker_available,
    reason="Docker is not available or not running. Start Docker daemon to run these tests.",
)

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
        ttl=timedelta(0),
        schema=[Field(name=feature, dtype=Int64) for feature in features],
    )


@pytest.fixture(scope="module")
def mongodb_container():
    container = MongoDbContainer(
        "mongo:latest",
        username="test",
        password="test",  # pragma: allowlist secret
    ).with_exposed_ports(27017)
    container.start()
    yield container
    container.stop()


@pytest.fixture
def config(mongodb_container) -> RepoConfig:
    exposed_port = mongodb_container.get_exposed_port(27017)
    return RepoConfig(
        # A project per test gives each test its own collection.
        project=f"batched_{uuid.uuid4().hex[:8]}",
        provider="local",
        online_store=MongoDBOnlineStoreConfig(
            connection_string=f"mongodb://test:test@localhost:{exposed_port}",  # pragma: allowlist secret
        ),
        registry="memory://",
        entity_key_serialization_version=3,
    )


@pytest.fixture
async def store(config):
    store = MongoDBOnlineStore()
    yield store
    store.teardown(config, [], [])
    await store.close()


def _write(store, config, fv: FeatureView, join_key: str, rows: Dict) -> None:
    """Write ``{entity value: {feature: value}}`` through the store."""
    now = datetime.now(tz=timezone.utc)
    store.online_write_batch(
        config,
        fv,
        [
            (
                EntityKeyProto(
                    join_keys=[join_key],
                    entity_values=[ValueProto(int64_val=entity_value)],
                ),
                {name: ValueProto(int64_val=value) for name, value in values.items()},
                now,
                now,
            )
            for entity_value, values in rows.items()
        ],
        None,
    )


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


def _read(store, config, grouped_refs, join_key_values, generic=False):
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


def _counting(find, calls: List):
    def counted_find(self, *args, **kwargs):
        calls.append(kwargs.get("projection"))
        return find(self, *args, **kwargs)

    return counted_find


def _values(response: GetOnlineFeaturesResponse) -> dict:
    """Map each feature name to its (values, statuses) across entity rows."""
    return {
        name: (
            [value.int64_val for value in vector.values],
            list(vector.statuses),
        )
        for name, vector in zip(response.metadata.feature_names.val, response.results)
    }


def _setup_three_views(store, config):
    """Two driver views sharing a feature name, and a customer view.

    Driver 2 has a document, written by fv_a, but no fv_b features, and customer 8
    has no document at all.
    """
    fv_a = _feature_view("fv_a", ["feat", "unrequested"])
    fv_b = _feature_view("fv_b", ["feat"])
    fv_c = _feature_view("fv_c", ["visits"], entity=CUSTOMER)
    _write(
        store,
        config,
        fv_a,
        "driver_id",
        {1: {"feat": 11, "unrequested": 1}, 2: {"feat": 12, "unrequested": 2}},
    )
    _write(store, config, fv_b, "driver_id", {1: {"feat": 21}})
    _write(store, config, fv_c, "customer_id", {7: {"visits": 70}})
    grouped_refs = [(fv_a, ["feat"]), (fv_b, ["feat"]), (fv_c, ["visits"])]
    join_key_values = {
        "driver_id": [ValueProto(int64_val=i) for i in (1, 2, 1)],
        "customer_id": [ValueProto(int64_val=i) for i in (7, 8, 7)],
    }
    return grouped_refs, join_key_values


EXPECTED_THREE_VIEWS = {
    "fv_a__feat": ([11, 12, 11], [FieldStatus.PRESENT] * 3),
    "fv_b__feat": (
        [21, 0, 21],
        [FieldStatus.PRESENT, FieldStatus.NOT_FOUND, FieldStatus.PRESENT],
    ),
    "fv_c__visits": (
        [70, 0, 70],
        [FieldStatus.PRESENT, FieldStatus.NOT_FOUND, FieldStatus.PRESENT],
    ),
}


@_requires_docker
def test_batched_matches_generic_path_in_one_find(store, config):
    grouped_refs, join_key_values = _setup_three_views(store, config)

    batched_finds: List = []
    with patch.object(Collection, "find", _counting(Collection.find, batched_finds)):
        batched = _read(store, config, grouped_refs, join_key_values)

    generic_finds: List = []
    with patch.object(Collection, "find", _counting(Collection.find, generic_finds)):
        generic = _read(store, config, grouped_refs, join_key_values, generic=True)

    assert batched == generic
    assert _values(batched) == EXPECTED_THREE_VIEWS
    assert len(batched_finds) == 1
    assert len(generic_finds) == 3


@_requires_docker
async def test_async_batched_matches_generic_path_in_one_find(store, config):
    grouped_refs, join_key_values = _setup_three_views(store, config)

    batched_finds: List = []
    with patch.object(
        AsyncCollection, "find", _counting(AsyncCollection.find, batched_finds)
    ):
        batched = await _read_async(store, config, grouped_refs, join_key_values)

    generic_finds: List = []
    with patch.object(
        AsyncCollection, "find", _counting(AsyncCollection.find, generic_finds)
    ):
        generic = await _read_async(
            store, config, grouped_refs, join_key_values, generic=True
        )

    assert batched == generic
    assert _values(batched) == EXPECTED_THREE_VIEWS
    assert len(batched_finds) == 1
    assert len(generic_finds) == 3


@_requires_docker
@pytest.mark.parametrize(
    "first_features, second_features, expected",
    [
        pytest.param(
            ["feat_x"],
            ["feat_y"],
            {"first__feat_x": 1, "second__feat_y": 2},
            id="different_features",
        ),
        pytest.param([], ["feat_x"], {"second__feat_x": 1}, id="whole_view"),
    ],
)
def test_aliases_of_one_view_match_generic_path(
    store, config, first_features, second_features, expected
):
    """One view under two aliases is projected once, which MongoDB must accept.

    It rejects a projection that names both a document and one of its fields.
    """
    fv = _feature_view("fv", ["feat_x", "feat_y", "feat_z"])
    _write(store, config, fv, "driver_id", {1: {"feat_x": 1, "feat_y": 2, "feat_z": 3}})
    grouped_refs = [
        (fv.with_name("first"), first_features),
        (fv.with_name("second"), second_features),
    ]
    join_key_values = {"driver_id": [ValueProto(int64_val=1)]}

    batched = _read(store, config, grouped_refs, join_key_values)
    generic = _read(store, config, grouped_refs, join_key_values, generic=True)

    assert batched == generic
    assert _values(batched) == {
        name: ([value], [FieldStatus.PRESENT]) for name, value in expected.items()
    }
