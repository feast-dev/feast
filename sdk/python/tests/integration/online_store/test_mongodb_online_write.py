"""Integration tests for MongoDB online store writes.

Run with: pytest --integration sdk/python/tests/integration/online_store/test_mongodb_online_write.py
"""

import asyncio
import uuid
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional, Tuple

import pytest

from feast import Entity, FeatureView
from feast.field import Field
from feast.protos.feast.types.EntityKey_pb2 import EntityKey as EntityKeyProto
from feast.protos.feast.types.Value_pb2 import Value as ValueProto
from feast.repo_config import RepoConfig
from feast.types import Int64, String
from feast.value_type import ValueType

pytestmark = pytest.mark.integration
pytest.importorskip("pymongo")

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

NOW = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
DRIVER = Entity(name="driver", join_keys=["driver_id"], value_type=ValueType.INT64)

Row = Tuple[EntityKeyProto, Dict[str, ValueProto], datetime, Optional[datetime]]


def _feature_view(name: str, *features: str) -> FeatureView:
    return FeatureView(
        name=name,
        entities=[DRIVER],
        ttl=timedelta(days=1),
        schema=[Field(name="driver_id", dtype=Int64)]
        + [Field(name=feature, dtype=Int64) for feature in features],
    )


STATS = _feature_view("driver_stats", "trips", "rating")
PRICING = _feature_view("pricing", "surge")


def _key(driver_id: int) -> EntityKeyProto:
    return EntityKeyProto(
        join_keys=["driver_id"], entity_values=[ValueProto(int64_val=driver_id)]
    )


def _row(event_ts: datetime, driver_id: int = 1, **features: int) -> Row:
    values = {name: ValueProto(int64_val=value) for name, value in features.items()}
    return (_key(driver_id), values, event_ts, None)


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
    port = mongodb_container.get_exposed_port(27017)
    return RepoConfig(
        project="test_write",
        provider="local",
        registry="registry.db",
        online_store=MongoDBOnlineStoreConfig(
            connection_string=f"mongodb://test:test@localhost:{port}",  # pragma: allowlist secret
            database_name=f"feast_{uuid.uuid4().hex}",
        ),
        entity_key_serialization_version=3,
    )


@pytest.fixture(params=["sync", "async"])
def write(request, config):
    """Write rows through the sync or the async path."""

    def _write(table: FeatureView, rows: List[Row]) -> None:
        store = MongoDBOnlineStore()
        if request.param == "sync":
            store.online_write_batch(config, table, rows, None)
            return

        async def _run() -> None:
            await store.online_write_batch_async(config, table, rows, None)
            await store.close()

        asyncio.run(_run())

    return _write


def _read(
    config: RepoConfig, table: FeatureView, driver_id: int = 1
) -> Tuple[Optional[datetime], Dict[str, Optional[int]]]:
    event_ts, features = MongoDBOnlineStore().online_read(
        config, table, [_key(driver_id)]
    )[0]
    return event_ts, {
        name: value.int64_val if value.HasField("int64_val") else None
        for name, value in (features or {}).items()
    }


def _utc_naive(ts: datetime) -> datetime:
    return ts.replace(tzinfo=None)


@_requires_docker
def test_older_write_does_not_overwrite_newer_value(config, write):
    write(STATS, [_row(NOW, trips=10, rating=5)])
    write(STATS, [_row(NOW - timedelta(hours=1), trips=1, rating=1)])

    event_ts, features = _read(config, STATS)
    assert features == {"trips": 10, "rating": 5}
    assert event_ts == _utc_naive(NOW)


@_requires_docker
def test_newer_and_equal_event_timestamps_overwrite(config, write):
    write(STATS, [_row(NOW - timedelta(hours=1), trips=1, rating=1)])
    write(STATS, [_row(NOW, trips=10, rating=5)])
    assert _read(config, STATS)[1] == {"trips": 10, "rating": 5}

    # Materializing the same window again rewrites rows with the same event time.
    write(STATS, [_row(NOW, trips=11, rating=4)])
    assert _read(config, STATS)[1] == {"trips": 11, "rating": 4}


@_requires_docker
@pytest.mark.parametrize("ages", [(0, 1, 2), (2, 1, 0), (1, 0, 2)])
def test_latest_row_of_a_batch_wins_in_any_order(config, write, ages):
    write(
        STATS,
        [_row(NOW - timedelta(hours=age), trips=100 - age, rating=5) for age in ages],
    )

    event_ts, features = _read(config, STATS)
    assert features["trips"] == 100
    assert event_ts == _utc_naive(NOW)


@_requires_docker
def test_older_write_only_skips_its_own_feature_view_and_entity(config, write):
    write(STATS, [_row(NOW, trips=10, rating=5)])

    # Both feature views of driver 1 live in the same document.
    write(PRICING, [_row(NOW - timedelta(hours=3), surge=2)])
    write(
        STATS,
        [
            _row(NOW - timedelta(hours=1), driver_id=1, trips=1, rating=1),
            _row(NOW - timedelta(hours=1), driver_id=2, trips=7, rating=3),
        ],
    )

    assert _read(config, STATS)[1] == {"trips": 10, "rating": 5}
    assert _read(config, PRICING)[1] == {"surge": 2}
    assert _read(config, STATS, driver_id=2)[1] == {"trips": 7, "rating": 3}


@_requires_docker
def test_partial_write_keeps_the_other_features(config, write):
    write(STATS, [_row(NOW - timedelta(hours=1), trips=1, rating=5)])
    write(STATS, [_row(NOW, trips=10)])

    assert _read(config, STATS)[1] == {"trips": 10, "rating": 5}


@_requires_docker
def test_string_values_starting_with_a_dollar_are_stored_as_is(config, write):
    # The update is an aggregation expression, where "$name" is a field path.
    table = FeatureView(
        name="labels",
        entities=[DRIVER],
        ttl=timedelta(days=1),
        schema=[
            Field(name="driver_id", dtype=Int64),
            Field(name="label", dtype=String),
        ],
    )
    write(table, [(_key(1), {"label": ValueProto(string_val="$_id")}, NOW, None)])

    _, features = MongoDBOnlineStore().online_read(config, table, [_key(1)])[0]
    assert features["label"].string_val == "$_id"
