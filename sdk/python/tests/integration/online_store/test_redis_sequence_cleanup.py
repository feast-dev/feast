"""Integration tests for the sequence keys that online_append writes to Redis:
materialization keeps the right events, get_online_features pages through them,
and delete_table and teardown remove the keys only in their own project.

Run with: pytest --integration sdk/python/tests/integration/online_store/test_redis_sequence_cleanup.py
"""

import asyncio
import shutil
from datetime import datetime, timezone
from typing import Any, Dict
from unittest.mock import MagicMock

import pandas as pd
import pytest

from feast import Entity, FeatureStore, FeatureView, Field, FileSource, OnlineConfig
from feast.infra.common.materialization_job import (
    MaterializationJobStatus,
    MaterializationTask,
)
from feast.infra.compute_engines.local.compute import LocalComputeEngine
from feast.infra.offline_stores.dask import DaskOfflineStore
from feast.infra.online_stores.redis import RedisOnlineStore, RedisOnlineStoreConfig
from feast.protos.feast.types.EntityKey_pb2 import EntityKey as EntityKeyProto
from feast.protos.feast.types.Value_pb2 import Map as MapProto
from feast.protos.feast.types.Value_pb2 import Value as ValueProto
from feast.repo_config import RepoConfig
from feast.types import Int64
from feast.value_type import ValueType


@pytest.fixture
def redis_port():
    try:
        from testcontainers.redis import RedisContainer
    except ImportError:
        pytest.skip("testcontainers[redis] not installed")

    container = RedisContainer("redis:7").with_exposed_ports(6379)
    container.start()
    yield int(container.get_exposed_port(6379))
    container.stop()


def _config(project: str, port: int) -> RepoConfig:
    return RepoConfig(
        project=project,
        provider="local",
        online_store=RedisOnlineStoreConfig(connection_string=f"localhost:{port}"),
        registry="unused_registry.db",
        entity_key_serialization_version=3,
    )


def _sequence_view(name: str) -> FeatureView:
    driver = Entity(name="driver", join_keys=["driver_id"], value_type=ValueType.INT64)
    return FeatureView(
        name=name,
        entities=[driver],
        schema=[Field(name="driver_id", dtype=Int64), Field(name="trips", dtype=Int64)],
        source=FileSource(path="unused.parquet", timestamp_field="event_timestamp"),
        online_config=OnlineConfig(mode="sequence", write_mode="append"),
    )


def _append_events(store, config, view) -> None:
    entity_key = EntityKeyProto(
        join_keys=["driver_id"], entity_values=[ValueProto(int64_val=1001)]
    )
    now = datetime.now(tz=timezone.utc)
    store.online_append(
        config,
        view,
        [
            (entity_key, {"trips": ValueProto(int64_val=trips)}, now, None)
            for trips in (1, 2)
        ],
    )


@pytest.mark.integration
@pytest.mark.skipif(not shutil.which("docker"), reason="Docker not available")
def test_delete_table_and_teardown_remove_sequence_keys(redis_port):
    import redis

    store = RedisOnlineStore()
    # other_demo ends with demo, so a scan for demo's keys must not match it.
    demo, other_demo = (
        _config("demo", redis_port),
        _config("other_demo", redis_port),
    )
    clicks, views = _sequence_view("clicks"), _sequence_view("views")
    _append_events(store, demo, clicks)
    _append_events(store, demo, views)
    _append_events(store, other_demo, clicks)

    client = redis.Redis(port=redis_port)

    def sequence_keys():
        # Key: seq:<project>:<feature view>:<entity hash key>
        labels = []
        for key in client.scan_iter(b"seq:*"):
            _, project, view, _ = key.split(b":", 3)
            labels.append(f"{view.decode()}@{project.decode()}")
        return sorted(labels)

    assert sequence_keys() == [
        "clicks@demo",
        "clicks@other_demo",
        "views@demo",
    ]

    # Deleting a view removes only its keys in its project.
    store.delete_table(demo, clicks)
    assert sequence_keys() == ["clicks@other_demo", "views@demo"]

    # Teardown removes the keys of the views it is given, in its project.
    store.teardown(demo, [views], [])
    assert sequence_keys() == ["clicks@other_demo"]


@pytest.mark.integration
@pytest.mark.skipif(not shutil.which("docker"), reason="Docker not available")
def test_materialize_duplicate_rows_keeps_older_events(redis_port, tmp_path):
    """Duplicate copies of the newest event must not push an older event out.

    With max_length=2, the source has the newest event twice and one older
    event. Redis merges the copies, so both distinct events are kept.
    """
    import redis

    path = tmp_path / "events.parquet"
    pd.DataFrame(
        {
            "driver_id": [1001, 1001, 1001],
            "trips": [1, 2, 2],
            "event_timestamp": [
                datetime(2026, 7, 1, 9, tzinfo=timezone.utc),
                datetime(2026, 7, 1, 10, tzinfo=timezone.utc),
                datetime(2026, 7, 1, 10, tzinfo=timezone.utc),
            ],
        }
    ).to_parquet(path)
    driver = Entity(name="driver", join_keys=["driver_id"], value_type=ValueType.INT64)
    view = FeatureView(
        name="trips",
        entities=[driver],
        schema=[Field(name="driver_id", dtype=Int64), Field(name="trips", dtype=Int64)],
        source=FileSource(path=str(path), timestamp_field="event_timestamp"),
        online_config=OnlineConfig(mode="sequence", max_length=2, write_mode="append"),
    )
    config = _config("demo", redis_port)
    engine = LocalComputeEngine(
        repo_config=config,
        offline_store=DaskOfflineStore(),
        online_store=RedisOnlineStore(),
        backend="pandas",
    )
    registry = MagicMock()
    registry.get_entity.return_value = driver
    task = MaterializationTask(
        project="demo",
        feature_view=view,
        start_time=datetime(2026, 7, 1, tzinfo=timezone.utc),
        end_time=datetime(2026, 7, 2, tzinfo=timezone.utc),
    )

    jobs = engine.materialize(registry, task)

    assert jobs[0].status() == MaterializationJobStatus.SUCCEEDED, jobs[0].error()
    client = redis.Redis(port=redis_port)
    (key,) = client.keys(b"seq:demo:trips:*")
    # Members are the event time (8 bytes) followed by the feature values.
    trips = [
        MapProto.FromString(member[8:]).val["trips"].int64_val
        for member in client.zrange(key, 0, -1)
    ]
    assert trips == [1, 2]


@pytest.mark.integration
@pytest.mark.skipif(not shutil.which("docker"), reason="Docker not available")
def test_get_online_features_pages_through_sequence(redis_port, tmp_path):
    """Read a page of events through FeatureStore, sync and async, with full
    feature names."""
    driver = Entity(name="driver", join_keys=["driver_id"], value_type=ValueType.INT64)
    view = FeatureView(
        name="trips",
        entities=[driver],
        schema=[Field(name="driver_id", dtype=Int64), Field(name="trips", dtype=Int64)],
        source=FileSource(path="unused.parquet", timestamp_field="event_timestamp"),
        online_config=OnlineConfig(mode="sequence", write_mode="append"),
    )
    store = FeatureStore(
        config=RepoConfig(
            project="demo",
            provider="local",
            online_store=RedisOnlineStoreConfig(
                connection_string=f"localhost:{redis_port}"
            ),
            registry=str(tmp_path / "registry.db"),
            entity_key_serialization_version=3,
        )
    )
    store.apply([driver, view])
    times = [datetime(2026, 7, 1, hour, tzinfo=timezone.utc) for hour in (9, 10, 11)]
    store.write_to_online_store(
        "trips",
        pd.DataFrame(
            {"driver_id": [1001] * 3, "trips": [1, 2, 3], "event_timestamp": times}
        ),
    )

    # Newest first, skipping the newest event.
    request: Dict[str, Any] = {
        "features": ["trips:trips"],
        "entity_rows": [{"driver_id": 1001}],
        "full_feature_names": True,
        "sequence_length": 2,
        "sequence_offset": 1,
    }
    expected = {
        "driver_id": [1001],
        "trips__trips": [[2, 1]],
        "trips__trips__timestamps": [[times[1], times[0]]],
    }
    assert store.get_online_features(**request).to_dict() == expected
    response = asyncio.run(store.get_online_features_async(**request))
    assert response.to_dict() == expected
