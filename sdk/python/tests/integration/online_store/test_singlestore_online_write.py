"""Integration tests for SingleStore online store writes.

Run with: pytest --integration sdk/python/tests/integration/online_store/test_singlestore_online_write.py
"""

import shutil
import time
from datetime import datetime, timedelta, timezone

import pytest

from feast import Entity, FeatureView
from feast.field import Field
from feast.protos.feast.types.EntityKey_pb2 import EntityKey as EntityKeyProto
from feast.protos.feast.types.Value_pb2 import Value as ValueProto
from feast.repo_config import RegistryConfig, RepoConfig
from feast.types import Int64
from feast.value_type import ValueType

# Same key as tests/universal/feature_repos/universal/online_store/singlestore.py.
# It is authorized solely for use in SingleStore Feast tests.
LICENSE_KEY = "BGIxODZiYTg1YWUxYjRlODRhYzRjMGFmYTA1OTkxYzgyAAAAAAAAAAABAAAAAAAAACgwNQIZANx4NIXJ7CWvKYYb3wIyRXxBY7fdAnLeSwIYLy2Q0jA124GAkl04yuGrD59Zpv85DVYXAA=="  # pragma: allowlist secret

# online_read returns event_ts as a naive UTC datetime.
NOW = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)


def _naive(ts):
    return ts.replace(tzinfo=None)


def _make_feature_view():
    entity = Entity(
        name="driver_id",
        join_keys=["driver_id"],
        value_type=ValueType.INT64,
    )
    return FeatureView(
        name="driver_stats",
        entities=[entity],
        ttl=timedelta(days=1),
        schema=[
            Field(name="driver_id", dtype=Int64),
            Field(name="trips_today", dtype=Int64),
        ],
    )


def _entity_key(driver_id=1001):
    entity_key = EntityKeyProto()
    entity_key.join_keys.append("driver_id")
    val = ValueProto()
    val.int64_val = driver_id
    entity_key.entity_values.append(val)
    return entity_key


def _row(event_ts, trips):
    val = ValueProto()
    val.int64_val = trips
    return (_entity_key(), {"trips_today": val}, event_ts, event_ts)


def _create_database(port):
    import singlestoredb

    # The dev image takes a while to accept connections after it starts.
    deadline = time.time() + 120
    while True:
        try:
            conn = singlestoredb.connect(
                host="localhost",
                port=port,
                user="root",
                password="test",  # pragma: allowlist secret
            )
            break
        except Exception:
            if time.time() > deadline:
                raise
            time.sleep(2)
    with conn.cursor() as cur:
        cur.execute("CREATE DATABASE IF NOT EXISTS feast")
    conn.close()


@pytest.mark.integration
@pytest.mark.skipif(
    not shutil.which("docker"),
    reason="Docker not available",
)
class TestSingleStoreOnlineWrite:
    @pytest.fixture(autouse=True)
    def setup_singlestore(self):
        try:
            from testcontainers.core.container import DockerContainer

            from feast.infra.online_stores.singlestore_online_store.singlestore import (
                SingleStoreOnlineStore,
                SingleStoreOnlineStoreConfig,
            )
        except ImportError:
            pytest.skip("testcontainers or singlestoredb not installed")

        self.container = (
            DockerContainer("ghcr.io/singlestore-labs/singlestoredb-dev:latest")
            .with_exposed_ports(3306)
            .with_env("USER", "root")
            .with_env("ROOT_PASSWORD", "test")
            .with_env("LICENSE_KEY", LICENSE_KEY)
        )
        self.container.start()
        port = int(self.container.get_exposed_port(3306))
        _create_database(port)
        self.config = RepoConfig(
            project="test_project",
            provider="local",
            online_store=SingleStoreOnlineStoreConfig(
                type="singlestore",
                host="localhost",
                port=port,
                user="root",
                password="test",  # pragma: allowlist secret
                database="feast",
            ),
            registry=RegistryConfig(path="/tmp/test_singlestore_write_registry.pb"),
            entity_key_serialization_version=3,
        )
        self.store = SingleStoreOnlineStore()
        self.fv = _make_feature_view()
        self.store.update(self.config, [], [self.fv], [], [], False)
        yield
        self.container.stop()

    def _write(self, *rows):
        self.store.online_write_batch(self.config, self.fv, list(rows), None)

    def _read(self):
        event_ts, values = self.store.online_read(
            self.config, self.fv, [_entity_key()], ["trips_today"]
        )[0]
        return event_ts, values["trips_today"].int64_val

    def test_older_write_does_not_replace_newer_value(self):
        self._write(_row(NOW, 2))
        self._write(_row(NOW - timedelta(hours=5), 1))

        assert self._read() == (_naive(NOW), 2)

    def test_newer_write_replaces_value(self):
        self._write(_row(NOW - timedelta(hours=5), 1))
        self._write(_row(NOW, 2))

        assert self._read() == (_naive(NOW), 2)

    def test_write_with_same_event_ts_replaces_value(self):
        self._write(_row(NOW, 1))
        self._write(_row(NOW, 2))

        assert self._read() == (_naive(NOW), 2)

    def test_newest_row_in_a_batch_wins(self):
        self._write(_row(NOW, 2), _row(NOW - timedelta(hours=1), 1))

        assert self._read() == (_naive(NOW), 2)

    def test_row_without_event_ts_can_be_replaced(self):
        self._write(_row(NOW, 1))
        with self.store._get_cursor(self.config) as cur:
            cur.execute(
                f"UPDATE {self.config.project}_{self.fv.name} SET event_ts = NULL"
            )

        self._write(_row(NOW - timedelta(hours=5), 2))

        assert self._read() == (_naive(NOW - timedelta(hours=5)), 2)
