"""Integration tests for PostgreSQL online store writes.

Run with: pytest --integration sdk/python/tests/integration/online_store/test_postgres_online_write.py
"""

import shutil
from datetime import datetime, timedelta, timezone

import psycopg
import pytest

from feast import Entity, FeatureView
from feast.field import Field
from feast.infra.online_stores.postgres_online_store.postgres import (
    PostgreSQLOnlineStore,
    PostgreSQLOnlineStoreConfig,
    _table_id,
)
from feast.protos.feast.types.EntityKey_pb2 import EntityKey as EntityKeyProto
from feast.protos.feast.types.Value_pb2 import Value as ValueProto
from feast.repo_config import RegistryConfig, RepoConfig
from feast.types import Int64
from feast.value_type import ValueType

NOW = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)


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


@pytest.mark.integration
@pytest.mark.skipif(
    not shutil.which("docker"),
    reason="Docker not available",
)
class TestPostgresOnlineWrite:
    @pytest.fixture(autouse=True)
    def setup_postgres(self):
        try:
            from testcontainers.postgres import PostgresContainer
        except ImportError:
            pytest.skip("testcontainers[postgres] not installed")

        self.container = PostgresContainer(
            "postgres:16",
            username="root",
            password="testpass",  # pragma: allowlist secret
            dbname="test",
        ).with_exposed_ports(5432)
        self.container.start()
        self.config = RepoConfig(
            project="test_project",
            provider="local",
            online_store=PostgreSQLOnlineStoreConfig(
                type="postgres",
                host="localhost",
                port=int(self.container.get_exposed_port(5432)),
                user="root",
                password="testpass",  # pragma: allowlist secret
                database="test",
                sslmode="disable",
            ),
            registry=RegistryConfig(path="/tmp/test_pg_write_registry.pb"),
            entity_key_serialization_version=3,
        )
        self.store = PostgreSQLOnlineStore()
        self.fv = _make_feature_view()
        self.store.update(self.config, [], [self.fv], [], [], False)
        yield
        self.container.stop()

    def _write(self, *rows):
        self.store.online_write_batch(self.config, self.fv, list(rows), None)

    def _drop_store_connections(self):
        # Like a server restart or failover: the server ends the store's
        # sessions, and the store only finds out on its next query.
        online_store = self.config.online_store
        with psycopg.connect(
            host=online_store.host,
            port=online_store.port,
            user=online_store.user,
            password=online_store.password,
            dbname=online_store.database,
            autocommit=True,
        ) as admin:
            admin.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                "WHERE datname = current_database() AND pid <> pg_backend_pid()"
            )

    def _read(self):
        event_ts, values = self.store.online_read(
            self.config, self.fv, [_entity_key()], ["trips_today"]
        )[0]
        return event_ts, values["trips_today"].int64_val

    def test_older_write_does_not_replace_newer_value(self):
        self._write(_row(NOW, 2))
        self._write(_row(NOW - timedelta(hours=5), 1))

        event_ts, trips = self._read()
        assert trips == 2
        assert event_ts == NOW

    def test_newer_write_replaces_value(self):
        self._write(_row(NOW - timedelta(hours=5), 1))
        self._write(_row(NOW, 2))

        assert self._read() == (NOW, 2)

    def test_write_with_same_event_ts_replaces_value(self):
        self._write(_row(NOW, 1))
        self._write(_row(NOW, 2))

        assert self._read() == (NOW, 2)

    def test_newest_row_in_a_batch_wins(self):
        self._write(_row(NOW, 2), _row(NOW - timedelta(hours=1), 1))

        assert self._read() == (NOW, 2)

    def test_row_without_event_ts_can_be_replaced(self):
        self._write(_row(NOW, 1))
        table = _table_id(self.config.project, self.fv)
        with self.store._get_conn(self.config) as conn, conn.cursor() as cur:
            cur.execute(f'UPDATE "{table}" SET event_ts = NULL')
            conn.commit()

        self._write(_row(NOW - timedelta(hours=5), 2))

        assert self._read() == (NOW - timedelta(hours=5), 2)

    def test_reconnects_after_the_server_drops_the_connection(self):
        self._write(_row(NOW, 2))
        self._drop_store_connections()

        # The query that runs into the dropped connection still fails...
        with pytest.raises(psycopg.OperationalError):
            self._read()
        # ...but the store opens a new connection for the next one.
        assert self._read() == (NOW, 2)

    async def test_async_reconnects_after_the_server_drops_the_connection(self):
        self._write(_row(NOW, 2))

        async def read():
            result = await self.store.online_read_async(
                self.config, self.fv, [_entity_key()], ["trips_today"]
            )
            event_ts, values = result[0]
            return event_ts, values["trips_today"].int64_val

        assert await read() == (NOW, 2)
        self._drop_store_connections()

        with pytest.raises(psycopg.OperationalError):
            await read()
        assert await read() == (NOW, 2)
