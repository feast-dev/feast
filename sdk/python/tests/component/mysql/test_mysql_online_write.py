"""Integration tests for MySQL online store writes.

Run with: pytest sdk/python/tests/component/mysql/test_mysql_online_write.py
"""

import shutil
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import pytest
from pymysql.err import OperationalError

from feast import Entity, FeatureView
from feast.field import Field
from feast.infra.online_stores.mysql_online_store.mysql import (
    MySQLOnlineStore,
    MySQLOnlineStoreConfig,
    _table_id,
)
from feast.protos.feast.types.EntityKey_pb2 import EntityKey as EntityKeyProto
from feast.protos.feast.types.Value_pb2 import Value as ValueProto
from feast.repo_config import RegistryConfig, RepoConfig
from feast.types import Int64
from feast.value_type import ValueType

# The table stores event_ts as a TIMESTAMP without fractional seconds, and
# online_read returns it as a naive UTC datetime.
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


def _row(event_ts, trips, driver_id=1001):
    val = ValueProto()
    val.int64_val = trips
    return (_entity_key(driver_id), {"trips_today": val}, event_ts, event_ts)


@pytest.mark.skipif(
    not shutil.which("docker"),
    reason="Docker not available",
)
class TestMySQLOnlineWrite:
    @pytest.fixture(autouse=True)
    def setup_mysql(self):
        try:
            from testcontainers.mysql import MySqlContainer
        except ImportError:
            pytest.skip("testcontainers[mysql] not installed")

        self.container = MySqlContainer(
            "mysql:8.0",
            username="root",
            password="testpass",  # pragma: allowlist secret
            dbname="feast",
            dialect="pymysql",
        ).with_exposed_ports(3306)
        self.container.start()
        self.config = self._make_config()
        self.store = MySQLOnlineStore()
        self.fv = _make_feature_view()
        self.store.update(self.config, [], [self.fv], [], [], False)
        yield
        self.container.stop()

    def _make_config(self, batch_write=False, **online_store):
        return RepoConfig(
            project="test_project",
            provider="local",
            online_store=MySQLOnlineStoreConfig(
                type="mysql",
                host="localhost",
                port=int(self.container.get_exposed_port(3306)),
                user="root",
                password="testpass",  # pragma: allowlist secret
                database="feast",
                batch_write=batch_write,
                **online_store,
            ),
            registry=RegistryConfig(path="/tmp/test_mysql_write_registry.pb"),
            entity_key_serialization_version=3,
        )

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
        table = _table_id(self.config.project, self.fv)
        conn = self.store._get_conn(self.config)
        with conn.cursor() as cur:
            cur.execute(f"UPDATE {table} SET event_ts = NULL")
        conn.commit()

        self._write(_row(NOW - timedelta(hours=5), 2))

        assert self._read() == (_naive(NOW - timedelta(hours=5)), 2)

    def test_reconnects_after_the_server_closes_an_idle_connection(self):
        self._write(_row(NOW, 2))
        # Have the server drop this connection after a second of idle time,
        # like it does after wait_timeout (8 hours by default).
        with self.store._get_conn(self.config).cursor() as cur:
            cur.execute("SET SESSION wait_timeout = 1")
        time.sleep(3)

        assert self._read() == (_naive(NOW), 2)

    def test_read_fails_in_time_when_the_server_stops_answering(self):
        self._write(_row(NOW, 2))
        self.config = self._make_config(read_timeout=2)
        self.store = MySQLOnlineStore()
        assert self._read() == (_naive(NOW), 2)

        # The connection stays open, but nothing answers.
        container = self.container.get_wrapped_container()
        container.pause()
        try:
            started = time.monotonic()
            with pytest.raises(OperationalError):
                self._read()
            waited = time.monotonic() - started
        finally:
            container.unpause()

        assert waited < 10
        assert self._read() == (_naive(NOW), 2)

    def test_concurrent_reads_return_their_own_rows(self):
        drivers = range(1, 21)
        self._write(*(_row(NOW, driver * 10, driver) for driver in drivers))

        def read(driver):
            _, values = self.store.online_read(
                self.config, self.fv, [_entity_key(driver)], ["trips_today"]
            )[0]
            return values["trips_today"].int64_val

        asked = list(drivers) * 20
        with ThreadPoolExecutor(8) as pool:
            assert list(pool.map(read, asked)) == [driver * 10 for driver in asked]

    def test_batch_write_store_reads_what_another_thread_wrote(self):
        self._write(_row(NOW - timedelta(hours=5), 1))
        # With batch_write, connections don't autocommit.
        batch_config = self._make_config(batch_write=True)

        def read():
            _, values = self.store.online_read(
                batch_config, self.fv, [_entity_key()], ["trips_today"]
            )[0]
            return values["trips_today"].int64_val

        with ThreadPoolExecutor(1) as reader:
            assert reader.submit(read).result() == 1
            self._write(_row(NOW, 2))
            assert reader.submit(read).result() == 2
