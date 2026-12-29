"""Integration tests for batched MySQL online reads.

The batched path must return exactly what the generic per-feature-view path
returns. These run against a real database because the unit tests only imitate how
MySQL evaluates the UNION ALL and compares collations.

Run with: pytest --integration sdk/python/tests/integration/online_store/test_mysql_batched_read.py
"""

import shutil
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import pytest

from feast import Entity, FeatureView
from feast.field import Field
from feast.infra.online_stores.mysql_online_store.mysql import (
    MySQLOnlineStore,
    MySQLOnlineStoreConfig,
)
from feast.infra.online_stores.online_store import OnlineStore
from feast.protos.feast.serving.ServingService_pb2 import (
    FieldStatus,
    GetOnlineFeaturesResponse,
)
from feast.protos.feast.types.EntityKey_pb2 import EntityKey as EntityKeyProto
from feast.protos.feast.types.Value_pb2 import Value as ValueProto
from feast.repo_config import RegistryConfig, RepoConfig
from feast.types import Int64
from feast.value_type import ValueType

DRIVER = Entity(name="driver", join_keys=["driver_id"], value_type=ValueType.INT64)
DRIVER_IDS = [1001, 1002, 1003]


def _feature_view(name: str) -> FeatureView:
    return FeatureView(
        name=name,
        entities=[DRIVER],
        ttl=timedelta(days=1),
        schema=[Field(name="driver_id", dtype=Int64), Field(name="feat", dtype=Int64)],
    )


@pytest.mark.integration
@pytest.mark.skipif(not shutil.which("docker"), reason="Docker not available")
class TestMySQLBatchedRead:
    @pytest.fixture(autouse=True)
    def setup_mysql(self, tmp_path):
        try:
            from testcontainers.mysql import MySqlContainer
        except ImportError:
            pytest.skip("testcontainers[mysql] not installed")

        container = MySqlContainer(
            "mysql:8.0",
            username="root",
            password="testpass",  # pragma: allowlist secret
            dbname="feast",
            dialect="pymysql",
        ).with_exposed_ports(3306)
        with container:
            self.store = MySQLOnlineStore()
            self.config = RepoConfig(
                project="batched",
                provider="local",
                online_store=MySQLOnlineStoreConfig(
                    host=container.get_container_host_ip(),
                    port=int(container.get_exposed_port(3306)),
                    user="root",
                    password="testpass",  # pragma: allowlist secret
                    database="feast",
                ),
                registry=RegistryConfig(path=str(tmp_path / "registry.pb")),
                entity_key_serialization_version=3,
            )
            yield

    def _create(self, name, values):
        """Create a view's table holding ``values``, a map of driver id to feature."""
        fv = _feature_view(name)
        self.store.update(self.config, [], [fv], [], [], False)
        now = datetime.now(tz=timezone.utc)
        rows = [
            (
                EntityKeyProto(
                    join_keys=["driver_id"], entity_values=[ValueProto(int64_val=i)]
                ),
                {"feat": ValueProto(int64_val=value)},
                now,
                now,
            )
            for i, value in values.items()
        ]
        self.store.online_write_batch(self.config, fv, rows, None)
        return fv, ["feat"]

    def _read(self, grouped_refs, reader):
        """Return the response and the number of statements it took."""
        response = GetOnlineFeaturesResponse()
        cursor_class = self.store._get_conn(self.config).cursorclass
        with patch.object(
            cursor_class, "execute", autospec=True, side_effect=cursor_class.execute
        ) as execute:
            reader._read_features_per_fv(
                self.store,
                self.config,
                grouped_refs,
                {"driver_id": [ValueProto(int64_val=i) for i in DRIVER_IDS]},
                {"driver": "driver_id"},
                response,
                True,
                False,
            )
        return response, execute.call_count

    def test_batched_matches_generic_path_in_one_statement(self):
        """Views sharing a feature name keep their own values and missing rows."""
        grouped_refs = [
            self._create("fv_a", dict(zip(DRIVER_IDS, (10, 11, 12)))),
            self._create("fv_b", dict(zip(DRIVER_IDS, (20, 21, 22)))),
            self._create("fv_sparse", {DRIVER_IDS[1]: 7}),
        ]

        batched, batched_statements = self._read(grouped_refs, MySQLOnlineStore)
        generic, generic_statements = self._read(grouped_refs, OnlineStore)

        assert batched == generic
        assert [v.int64_val for v in batched.results[0].values] == [10, 11, 12]
        assert [v.int64_val for v in batched.results[1].values] == [20, 21, 22]
        assert list(batched.results[2].statuses) == [
            FieldStatus.NOT_FOUND,
            FieldStatus.PRESENT,
            FieldStatus.NOT_FOUND,
        ]
        assert (batched_statements, generic_statements) == (1, 9)

    def test_tables_with_different_collations(self):
        """Tables created under different server defaults can still be combined."""
        grouped_refs = [
            self._create("fv_old", {DRIVER_IDS[0]: 1}),
            self._create("fv_new", {DRIVER_IDS[0]: 2}),
        ]
        self.store._get_conn(self.config).cursor().execute(
            "ALTER TABLE batched_fv_old "
            "CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci"
        )

        batched, _ = self._read(grouped_refs, MySQLOnlineStore)
        generic, _ = self._read(grouped_refs, OnlineStore)

        assert batched == generic
        assert batched.results[0].values[0].int64_val == 1
        assert batched.results[1].values[0].int64_val == 2
