# Copyright 2021 The Feast Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import logging
import sys
import tempfile
import types
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock

import dill
import pytest

from feast import Field
from feast.batch_feature_view import BatchFeatureView
from feast.data_source import PushSource
from feast.entity import Entity
from feast.errors import (
    ConflictingFeatureViewNames,
    DataSourceObjectNotFoundException,
    FeatureViewPinConflict,
    PermissionNotFoundException,
)
from feast.feature_logging import LoggingConfig
from feast.feature_service import FeatureService
from feast.feature_view import FeatureView, FeatureViewState
from feast.infra.offline_stores.file_source import FileLoggingDestination, FileSource
from feast.infra.registry.sql import (
    FeastRegistrySchemaError,
    ProtoBytes,
    SqlRegistry,
    SqlRegistryConfig,
    feature_views,
)
from feast.infra.registry.sql import (
    metadata as registry_metadata,
)
from feast.on_demand_feature_view import OnDemandFeatureView
from feast.permissions.action import AuthzedAction
from feast.permissions.permission import Permission
from feast.permissions.policy import RoleBasedPolicy
from feast.protos.feast.core.Transformation_pb2 import (
    FeatureTransformationV2,
    UserDefinedFunctionV2,
)
from feast.stream_feature_view import StreamFeatureView
from feast.types import Float32
from feast.value_type import ValueType


@pytest.fixture
def sqlite_registry():
    """Create a temporary SQLite registry for testing."""
    fd, registry_path = tempfile.mkstemp()
    registry_config = SqlRegistryConfig(
        registry_type="sql",
        path=f"sqlite:///{registry_path}",
        purge_feast_metadata=False,
    )

    registry = SqlRegistry(registry_config, "test_project", None)
    yield registry
    registry.teardown()


@pytest.fixture
def shared_sqlite_db_path():
    """Return a shared SQLite DB path for cross-project tests."""
    fd, path = tempfile.mkstemp()
    yield path


def test_read_path_normalizes_bare_postgresql_scheme(caplog):
    """A bare `postgresql://` read_path is rewritten to the psycopg3 driver, the
    same way `path` is, and logs a migration warning. Without this, read_path
    silently falls back to psycopg2 while path uses psycopg3."""
    with caplog.at_level(logging.WARNING):
        config = SqlRegistryConfig(
            registry_type="sql",
            path="postgresql://localhost:5432/db",
            read_path="postgresql://localhost:5432/replica",
        )
    assert config.path == "postgresql+psycopg://localhost:5432/db"
    assert config.read_path == "postgresql+psycopg://localhost:5432/replica"
    # The migration warning names the read_path field specifically.
    assert "`read_path` of the `RegistryConfig`" in caplog.text


def test_read_path_normalized_when_registry_type_defaulted():
    """read_path normalization must still fire when registry_type is left to its
    default ('sql') rather than passed explicitly — the common real-world config."""
    config = SqlRegistryConfig(
        path="postgresql://localhost/db",
        read_path="postgresql://localhost/replica",
    )
    assert config.registry_type == "sql"
    assert config.read_path == "postgresql+psycopg://localhost/replica"


@pytest.mark.parametrize(
    "read_path",
    [
        "postgresql+psycopg2://localhost/replica",  # explicit psycopg2 preserved
        "postgresql+psycopg://localhost/replica",  # already psycopg3
        "mysql://localhost/replica",  # non-postgres left untouched
    ],
)
def test_read_path_leaves_explicit_scheme_untouched(read_path):
    config = SqlRegistryConfig(
        registry_type="sql",
        path="sqlite:///unused.db",
        read_path=read_path,
    )
    assert config.read_path == read_path


def test_read_path_none_stays_none():
    config = SqlRegistryConfig(registry_type="sql", path="sqlite:///unused.db")
    assert config.read_path is None


@pytest.mark.parametrize("field_name", ["path", "read_path"])
def test_postgres_normalization_only_rewrites_leading_scheme(field_name):
    raw_url = "postgresql://localhost/db?target=postgresql://replica"
    config_values = {
        "registry_type": "sql",
        "path": "sqlite:///unused.db",
    }
    config_values[field_name] = raw_url

    config = SqlRegistryConfig(**config_values)

    assert (
        getattr(config, field_name)
        == "postgresql+psycopg://localhost/db?target=postgresql://replica"
    )


def test_proto_columns_use_longblob_on_mysql():
    """On MySQL and MariaDB, serialized-proto columns must compile to LONGBLOB.

    MySQL maps SQLAlchemy's LargeBinary to BLOB, which caps at 64 KB and
    silently truncates larger protos (e.g. a FeatureView proto), later
    surfacing as a protobuf DecodeError. The dialect-aware ProtoBytes type
    must emit LONGBLOB so large protos round-trip intact. MariaDB is checked
    separately because SQLAlchemy 2.x reports dialect.name == "mariadb", which
    would miss a "mysql"-only variant.

    NOTE: this asserts only the compiled DDL type. The live >64 KB proto
    round-trip through a real MySQL/MariaDB connection is covered by
    test_apply_feature_view_large_proto_roundtrip_mysql in
    tests/integration/registration/test_universal_registry.py.
    """
    from sqlalchemy.dialects import mysql, postgresql, sqlite
    from sqlalchemy.schema import CreateTable

    # The MariaDB dialect lives at a SQLAlchemy-version-specific path; import it
    # defensively so the rest of this test still runs on SQLAlchemy 1.4.x (a
    # version the production code and dependency floor, >=1.4.19, support). The
    # always-present mysql dialect keeps the LONGBLOB assertion unconditional.
    try:
        from sqlalchemy.dialects.mysql.mariadb import MariaDBDialect

        mariadb_dialect = MariaDBDialect()
    except ImportError:  # pragma: no cover - only on SQLAlchemy builds w/o MariaDB
        mariadb_dialect = None

    # ProtoBytes columns share the same MetaData as every registry table, so
    # reach it through an already-imported table instead of a second import.
    registry_metadata = feature_views.metadata

    # Every column whose name ends in these suffixes stores a (potentially
    # large) serialized proto or its companion metadata blob.
    binary_suffixes = ("_proto", "_intervals", "user_metadata")

    checked = 0
    for table in registry_metadata.tables.values():
        binary_columns = [
            c.name for c in table.columns if c.name.endswith(binary_suffixes)
        ]
        # Guard against drift between this name-suffix heuristic and the
        # production type predicate (`column.type is ProtoBytes`) used by the
        # startup diagnostic: every suffix-matched column must be typed
        # ProtoBytes, and no ProtoBytes column may be missed by the suffix list.
        # Catches a proto column accidentally typed as plain LargeBinary.
        proto_typed_columns = [c.name for c in table.columns if c.type is ProtoBytes]
        assert set(binary_columns) == set(proto_typed_columns), (
            f"{table.name}: name-suffix vs ProtoBytes-typed columns disagree — "
            f"suffix={sorted(binary_columns)} typed={sorted(proto_typed_columns)}"
        )
        if not binary_columns:
            continue

        mysql_ddl = str(CreateTable(table).compile(dialect=mysql.dialect()))
        sqlite_ddl = str(CreateTable(table).compile(dialect=sqlite.dialect()))
        postgres_ddl = str(CreateTable(table).compile(dialect=postgresql.dialect()))
        mariadb_ddl = (
            str(CreateTable(table).compile(dialect=mariadb_dialect))
            if mariadb_dialect is not None
            else None
        )

        for col_name in binary_columns:
            # MySQL and MariaDB must use LONGBLOB for the column (not bare BLOB).
            assert f"{col_name} LONGBLOB" in mysql_ddl, (
                f"{table.name}.{col_name} should compile to LONGBLOB on MySQL, "
                f"got:\n{mysql_ddl}"
            )
            if mariadb_ddl is not None:
                assert f"{col_name} LONGBLOB" in mariadb_ddl, (
                    f"{table.name}.{col_name} should compile to LONGBLOB on "
                    f"MariaDB, got:\n{mariadb_ddl}"
                )
            # Other dialects keep LargeBinary's default mapping: BLOB on SQLite,
            # BYTEA on PostgreSQL.
            assert f"{col_name} BLOB" in sqlite_ddl, (
                f"{table.name}.{col_name} should compile to BLOB on SQLite, "
                f"got:\n{sqlite_ddl}"
            )
            assert f"{col_name} BYTEA" in postgres_ddl, (
                f"{table.name}.{col_name} should compile to BYTEA on PostgreSQL, "
                f"got:\n{postgres_ddl}"
            )
            checked += 1

    assert checked > 0, "expected at least one serialized-proto column to check"


def _mock_mysql_engine(dialect_name, stale_rows):
    """Build a MagicMock Engine that returns ``stale_rows`` from the BLOB query."""
    engine = MagicMock()
    engine.dialect.name = dialect_name
    conn = MagicMock()
    engine.connect.return_value.__enter__.return_value = conn
    conn.execute.return_value.fetchall.return_value = stale_rows
    return engine


@pytest.mark.parametrize("dialect_name", ["mysql", "mariadb"])
def test_warn_if_narrow_blob_columns_errors_on_stale(caplog, dialect_name):
    """On MySQL/MariaDB, stale BLOB registry columns log an error at startup."""
    engine = _mock_mysql_engine(
        dialect_name,
        [("feature_views", "feature_view_proto"), ("entities", "entity_proto")],
    )

    with caplog.at_level(logging.ERROR):
        SqlRegistry._warn_if_narrow_blob_columns(engine)

    assert "still typed BLOB" in caplog.text
    assert "feature_views.feature_view_proto" in caplog.text
    assert "entities.entity_proto" in caplog.text
    # Reported at ERROR so monitoring that filters below ERROR still catches it.
    assert any(r.levelno == logging.ERROR for r in caplog.records)


@pytest.mark.parametrize("dialect_name", ["mysql", "mariadb"])
def test_warn_if_narrow_blob_columns_silent_when_migrated(caplog, dialect_name):
    """A fully-migrated MySQL/MariaDB registry (no BLOB columns) stays silent."""
    engine = _mock_mysql_engine(dialect_name, [])

    with caplog.at_level(logging.ERROR):
        SqlRegistry._warn_if_narrow_blob_columns(engine)

    assert "still typed BLOB" not in caplog.text


def test_warn_if_narrow_blob_columns_does_not_refuse_to_start(caplog):
    """Stale columns are reported but must never raise — an upgrade can't break
    a registry whose protos all fit in 64 KB."""
    engine = _mock_mysql_engine("mysql", [("feature_views", "feature_view_proto")])

    # Must not raise.
    SqlRegistry._warn_if_narrow_blob_columns(engine)


def test_warn_if_narrow_blob_columns_skips_non_mysql():
    """Non-MySQL/MariaDB dialects skip the information_schema query entirely."""
    engine = MagicMock()
    engine.dialect.name = "sqlite"

    SqlRegistry._warn_if_narrow_blob_columns(engine)

    engine.connect.assert_not_called()


def test_init_runs_blob_check_on_read_and_write_engines(tmp_path, monkeypatch):
    """When read_path differs from path, the BLOB check runs on both engines."""
    checked_engines = []
    monkeypatch.setattr(
        SqlRegistry,
        "_warn_if_narrow_blob_columns",
        staticmethod(lambda engine, *args, **kwargs: checked_engines.append(engine)),
    )
    # Same sqlite file for both engines so create_all (write) and the cache
    # refresh (read) both see the registry tables, while remaining two distinct
    # Engine objects.
    db_url = f"sqlite:///{tmp_path / 'registry.db'}"
    config = SqlRegistryConfig(
        registry_type="sql",
        path=db_url,
        read_path=db_url,
        purge_feast_metadata=False,
    )

    registry = SqlRegistry(config, "test_project", None)
    try:
        assert registry.read_engine is not registry.write_engine
        assert checked_engines == [registry.write_engine, registry.read_engine]
    finally:
        registry.teardown()


def test_warn_if_narrow_blob_columns_swallows_query_errors(caplog):
    """A failing diagnostic query must never propagate out of registry init."""
    engine = MagicMock()
    engine.dialect.name = "mysql"
    engine.connect.return_value.__enter__.side_effect = Exception("connection refused")

    with caplog.at_level(logging.ERROR):
        # Must not raise even though the query path blows up.
        SqlRegistry._warn_if_narrow_blob_columns(engine)

    # The failure is demoted to a debug note, never an error/exception.
    assert "still typed BLOB" not in caplog.text


def test_sql_registry(sqlite_registry):
    """
    Test the SQL registry
    """
    entity = Entity(
        name="test_entity",
        description="Test entity for testing",
        tags={"test": "transaction"},
    )
    sqlite_registry.apply_entity(entity, "test_project")
    retrieved_entity = sqlite_registry.get_entity("test_entity", "test_project")
    assert retrieved_entity.name == "test_entity"
    assert retrieved_entity.description == "Test entity for testing"

    sqlite_registry.set_project_metadata("test_project", "test_key", "test_value")
    value = sqlite_registry.get_project_metadata("test_project", "test_key")
    assert value == "test_value"

    sqlite_registry.delete_entity("test_entity", "test_project")
    with pytest.raises(Exception):
        sqlite_registry.get_entity("test_entity", "test_project")


def test_delete_permission_refreshes_cache(sqlite_registry):
    permission = Permission(
        name="reader",
        types=FeatureView,
        policy=RoleBasedPolicy(roles=["reader"]),
        actions=[AuthzedAction.DESCRIBE],
    )
    sqlite_registry.apply_permission(permission, "test_project")
    assert [
        p.name
        for p in sqlite_registry.list_permissions("test_project", allow_cache=True)
    ] == ["reader"]

    sqlite_registry.delete_permission("reader", "test_project")

    assert sqlite_registry.list_permissions("test_project", allow_cache=True) == []
    with pytest.raises(PermissionNotFoundException):
        sqlite_registry.delete_permission("reader", "test_project")


def test_delete_entity_refreshes_cache(sqlite_registry):
    sqlite_registry.apply_entity(Entity(name="driver"), "test_project")
    assert [
        e.name for e in sqlite_registry.list_entities("test_project", allow_cache=True)
    ] == ["driver"]

    sqlite_registry.delete_entity("driver", "test_project")

    assert sqlite_registry.list_entities("test_project", allow_cache=True) == []


def test_delete_data_source_refreshes_cache(sqlite_registry):
    source = FileSource(
        name="driver_stats",
        path="driver_stats.parquet",
        timestamp_field="event_timestamp",
    )
    sqlite_registry.apply_data_source(source, "test_project")
    assert [
        ds.name
        for ds in sqlite_registry.list_data_sources("test_project", allow_cache=True)
    ] == ["driver_stats"]

    sqlite_registry.delete_data_source("driver_stats", "test_project")

    assert sqlite_registry.list_data_sources("test_project", allow_cache=True) == []
    with pytest.raises(DataSourceObjectNotFoundException):
        sqlite_registry.delete_data_source("driver_stats", "test_project")


def test_apply_feature_service_stores_new_logging_config(sqlite_registry):
    def build(path: str, sample_rate: float) -> FeatureService:
        return FeatureService(
            name="driver_service",
            features=[],
            logging_config=LoggingConfig(
                destination=FileLoggingDestination(path=path),
                sample_rate=sample_rate,
            ),
        )

    sqlite_registry.apply_feature_service(build("logs/a", 1.0), "test_project")
    sqlite_registry.apply_feature_service(build("logs/b", 0.5), "test_project")

    stored = sqlite_registry.get_feature_service(
        "driver_service", "test_project", allow_cache=False
    )
    assert stored.logging_config.destination.path == "logs/b"
    assert stored.logging_config.sample_rate == 0.5


def _build_feature_view(name: str, entity: Entity, source: FileSource) -> FeatureView:
    return FeatureView(
        name=name,
        entities=[entity],
        ttl=timedelta(days=1),
        schema=[Field(name="conv_rate", dtype=Float32)],
        source=source,
    )


def test_feature_view_name_conflict_between_stream_and_batch(sqlite_registry):
    entity = Entity(
        name="driver",
        value_type=ValueType.STRING,
        join_keys=["driver_id"],
    )
    sqlite_registry.apply_entity(entity, "test_project")

    file_source = FileSource(
        path="driver_stats.parquet",
        timestamp_field="event_timestamp",
        created_timestamp_column="created",
    )

    batch_view = _build_feature_view("driver_activity", entity, file_source)
    sqlite_registry.apply_feature_view(batch_view, "test_project")

    push_source = PushSource(name="driver_push", batch_source=file_source)
    stream_view = StreamFeatureView(
        name="driver_activity",
        source=push_source,
        entities=[entity],
        schema=[Field(name="conv_rate", dtype=Float32)],
        timestamp_field="event_timestamp",
    )

    with pytest.raises(ConflictingFeatureViewNames):
        sqlite_registry.apply_feature_view(stream_view, "test_project")


def test_repeat_pin_batch_feature_view_after_udf_rollback(sqlite_registry):
    """An accepted pin applies again unchanged, but not with a newly edited UDF."""
    entity = Entity(name="driver", join_keys=["driver_id"])
    sqlite_registry.apply_entity(entity, "test_project")
    file_source = FileSource(
        path="driver_stats.parquet",
        timestamp_field="event_timestamp",
        created_timestamp_column="created",
    )

    def make_view(udf, udf_string, version="latest"):
        return BatchFeatureView(
            name="driver_bfv",
            entities=[entity],
            mode="pandas",
            source=file_source,
            schema=[Field(name="out", dtype=Float32)],
            ttl=timedelta(days=1),
            udf=udf,
            udf_string=udf_string,
            version=version,
        )

    def udf_a(df):
        return df

    def udf_b(df):
        return df

    def udf_c(df):
        return df

    def assert_v0_active():
        stored = sqlite_registry.get_feature_view("driver_bfv", "test_project")
        assert stored.current_version_number == 0
        assert stored.feature_transformation.udf_string == "udf_a source"
        versions = sqlite_registry.list_feature_view_versions(
            "driver_bfv", "test_project"
        )
        assert [v["version_number"] for v in versions] == [0, 1]
        return stored

    sqlite_registry.apply_feature_view(make_view(udf_a, "udf_a source"), "test_project")
    sqlite_registry.apply_feature_view(make_view(udf_b, "udf_b source"), "test_project")

    # Roll back by changing only the version, then apply the same repository again.
    sqlite_registry.apply_feature_view(
        make_view(udf_b, "udf_b source", version="v0"), "test_project"
    )
    stored = assert_v0_active()
    sqlite_registry.apply_feature_view(
        make_view(udf_b, "udf_b source", version="v0"), "test_project"
    )
    assert_v0_active()

    # Re-applying the registry's own view, as a state update does, keeps the pin.
    sqlite_registry.apply_feature_view(stored, "test_project")
    sqlite_registry.apply_feature_view(
        make_view(udf_b, "udf_b source", version="v0"), "test_project"
    )
    assert_v0_active()

    with pytest.raises(FeatureViewPinConflict):
        sqlite_registry.apply_feature_view(
            make_view(udf_c, "udf_c source", version="v0"), "test_project"
        )
    assert_v0_active()

    # Changing only the version of the accepted declaration restores v1, while
    # a newly edited UDF is still rejected for that version.
    with pytest.raises(FeatureViewPinConflict):
        sqlite_registry.apply_feature_view(
            make_view(udf_c, "udf_c source", version="v1"), "test_project"
        )
    assert_v0_active()
    sqlite_registry.apply_feature_view(
        make_view(udf_b, "udf_b source", version="v1"), "test_project"
    )
    stored = sqlite_registry.get_feature_view("driver_bfv", "test_project")
    assert stored.current_version_number == 1
    assert stored.feature_transformation.udf_string == "udf_b source"
    versions = sqlite_registry.list_feature_view_versions("driver_bfv", "test_project")
    assert [v["version_number"] for v in versions] == [0, 1]

    # Pinning with the restored definition replaces the accepted declaration,
    # so going back to the v1 UDF is an edit again.
    sqlite_registry.apply_feature_view(
        make_view(udf_b, "udf_b source", version="v0"), "test_project"
    )
    assert_v0_active()
    sqlite_registry.apply_feature_view(
        make_view(udf_a, "udf_a source", version="v0"), "test_project"
    )
    with pytest.raises(FeatureViewPinConflict):
        sqlite_registry.apply_feature_view(
            make_view(udf_b, "udf_b source", version="v0"), "test_project"
        )
    assert_v0_active()


def test_repeat_pin_feature_view_after_schema_rollback(sqlite_registry):
    """The same holds for a FeatureView whose versions differ in schema."""
    entity = Entity(name="driver", join_keys=["driver_id"])
    sqlite_registry.apply_entity(entity, "test_project")
    file_source = FileSource(
        path="driver_stats.parquet",
        timestamp_field="event_timestamp",
        created_timestamp_column="created",
    )

    def make_view(features, version="latest"):
        return FeatureView(
            name="driver_fv",
            entities=[entity],
            ttl=timedelta(days=1),
            schema=[Field(name=name, dtype=Float32) for name in features],
            source=file_source,
            version=version,
        )

    def active_features():
        stored = sqlite_registry.get_feature_view("driver_fv", "test_project")
        assert stored.current_version_number == 0
        return sorted(feature.name for feature in stored.features)

    sqlite_registry.apply_feature_view(make_view(["a"]), "test_project")
    sqlite_registry.apply_feature_view(make_view(["a", "b"]), "test_project")

    for _ in range(2):
        sqlite_registry.apply_feature_view(
            make_view(["a", "b"], version="v0"), "test_project"
        )
        assert active_features() == ["a"]

    with pytest.raises(FeatureViewPinConflict):
        sqlite_registry.apply_feature_view(
            make_view(["a", "c"], version="v0"), "test_project"
        )

    sqlite_registry.apply_feature_view(make_view(["a"], version="v0"), "test_project")
    with pytest.raises(FeatureViewPinConflict):
        sqlite_registry.apply_feature_view(
            make_view(["a", "b"], version="v0"), "test_project"
        )
    assert active_features() == ["a"]


def _serialize_udf_referencing_module(module_name: str) -> bytes:
    """Create a dill-serialized UDF that references a fake module.

    The function is defined inside a temporary module so that dill records
    a dependency on that module. After serialization, the module is removed
    from sys.modules so that deserializing the bytes will raise
    ModuleNotFoundError.
    """
    mod = types.ModuleType(module_name)
    mod.__package__ = module_name
    sys.modules[module_name] = mod
    exec("def _udf(x): return x", mod.__dict__)
    udf_bytes = dill.dumps(mod._udf)
    del sys.modules[module_name]
    return udf_bytes


def test_shared_registry_cross_project_udf_does_not_crash(shared_sqlite_db_path):
    """Initializing a SqlRegistry must not crash when another project in the
    same database has a feature view whose UDF references a module that is
    not installed in the current environment.

    Before the fix, proto() called from_proto() on every feature view across
    all projects, triggering dill.loads() which raised ModuleNotFoundError.
    """
    db_url = f"sqlite:///{shared_sqlite_db_path}"
    config = SqlRegistryConfig(
        registry_type="sql", path=db_url, purge_feast_metadata=False
    )

    registry_a = SqlRegistry(config, "project_a", None)

    entity = Entity(name="driver", join_keys=["driver_id"])
    registry_a.apply_entity(entity, "project_a")

    file_source = FileSource(
        path="driver_stats.parquet",
        timestamp_field="event_timestamp",
        created_timestamp_column="created",
    )
    fv = FeatureView(
        name="driver_features",
        entities=[entity],
        ttl=timedelta(days=1),
        schema=[Field(name="conv_rate", dtype=Float32)],
        source=file_source,
    )
    registry_a.apply_feature_view(fv, "project_a")

    # Inject a UDF body that references a non-existent module directly into
    # the DB, simulating a feature view from another project that uses a
    # module not available in this environment.
    fake_udf_bytes = _serialize_udf_referencing_module("nonexistent_project_module")

    fv_proto = fv.to_proto()
    fv_proto.spec.project = "project_a"
    fv_proto.spec.feature_transformation.CopyFrom(
        FeatureTransformationV2(
            user_defined_function=UserDefinedFunctionV2(
                name="fake_udf",
                body=fake_udf_bytes,
                body_text="def _udf(x): return x",
                mode="python",
            )
        )
    )
    with registry_a.write_engine.begin() as conn:
        from sqlalchemy import update

        stmt = (
            update(feature_views)
            .where(
                feature_views.c.feature_view_name == "driver_features",
                feature_views.c.project_id == "project_a",
            )
            .values(feature_view_proto=fv_proto.SerializeToString())
        )
        conn.execute(stmt)

    # Creating a new SqlRegistry for project_b against the same DB should
    # NOT crash even though project_a has a UDF referencing an unavailable
    # module. proto() should read raw protos without deserializing UDFs.
    registry_b = SqlRegistry(config, "project_b", None)

    entity_b = Entity(name="customer", join_keys=["customer_id"])
    registry_b.apply_entity(entity_b, "project_b")
    retrieved = registry_b.get_entity("customer", "project_b")
    assert retrieved.name == "customer"

    # Verify project_a's data is still accessible in the cached proto
    proto = registry_b.proto()
    project_names = [p.spec.name for p in proto.projects]
    assert "project_a" in project_names
    assert "project_b" in project_names

    fv_names = [fv.spec.name for fv in proto.feature_views]
    assert "driver_features" in fv_names

    registry_a.teardown()


def test_list_all_feature_views_updated_since(sqlite_registry):
    """Test that _list_all_feature_views filters by updated_since at the SQL level."""
    entity = Entity(
        name="driver",
        value_type=ValueType.STRING,
        join_keys=["driver_id"],
    )
    sqlite_registry.apply_entity(entity, "test_project")

    file_source = FileSource(
        path="driver_stats.parquet",
        timestamp_field="event_timestamp",
        created_timestamp_column="created",
    )

    fv1 = _build_feature_view("driver_activity_1", entity, file_source)
    fv2 = _build_feature_view("driver_activity_2", entity, file_source)
    sqlite_registry.apply_feature_view(fv1, "test_project")
    sqlite_registry.apply_feature_view(fv2, "test_project")

    # Filtering with a past timestamp returns all feature views
    past = datetime(2000, 1, 1, tzinfo=timezone.utc)
    result = sqlite_registry.list_all_feature_views("test_project", updated_since=past)
    assert len(result) == 2

    # Filtering with a future timestamp returns nothing
    future = datetime(2999, 1, 1, tzinfo=timezone.utc)
    result = sqlite_registry.list_all_feature_views(
        "test_project", updated_since=future
    )
    assert len(result) == 0

    # No filter returns all feature views
    result = sqlite_registry.list_all_feature_views("test_project")
    assert len(result) == 2


def test_list_feature_views_updated_since(sqlite_registry):
    """Test that _list_feature_views respects updated_since via SQL WHERE clause."""
    entity = Entity(
        name="rider",
        value_type=ValueType.STRING,
        join_keys=["rider_id"],
    )
    sqlite_registry.apply_entity(entity, "test_project")

    file_source = FileSource(
        path="rider_stats.parquet",
        timestamp_field="event_timestamp",
        created_timestamp_column="created",
    )

    fv = _build_feature_view("rider_activity", entity, file_source)
    sqlite_registry.apply_feature_view(fv, "test_project")

    # A cutoff just before the feature view was applied returns it
    before = datetime.now(tz=timezone.utc) - timedelta(seconds=60)
    result = sqlite_registry._list_feature_views(
        "test_project", tags=None, updated_since=before
    )
    assert any(fv.name == "rider_activity" for fv in result)

    # A cutoff in the future returns nothing
    future = datetime(2999, 1, 1, tzinfo=timezone.utc)
    result = sqlite_registry._list_feature_views(
        "test_project", tags=None, updated_since=future
    )
    assert len(result) == 0


def test_list_feature_views_updated_since_naive_treated_as_utc(sqlite_registry):
    """A naive updated_since is treated as UTC, not local time, in the SQL filter."""
    entity = Entity(
        name="courier",
        value_type=ValueType.STRING,
        join_keys=["courier_id"],
    )
    sqlite_registry.apply_entity(entity, "test_project")

    file_source = FileSource(
        path="courier_stats.parquet",
        timestamp_field="event_timestamp",
        created_timestamp_column="created",
    )

    fv = _build_feature_view("courier_activity", entity, file_source)
    sqlite_registry.apply_feature_view(fv, "test_project")

    # A naive past cutoff (interpreted as UTC) should return the feature view
    past_naive = datetime(2000, 1, 1)
    result = sqlite_registry._list_feature_views(
        "test_project", tags=None, updated_since=past_naive
    )
    assert any(fv.name == "courier_activity" for fv in result)

    # The equivalent UTC-aware cutoff must produce the same result
    past_aware = datetime(2000, 1, 1, tzinfo=timezone.utc)
    result_aware = sqlite_registry._list_feature_views(
        "test_project", tags=None, updated_since=past_aware
    )
    assert len(result) == len(result_aware)


def test_cache_mode_none_reads_registry_directly(tmp_path):
    """With cache_mode='none' the SQL registry never builds an in-memory copy and
    reads that allow the cache see writes immediately."""
    from unittest.mock import patch

    config = SqlRegistryConfig(
        registry_type="sql",
        path=f"sqlite:///{tmp_path / 'registry.db'}",
        cache_mode="none",
    )
    with patch.object(SqlRegistry, "proto") as mock_proto:
        registry = SqlRegistry(config, "test_project", None)

        registry.apply_entity(Entity(name="driver"), "test_project")
        assert [
            e.name for e in registry.list_entities("test_project", allow_cache=True)
        ] == ["driver"]
        assert (
            registry.get_entity("driver", "test_project", allow_cache=True).name
            == "driver"
        )

        registry.apply_entity(Entity(name="customer"), "test_project")
        assert sorted(
            e.name for e in registry.list_entities("test_project", allow_cache=True)
        ) == ["customer", "driver"]

        registry.delete_entity("driver", "test_project")
        assert [
            e.name for e in registry.list_entities("test_project", allow_cache=True)
        ] == ["customer"]

        registry.refresh()
        mock_proto.assert_not_called()

    assert registry.cached_registry_proto_created is None
    registry.teardown()


class TestSchemaMode:
    def test_schema_mode_auto_creates_tables(self, tmp_path):
        """Default schema_mode='auto' creates tables on init (existing behavior)."""
        db_file = tmp_path / "auto.db"
        config = SqlRegistryConfig(
            registry_type="sql",
            path=f"sqlite:///{db_file}",
            schema_mode="auto",
        )
        registry = SqlRegistry(config, "test_project", None)
        from sqlalchemy import create_engine, inspect

        engine = create_engine(f"sqlite:///{db_file}")
        tables = set(inspect(engine).get_table_names())
        expected = set(registry_metadata.tables.keys())
        assert expected.issubset(tables)
        engine.dispose()
        registry.teardown()

    def test_schema_mode_verify_raises_when_tables_missing(self, tmp_path):
        """schema_mode='verify' raises FeastRegistrySchemaError on empty database."""
        db_file = tmp_path / "verify_empty.db"
        config = SqlRegistryConfig(
            registry_type="sql",
            path=f"sqlite:///{db_file}",
            schema_mode="verify",
        )
        with pytest.raises(FeastRegistrySchemaError, match="missing tables"):
            SqlRegistry(config, "test_project", None)

    def test_schema_mode_verify_passes_when_tables_exist(self, tmp_path):
        """schema_mode='verify' succeeds when schema was pre-created."""
        db_file = tmp_path / "verify_ok.db"
        db_url = f"sqlite:///{db_file}"
        from sqlalchemy import create_engine

        engine = create_engine(db_url)
        registry_metadata.create_all(engine)
        engine.dispose()

        config = SqlRegistryConfig(
            registry_type="sql",
            path=db_url,
            schema_mode="verify",
        )
        registry = SqlRegistry(config, "test_project", None)
        registry.teardown()

    def test_schema_mode_skip_does_not_run_ddl(self, tmp_path):
        """schema_mode='skip' calls neither create_all nor _verify_schema."""
        from unittest.mock import patch

        db_file = tmp_path / "skip.db"
        db_url = f"sqlite:///{db_file}"
        from sqlalchemy import create_engine

        engine = create_engine(db_url)
        registry_metadata.create_all(engine)
        engine.dispose()

        with (
            patch.object(registry_metadata, "create_all") as mock_create,
            patch.object(SqlRegistry, "_verify_schema") as mock_verify,
        ):
            config = SqlRegistryConfig(
                registry_type="sql",
                path=db_url,
                schema_mode="skip",
            )
            SqlRegistry(config, "test_project", None)
            mock_create.assert_not_called()
            mock_verify.assert_not_called()

    def test_schema_mode_invalid_value_rejected(self):
        """schema_mode only accepts 'auto', 'verify', 'skip'."""
        from pydantic import ValidationError

        with pytest.raises(ValidationError):
            SqlRegistryConfig(
                registry_type="sql",
                path="sqlite:///dummy.db",
                schema_mode="bogus",
            )


@pytest.mark.parametrize("kind", ["batch", "stream", "on_demand"])
def test_apply_feature_view_persists_enabled_toggle(sqlite_registry, kind):
    entity = Entity(name="driver", join_keys=["driver_id"])
    file_source = FileSource(
        name="source", path="data.parquet", timestamp_field="event_timestamp"
    )
    batch_view = _build_feature_view("batch_view", entity, file_source)
    if kind == "batch":
        view = batch_view
    elif kind == "stream":
        view = StreamFeatureView(
            name="stream_view",
            entities=[entity],
            schema=[Field(name="conv_rate", dtype=Float32)],
            source=PushSource(name="push", batch_source=file_source),
            ttl=timedelta(days=1),
        )
    else:
        view = OnDemandFeatureView(
            name="on_demand_view",
            sources=[batch_view],
            schema=[Field(name="out", dtype=Float32)],
            mode="python",
            udf=lambda features: {"out": [1.0]},
            udf_string="udf",
        )
    sqlite_registry.apply_feature_view(view, "test_project")

    def stored():
        return sqlite_registry.get_any_feature_view(
            view.name, "test_project", allow_cache=False
        )

    for enabled in (False, True, False):
        feature_view = stored()
        feature_view.enabled = enabled
        sqlite_registry.apply_feature_view(feature_view, "test_project")
        assert stored().enabled is enabled


def test_apply_feature_view_keeps_state_when_applied_without_one(sqlite_registry):
    entity = Entity(name="driver", join_keys=["driver_id"])
    file_source = FileSource(
        name="source", path="data.parquet", timestamp_field="event_timestamp"
    )

    def definition(description):
        view = _build_feature_view("batch_view", entity, file_source)
        view.description = description
        return view

    def stored():
        return sqlite_registry.get_feature_view(
            "batch_view", "test_project", allow_cache=False
        )

    sqlite_registry.apply_feature_view(definition(""), "test_project")
    feature_view = stored()
    feature_view.state = FeatureViewState.GENERATED
    feature_view.description = "new"
    sqlite_registry.apply_feature_view(feature_view, "test_project")
    feature_view = stored()
    feature_view.enabled = False
    sqlite_registry.apply_feature_view(feature_view, "test_project")

    sqlite_registry.apply_feature_view(definition("new"), "test_project")

    assert stored().enabled is True
    assert stored().state == FeatureViewState.GENERATED
