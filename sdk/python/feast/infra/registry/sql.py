import json
import logging
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import (
    Any,
    Callable,
    Dict,
    Generator,
    List,
    Literal,
    Optional,
    Union,
    cast,
)

from pydantic import StrictInt, StrictStr, field_validator
from sqlalchemy import (  # type: ignore
    BigInteger,
    Column,
    Index,
    Integer,
    LargeBinary,
    MetaData,
    String,
    Table,
    Text,
    bindparam,
    create_engine,
    delete,
    func,
    insert,
    select,
    text,
    update,
)
from sqlalchemy import (
    inspect as sa_inspect,
)
from sqlalchemy.dialects import mysql
from sqlalchemy.engine import Engine
from sqlalchemy.exc import IntegrityError

from feast import utils
from feast.base_feature_view import BaseFeatureView
from feast.data_source import DataSource
from feast.entity import Entity
from feast.errors import (
    ConcurrentVersionConflict,
    DataSourceObjectNotFoundException,
    EntityNotFoundException,
    FeatureServiceNotFoundException,
    FeatureViewNotFoundException,
    FeatureViewPinConflict,
    FeatureViewVersionNotFound,
    PermissionNotFoundException,
    ProjectNotFoundException,
    ProjectObjectNotFoundException,
    SavedDatasetNotFound,
    ValidationReferenceNotFound,
)
from feast.feature_service import FeatureService
from feast.feature_view import FeatureView, FeatureViewState
from feast.infra.infra_object import Infra
from feast.infra.registry.caching_registry import CachingRegistry
from feast.labeling.label_view import LabelView
from feast.on_demand_feature_view import OnDemandFeatureView
from feast.permissions.permission import Permission
from feast.project import Project
from feast.project_metadata import ProjectMetadata
from feast.protos.feast.core.DataSource_pb2 import DataSource as DataSourceProto
from feast.protos.feast.core.Entity_pb2 import Entity as EntityProto
from feast.protos.feast.core.FeatureService_pb2 import (
    FeatureService as FeatureServiceProto,
)
from feast.protos.feast.core.FeatureView_pb2 import FeatureView as FeatureViewProto
from feast.protos.feast.core.InfraObject_pb2 import Infra as InfraProto
from feast.protos.feast.core.LabelView_pb2 import LabelView as LabelViewProto
from feast.protos.feast.core.OnDemandFeatureView_pb2 import (
    OnDemandFeatureView as OnDemandFeatureViewProto,
)
from feast.protos.feast.core.Permission_pb2 import Permission as PermissionProto
from feast.protos.feast.core.Project_pb2 import Project as ProjectProto
from feast.protos.feast.core.Registry_pb2 import Registry as RegistryProto
from feast.protos.feast.core.SavedDataset_pb2 import SavedDataset as SavedDatasetProto
from feast.protos.feast.core.StreamFeatureView_pb2 import (
    StreamFeatureView as StreamFeatureViewProto,
)
from feast.protos.feast.core.ValidationProfile_pb2 import (
    ValidationReference as ValidationReferenceProto,
)
from feast.repo_config import RegistryConfig
from feast.saved_dataset import SavedDataset, ValidationReference
from feast.stream_feature_view import StreamFeatureView
from feast.utils import _utc_now
from feast.version_utils import (
    generate_version_id,
    parse_version,
    version_tag,
)

metadata = MetaData()

# Serialized protos (and their accompanying metadata blobs) can grow well past
# 64 KB — a single FeatureView proto routinely does. On MySQL, SQLAlchemy's
# LargeBinary maps to BLOB, which silently truncates anything over 64 KB and
# later surfaces as a protobuf DecodeError when the registry is read back
# (e.g. `feast serve` failing to load). Use LONGBLOB (up to 4 GB) on MySQL while
# keeping LargeBinary's default mapping on every other dialect.
#
# "mysql" and "mariadb" are registered separately because SQLAlchemy 2.x reports
# dialect.name == "mariadb" for MariaDB connections, which would otherwise miss
# the variant and fall back to BLOB. The variants are chained (rather than passed
# as variadic dialect names to a single with_variant call) so the expression also
# works on SQLAlchemy 1.4.x, which Feast still supports and which only accepts a
# single dialect name per with_variant call.
#
# NOTE for contributors: any new binary column that stores a serialized proto or
# blob metadata must use ProtoBytes, not LargeBinary directly, or the 64 KB
# MySQL/MariaDB truncation bug reappears silently.
ProtoBytes = (
    LargeBinary()
    .with_variant(mysql.LONGBLOB(), "mysql")
    .with_variant(mysql.LONGBLOB(), "mariadb")
)


projects = Table(
    "projects",
    metadata,
    Column("project_id", String(255), primary_key=True),
    Column("project_name", String(255), nullable=False),
    Column("last_updated_timestamp", BigInteger, nullable=False),
    Column("project_proto", ProtoBytes, nullable=False),
)

Index("idx_projects_project_id", projects.c.project_id)

entities = Table(
    "entities",
    metadata,
    Column("entity_name", String(255), primary_key=True),
    Column("project_id", String(255), primary_key=True),
    Column("last_updated_timestamp", BigInteger, nullable=False),
    Column("entity_proto", ProtoBytes, nullable=False),
)

Index("idx_entities_project_id", entities.c.project_id)

data_sources = Table(
    "data_sources",
    metadata,
    Column("data_source_name", String(255), primary_key=True),
    Column("project_id", String(255), primary_key=True),
    Column("last_updated_timestamp", BigInteger, nullable=False),
    Column("data_source_proto", ProtoBytes, nullable=False),
)

Index("idx_data_sources_project_id", data_sources.c.project_id)

feature_views = Table(
    "feature_views",
    metadata,
    Column("feature_view_name", String(255), primary_key=True),
    Column("project_id", String(255), primary_key=True),
    Column("last_updated_timestamp", BigInteger, nullable=False),
    Column("materialized_intervals", ProtoBytes, nullable=True),
    Column("feature_view_proto", ProtoBytes, nullable=False),
    Column("user_metadata", ProtoBytes, nullable=True),
)

Index("idx_feature_views_project_id", feature_views.c.project_id)

stream_feature_views = Table(
    "stream_feature_views",
    metadata,
    Column("feature_view_name", String(255), primary_key=True),
    Column("project_id", String(255), primary_key=True),
    Column("last_updated_timestamp", BigInteger, nullable=False),
    Column("feature_view_proto", ProtoBytes, nullable=False),
    Column("user_metadata", ProtoBytes, nullable=True),
)

Index("idx_stream_feature_views_project_id", stream_feature_views.c.project_id)

on_demand_feature_views = Table(
    "on_demand_feature_views",
    metadata,
    Column("feature_view_name", String(255), primary_key=True),
    Column("project_id", String(255), primary_key=True),
    Column("last_updated_timestamp", BigInteger, nullable=False),
    Column("feature_view_proto", ProtoBytes, nullable=False),
    Column("user_metadata", ProtoBytes, nullable=True),
)

Index("idx_on_demand_feature_views_project_id", on_demand_feature_views.c.project_id)

label_views = Table(
    "label_views",
    metadata,
    Column("feature_view_name", String(255), primary_key=True),
    Column("project_id", String(255), primary_key=True),
    Column("last_updated_timestamp", BigInteger, nullable=False),
    Column("feature_view_proto", ProtoBytes, nullable=False),
    Column("user_metadata", ProtoBytes, nullable=True),
)

Index("idx_label_views_project_id", label_views.c.project_id)

feature_services = Table(
    "feature_services",
    metadata,
    Column("feature_service_name", String(255), primary_key=True),
    Column("project_id", String(255), primary_key=True),
    Column("last_updated_timestamp", BigInteger, nullable=False),
    Column("feature_service_proto", ProtoBytes, nullable=False),
)

Index("idx_feature_services_project_id", feature_services.c.project_id)

saved_datasets = Table(
    "saved_datasets",
    metadata,
    Column("saved_dataset_name", String(255), primary_key=True),
    Column("project_id", String(255), primary_key=True),
    # Denormalized catalog fields for SQL filtering (also stored in proto).
    # Empty string defaults keep classic feature-retrieval SavedDatasets valid.
    Column("namespace", String(255), nullable=False, server_default=""),
    Column("collection", String(255), nullable=False, server_default=""),
    Column("asset_type", String(64), nullable=False, server_default=""),
    Column("format", String(64), nullable=False, server_default=""),
    Column("metadata_location", String(2048), nullable=False, server_default=""),
    Column("asset_uuid", String(36), nullable=False, server_default=""),
    Column("last_updated_timestamp", BigInteger, nullable=False),
    Column("saved_dataset_proto", ProtoBytes, nullable=False),
)

Index("idx_saved_datasets_project_id", saved_datasets.c.project_id)
Index(
    "idx_saved_datasets_project_namespace",
    saved_datasets.c.project_id,
    saved_datasets.c.namespace,
)
Index(
    "idx_saved_datasets_project_asset_type",
    saved_datasets.c.project_id,
    saved_datasets.c.asset_type,
)
Index(
    "idx_saved_datasets_project_asset_uuid",
    saved_datasets.c.project_id,
    saved_datasets.c.asset_uuid,
)

# First-class catalog collections (empty collections no longer need Project tags).
# Logical relationship to saved_datasets.namespace/collection is enforced in
# application code (same pattern as other Feast registry tables — no cross-DB FKs).
catalog_collections = Table(
    "catalog_collections",
    metadata,
    Column("project_id", String(255), primary_key=True),
    Column("namespace", String(255), primary_key=True),
    Column("collection_name", String(255), primary_key=True),
    # No server_default: MySQL rejects defaults on TEXT columns. Every insert sets both.
    Column("description", Text, nullable=False),
    Column("properties_json", Text, nullable=False),
    Column("last_updated_timestamp", BigInteger, nullable=False),
)

Index(
    "idx_catalog_collections_project_namespace",
    catalog_collections.c.project_id,
    catalog_collections.c.namespace,
)

# Normalized labels for SavedDataset catalog assets (replaces tags["_labels"] JSON).
saved_dataset_labels = Table(
    "saved_dataset_labels",
    metadata,
    Column("project_id", String(255), primary_key=True),
    Column("saved_dataset_name", String(255), primary_key=True),
    Column("label", String(255), primary_key=True),
)

Index(
    "idx_saved_dataset_labels_project_label",
    saved_dataset_labels.c.project_id,
    saved_dataset_labels.c.label,
)

validation_references = Table(
    "validation_references",
    metadata,
    Column("validation_reference_name", String(255), primary_key=True),
    Column("project_id", String(255), primary_key=True),
    Column("last_updated_timestamp", BigInteger, nullable=False),
    Column("validation_reference_proto", ProtoBytes, nullable=False),
)
Index("idx_validation_references_project_id", validation_references.c.project_id)

managed_infra = Table(
    "managed_infra",
    metadata,
    Column("infra_name", String(255), primary_key=True),
    Column("project_id", String(255), primary_key=True),
    Column("last_updated_timestamp", BigInteger, nullable=False),
    Column("infra_proto", ProtoBytes, nullable=False),
)

Index("idx_managed_infra_project_id", managed_infra.c.project_id)

permissions = Table(
    "permissions",
    metadata,
    Column("permission_name", String(255), primary_key=True),
    Column("project_id", String(255), primary_key=True),
    Column("last_updated_timestamp", BigInteger, nullable=False),
    Column("permission_proto", ProtoBytes, nullable=False),
)

Index("idx_permissions_project_id", permissions.c.project_id)

feature_view_version_history = Table(
    "feature_view_version_history",
    metadata,
    Column("feature_view_name", String(255), primary_key=True),
    Column("project_id", String(255), primary_key=True),
    Column("version_number", Integer, primary_key=True),
    Column("feature_view_type", String(50), nullable=False),
    Column("feature_view_proto", ProtoBytes, nullable=False),
    Column("created_timestamp", BigInteger, nullable=False),
    Column("description", Text, nullable=True),
    Column("version_id", String(36), nullable=False),
)

Index(
    "idx_fv_version_history_project_id",
    feature_view_version_history.c.project_id,
)


class FeastMetadataKeys(Enum):
    LAST_UPDATED_TIMESTAMP = "last_updated_timestamp"
    PROJECT_UUID = "project_uuid"
    # Registry-wide marker: SavedDataset catalog SQL backfill completed once.
    SAVED_DATASET_CATALOG_BACKFILL = "sd_catalog_backfill_v1"


# Synthetic project_id for registry-wide feast_metadata keys (not a real project).
_FEAST_REGISTRY_META_PROJECT = "_feast_"


feast_metadata = Table(
    "feast_metadata",
    metadata,
    Column("project_id", String(255), primary_key=True),
    Column("metadata_key", String(50), primary_key=True),
    Column("metadata_value", Text, nullable=False),
    Column("last_updated_timestamp", BigInteger, nullable=False),
)

Index("idx_feast_metadata_project_id", feast_metadata.c.project_id)

logger = logging.getLogger(__name__)


class SqlRegistryConfig(RegistryConfig):
    registry_type: StrictStr = "sql"
    """ str: Provider name or a class name that implements Registry."""

    path: StrictStr = ""
    """ str: Path to metadata store.
    If registry_type is 'sql', then this is a database URL as expected by SQLAlchemy """

    read_path: Optional[StrictStr] = None
    """ str: Read Path to metadata store if different from path.
    If registry_type is 'sql', then this is a Read Endpoint for database URL. If not set, path will be used for read and write. """

    sqlalchemy_config_kwargs: Dict[str, Any] = {"echo": False}
    """ Dict[str, Any]: Extra arguments to pass to SQLAlchemy.create_engine. """

    thread_pool_executor_worker_count: StrictInt = 0
    """ int: Number of worker threads to use for asynchronous caching in SQL Registry. If set to 0, it doesn't use ThreadPoolExecutor. """

    schema_mode: Literal["auto", "verify", "skip"] = "auto"
    """ str: Controls schema creation on startup.
    'auto' (default) — creates tables if they don't exist (current behavior).
    'verify' — skips DDL; checks that all expected tables exist and raises an error if any are missing.
    'skip' — skips both creation and verification. """

    @field_validator("read_path")
    def validate_read_path(cls, read_path: Optional[str]) -> Optional[str]:
        # Mirror `RegistryConfig.validate_path`: a bare `postgresql://` read_path
        # must be rewritten to the psycopg3 driver too, otherwise it silently
        # falls back to psycopg2 while `path` uses psycopg3.
        if read_path is not None:
            return cls._normalize_postgres_scheme(read_path, "read_path")
        return read_path


class FeastRegistrySchemaError(Exception):
    def __init__(self, missing_tables: List[str]) -> None:
        tables = ", ".join(missing_tables)
        super().__init__(
            f"SQL registry schema is incomplete — missing tables: {tables}. "
            "Run 'feast registry create-schema' to create them, "
            "or set schema_mode='auto' to create tables on startup."
        )


class FeastRegistrySavedDatasetCatalogSchemaError(Exception):
    """Raised when saved_datasets lacks denormalized catalog columns or indexes."""

    def __init__(self, gaps: List[str], engine_role: str = "registry") -> None:
        super().__init__(
            f"SQL registry {engine_role} is missing saved_datasets catalog schema "
            f"({', '.join(gaps)}). Run 'feast registry create-schema' (adds columns "
            "on existing tables) or use schema_mode='auto', and ensure any read "
            "replica is migrated before startup."
        )


# Denormalized saved_datasets columns used for catalog-scale SQL filters.
_SAVED_DATASET_CATALOG_COLUMNS = (
    "namespace",
    "collection",
    "asset_type",
    "format",
    "metadata_location",
    "asset_uuid",
)
_SAVED_DATASET_CATALOG_INDEXES = (
    "idx_saved_datasets_project_namespace",
    "idx_saved_datasets_project_asset_type",
    "idx_saved_datasets_project_asset_uuid",
)


def _saved_datasets_select(has_catalog_columns: bool):
    """SELECT projection for saved_datasets that works on legacy schemas."""
    if has_catalog_columns:
        return select(saved_datasets)
    return select(
        saved_datasets.c.saved_dataset_name,
        saved_datasets.c.project_id,
        saved_datasets.c.last_updated_timestamp,
        saved_datasets.c.saved_dataset_proto,
    )


@dataclass
class CatalogCollection:
    """First-class catalog collection row (project + namespace + name)."""

    namespace: str
    name: str
    description: str = ""
    properties: Dict[str, str] = field(default_factory=dict)
    last_updated_timestamp: Optional[datetime] = None


class SqlRegistry(CachingRegistry):
    def __init__(
        self,
        registry_config,
        project: str,
        repo_path: Optional[Path],
    ):
        assert registry_config is not None and isinstance(
            registry_config, SqlRegistryConfig
        ), "SqlRegistry needs a valid registry_config"

        self.registry_config = registry_config

        self.write_engine: Engine = create_engine(
            registry_config.path, **registry_config.sqlalchemy_config_kwargs
        )
        if registry_config.read_path:
            self.read_engine: Engine = create_engine(
                registry_config.read_path,
                **registry_config.sqlalchemy_config_kwargs,
            )
        else:
            self.read_engine = self.write_engine
        if registry_config.schema_mode == "auto":
            with self._schema_creation_lock(self.write_engine):
                metadata.create_all(self.write_engine)
            # Additive migration for existing registries — write engine only.
            self._ensure_saved_dataset_catalog_columns(self.write_engine)
        elif registry_config.schema_mode == "verify":
            self._verify_schema(self.write_engine)
            self._require_saved_dataset_catalog_columns(
                self.write_engine, engine_role="write engine"
            )
            if self.read_engine is not self.write_engine:
                self._verify_schema(self.read_engine)
                self._require_saved_dataset_catalog_columns(
                    self.read_engine, engine_role="read engine"
                )
        # Catalog SQL columns: warn and fall back to proto-side filtering when
        # missing under auto/skip. verify already required them above.
        self._has_catalog_columns = self._resolve_saved_dataset_catalog_schema(
            self.write_engine, engine_role="write engine"
        )
        self._warn_if_narrow_blob_columns(self.write_engine)
        if self.read_engine is not self.write_engine:
            self._read_has_catalog_columns = self._resolve_saved_dataset_catalog_schema(
                self.read_engine, engine_role="read engine"
            )
            self._warn_if_narrow_blob_columns(self.read_engine)
        else:
            self._read_has_catalog_columns = self._has_catalog_columns
        self.thread_pool_executor_worker_count = (
            registry_config.thread_pool_executor_worker_count
        )
        self.purge_feast_metadata = registry_config.purge_feast_metadata
        self.enable_online_versioning = (
            registry_config.enable_online_feature_view_versioning
        )
        self.serve_features_while_materializing = (
            registry_config.serve_features_while_materializing
        )
        super().__init__(
            project=project,
            cache_ttl_seconds=registry_config.cache_ttl_seconds,
            cache_mode=registry_config.cache_mode,
        )
        self._sync_feast_metadata_to_projects_table()
        if not self.purge_feast_metadata:
            self._maybe_init_project_metadata(project)

    @staticmethod
    def _verify_schema(engine: Engine, registry_metadata: MetaData = metadata) -> None:
        """Verify that all expected registry tables exist in the database.

        Raises ``FeastRegistrySchemaError`` listing missing tables and
        suggesting ``feast registry create-schema``.
        """
        expected = set(registry_metadata.tables.keys())
        actual = set(
            sa_inspect(engine).get_table_names(schema=registry_metadata.schema)
        )
        missing = expected - actual
        if missing:
            raise FeastRegistrySchemaError(sorted(missing))

    @staticmethod
    def _saved_dataset_catalog_gaps(engine: Engine) -> List[str]:
        """Return missing catalog column/index names on ``saved_datasets``, if any."""
        inspector = sa_inspect(engine)
        if "saved_datasets" not in set(inspector.get_table_names()):
            return []

        gaps: List[str] = []
        existing_columns = {
            column["name"] for column in inspector.get_columns("saved_datasets")
        }
        for col in _SAVED_DATASET_CATALOG_COLUMNS:
            if col not in existing_columns:
                gaps.append(f"column:{col}")
        existing_indexes = {
            index["name"] for index in inspector.get_indexes("saved_datasets")
        }
        for index_name in _SAVED_DATASET_CATALOG_INDEXES:
            if index_name not in existing_indexes:
                gaps.append(f"index:{index_name}")
        return gaps

    @staticmethod
    def _require_saved_dataset_catalog_columns(
        engine: Engine, engine_role: str = "registry"
    ) -> None:
        gaps = SqlRegistry._saved_dataset_catalog_gaps(engine)
        if gaps:
            raise FeastRegistrySavedDatasetCatalogSchemaError(
                gaps, engine_role=engine_role
            )

    def _resolve_saved_dataset_catalog_schema(
        self, engine: Engine, engine_role: str = "registry"
    ) -> bool:
        """Return True when denormalized catalog SQL columns are usable."""
        gaps = SqlRegistry._saved_dataset_catalog_gaps(engine)
        if not gaps:
            return True
        if self.registry_config.schema_mode == "verify":
            raise FeastRegistrySavedDatasetCatalogSchemaError(
                gaps, engine_role=engine_role
            )
        logger.warning(
            "saved_datasets is missing catalog schema (%s); "
            "namespace/asset_type/format SQL filters unavailable until migrated "
            "(schema_mode='auto' or 'feast registry create-schema'). "
            "Falling back to proto-side filtering.",
            ", ".join(gaps),
        )
        return False

    @staticmethod
    def _catalog_backfill_marker_present(engine: Engine) -> bool:
        """Return True when registry-wide catalog backfill has completed."""
        inspector = sa_inspect(engine)
        if "feast_metadata" not in set(inspector.get_table_names()):
            return False
        with engine.begin() as conn:
            row = conn.execute(
                text(
                    "SELECT 1 FROM feast_metadata "
                    "WHERE project_id = :project AND metadata_key = :key"
                ),
                {
                    "project": _FEAST_REGISTRY_META_PROJECT,
                    "key": FeastMetadataKeys.SAVED_DATASET_CATALOG_BACKFILL.value,
                },
            ).first()
        return row is not None

    @staticmethod
    def _set_catalog_backfill_marker(engine: Engine) -> None:
        """Record that SavedDataset catalog SQL backfill finished once."""
        inspector = sa_inspect(engine)
        if "feast_metadata" not in set(inspector.get_table_names()):
            return
        update_time = int(_utc_now().timestamp())
        with engine.begin() as conn:
            existing = conn.execute(
                text(
                    "SELECT 1 FROM feast_metadata "
                    "WHERE project_id = :project AND metadata_key = :key"
                ),
                {
                    "project": _FEAST_REGISTRY_META_PROJECT,
                    "key": FeastMetadataKeys.SAVED_DATASET_CATALOG_BACKFILL.value,
                },
            ).first()
            if existing:
                return
            try:
                conn.execute(
                    text(
                        "INSERT INTO feast_metadata "
                        "(project_id, metadata_key, metadata_value, "
                        "last_updated_timestamp) "
                        "VALUES (:project, :key, :value, :ts)"
                    ),
                    {
                        "project": _FEAST_REGISTRY_META_PROJECT,
                        "key": FeastMetadataKeys.SAVED_DATASET_CATALOG_BACKFILL.value,
                        "value": "1",
                        "ts": update_time,
                    },
                )
            except IntegrityError:
                pass

    @staticmethod
    def _backfill_saved_dataset_catalog_columns(engine: Engine) -> int:
        """Copy catalog fields from proto into SQL when denorm columns differ.

        Returns the number of rows updated. Classic SavedDatasets with empty
        catalog fields already match their proto and are skipped — so reopening
        a migrated registry does not rewrite the table.
        """
        updated = 0
        with engine.begin() as conn:
            rows = conn.execute(
                text(
                    "SELECT saved_dataset_name, project_id, saved_dataset_proto, "
                    "namespace, collection, asset_type, format, "
                    "metadata_location, asset_uuid "
                    "FROM saved_datasets"
                )
            ).all()
            for row in rows:
                proto = SavedDatasetProto.FromString(row.saved_dataset_proto)
                tags = dict(proto.spec.tags.items())
                values = {
                    "namespace": proto.spec.namespace or "",
                    "collection": proto.spec.collection or "",
                    "asset_type": proto.spec.asset_type
                    or tags.get("asset_type", "")
                    or "",
                    "format": proto.spec.format or tags.get("format", "") or "",
                    "metadata_location": proto.spec.metadata_location or "",
                    "asset_uuid": proto.spec.uuid or tags.get("uuid", "") or "",
                }
                if (
                    (row.namespace or "") == values["namespace"]
                    and (row.collection or "") == values["collection"]
                    and (row.asset_type or "") == values["asset_type"]
                    and (row.format or "") == values["format"]
                    and (row.metadata_location or "") == values["metadata_location"]
                    and (row.asset_uuid or "") == values["asset_uuid"]
                ):
                    continue
                conn.execute(
                    text(
                        "UPDATE saved_datasets SET "
                        "namespace = :namespace, collection = :collection, "
                        "asset_type = :asset_type, format = :format, "
                        "metadata_location = :metadata_location, "
                        "asset_uuid = :asset_uuid "
                        "WHERE saved_dataset_name = :name AND project_id = :project"
                    ),
                    {
                        **values,
                        "name": row.saved_dataset_name,
                        "project": row.project_id,
                    },
                )
                updated += 1
        return updated

    @staticmethod
    @contextmanager
    def _schema_creation_lock(
        engine: Engine,
    ) -> Generator[None, None, None]:
        """Serialize ``metadata.create_all`` across processes sharing one DB."""
        if engine.dialect.name == "postgresql":
            with engine.connect() as lock_conn:
                lock_conn.execute(
                    text("SELECT pg_advisory_lock(hashtext('feast_schema_creation'))")
                )
                lock_conn.commit()
                try:
                    yield
                finally:
                    lock_conn.execute(
                        text(
                            "SELECT pg_advisory_unlock("
                            "hashtext('feast_schema_creation'))"
                        )
                    )
                    lock_conn.commit()
        elif engine.dialect.name in ("mysql", "mariadb"):
            with engine.connect() as lock_conn:
                got = lock_conn.execute(
                    text("SELECT GET_LOCK('feast_schema_creation', 60)")
                ).scalar()
                lock_conn.commit()
                if not got:
                    raise RuntimeError(
                        "Could not acquire MySQL GET_LOCK for schema creation "
                        "within 60s"
                    )
                try:
                    yield
                finally:
                    lock_conn.execute(
                        text("SELECT RELEASE_LOCK('feast_schema_creation')")
                    )
                    lock_conn.commit()
        else:
            yield

    @staticmethod
    @contextmanager
    def _catalog_migration_lock(
        engine: Engine,
    ) -> Generator[None, None, None]:
        """Serialize catalog DDL across processes sharing one registry DB."""
        if engine.dialect.name == "postgresql":
            with engine.connect() as lock_conn:
                lock_conn.execute(
                    text(
                        "SELECT pg_advisory_lock("
                        "hashtext('feast_saved_datasets_catalog'))"
                    )
                )
                lock_conn.commit()
                try:
                    yield
                finally:
                    lock_conn.execute(
                        text(
                            "SELECT pg_advisory_unlock("
                            "hashtext('feast_saved_datasets_catalog'))"
                        )
                    )
                    lock_conn.commit()
        elif engine.dialect.name in ("mysql", "mariadb"):
            with engine.connect() as lock_conn:
                got = lock_conn.execute(
                    text("SELECT GET_LOCK('feast_saved_datasets_catalog', 60)")
                ).scalar()
                lock_conn.commit()
                if not got:
                    raise RuntimeError(
                        "Could not acquire MySQL GET_LOCK for saved_datasets "
                        "catalog migration within 60s"
                    )
                try:
                    yield
                finally:
                    lock_conn.execute(
                        text("SELECT RELEASE_LOCK('feast_saved_datasets_catalog')")
                    )
                    lock_conn.commit()
        else:
            yield

    @staticmethod
    def _ensure_saved_dataset_catalog_columns(engine: Engine) -> None:
        """Add denormalized catalog columns + indexes on existing saved_datasets.

        ``metadata.create_all`` does not alter existing tables. Safe/no-op when
        columns already exist. Used by ``schema_mode=auto`` and
        ``feast registry create-schema``.

        Proto→SQL backfill runs at most once per registry (marker in
        ``feast_metadata``) and only updates rows whose denorm columns differ
        from the proto — so classic empty catalog fields are not rewritten on
        every startup.
        """
        with SqlRegistry._catalog_migration_lock(engine):
            inspector = sa_inspect(engine)
            if "saved_datasets" not in set(inspector.get_table_names()):
                return

            gaps = SqlRegistry._saved_dataset_catalog_gaps(engine)
            if gaps:
                string_255 = str(String(255).compile(dialect=engine.dialect))
                string_64 = str(String(64).compile(dialect=engine.dialect))
                string_2048 = str(String(2048).compile(dialect=engine.dialect))
                string_36 = str(String(36).compile(dialect=engine.dialect))
                col_types = {
                    "namespace": string_255,
                    "collection": string_255,
                    "asset_type": string_64,
                    "format": string_64,
                    "metadata_location": string_2048,
                    "asset_uuid": string_36,
                }

                with engine.begin() as conn:
                    for col in _SAVED_DATASET_CATALOG_COLUMNS:
                        if f"column:{col}" not in gaps:
                            continue
                        type_sql = col_types[col]
                        if engine.dialect.name == "postgresql":
                            conn.execute(
                                text(
                                    f"ALTER TABLE saved_datasets ADD COLUMN IF NOT EXISTS "
                                    f"{col} {type_sql} DEFAULT ''"
                                )
                            )
                        else:
                            conn.execute(
                                text(
                                    f"ALTER TABLE saved_datasets ADD COLUMN "
                                    f"{col} {type_sql} DEFAULT ''"
                                )
                            )
                    index_ddl = {
                        "idx_saved_datasets_project_namespace": (
                            "CREATE INDEX {if_not_exists} "
                            "idx_saved_datasets_project_namespace "
                            "ON saved_datasets (project_id, namespace)"
                        ),
                        "idx_saved_datasets_project_asset_type": (
                            "CREATE INDEX {if_not_exists} "
                            "idx_saved_datasets_project_asset_type "
                            "ON saved_datasets (project_id, asset_type)"
                        ),
                        "idx_saved_datasets_project_asset_uuid": (
                            "CREATE INDEX {if_not_exists} "
                            "idx_saved_datasets_project_asset_uuid "
                            "ON saved_datasets (project_id, asset_uuid)"
                        ),
                    }
                    for index_name, ddl_template in index_ddl.items():
                        if f"index:{index_name}" not in gaps:
                            continue
                        if engine.dialect.name in ("mysql", "mariadb"):
                            conn.execute(text(ddl_template.format(if_not_exists="")))
                        else:
                            conn.execute(
                                text(ddl_template.format(if_not_exists="IF NOT EXISTS"))
                            )

            if not SqlRegistry._catalog_backfill_marker_present(engine):
                SqlRegistry._backfill_saved_dataset_catalog_columns(engine)
                SqlRegistry._set_catalog_backfill_marker(engine)

    @staticmethod
    def _warn_if_narrow_blob_columns(
        engine: Engine, registry_metadata: MetaData = metadata
    ) -> None:
        """Log an error when a MySQL/MariaDB registry still has narrow BLOB columns.

        ``metadata.create_all`` only creates missing tables; it never widens
        columns on tables that already exist. A registry created before the
        LONGBLOB fix keeps its 64 KB ``BLOB`` proto columns, which silently
        truncate large protos and later fail to deserialize. There is no
        automatic migration, so surface the stale schema and point operators at
        the documented ``ALTER TABLE`` migration. Logged at ERROR (not WARNING)
        so monitoring pipelines that filter below ERROR still catch it.

        This only *reports* the problem; it deliberately does not refuse to
        start, since a registry whose protos all fit in 64 KB is unaffected and
        an upgrade should not break it. Operators run the documented migration.

        ``registry_metadata`` defaults to this module's ``metadata`` (the source
        of truth for registry tables) and is a parameter only to keep the
        dependency explicit and unit-testable.

        Runs once per ``SqlRegistry`` construction on MySQL/MariaDB only, via a
        single ``information_schema`` query scoped to the registry's own
        serialized-proto (``ProtoBytes``) columns.
        It is a no-op when the engine URL specifies no default database
        (``DATABASE()`` returns NULL, so the scoped query matches nothing).
        Best-effort: any failure here must never block registry startup.
        """
        if engine.dialect.name not in ("mysql", "mariadb"):
            return
        try:
            registry_tables = {
                table.name for table in registry_metadata.tables.values()
            }
            # Only serialized-proto columns (those typed ProtoBytes) are at risk.
            # Scope the query to exactly those table+column names so an unrelated
            # BLOB column in a shared schema — or a future non-proto BLOB column
            # on a registry table — can't trigger a false-positive warning.
            # Identity check works because every proto column reuses the single
            # shared ProtoBytes instance (SQLAlchemy stores the type as-is). A
            # column typed as plain LargeBinary would not match here; the
            # name-suffix vs ProtoBytes drift check in test_sql_registry.py
            # guards against that regression.
            proto_columns = {
                column.name
                for table in registry_metadata.tables.values()
                for column in table.columns
                if column.type is ProtoBytes
            }
            if not proto_columns:
                return
            query = text(
                "SELECT TABLE_NAME, COLUMN_NAME "
                "FROM information_schema.COLUMNS "
                "WHERE TABLE_SCHEMA = DATABASE() AND DATA_TYPE = 'blob' "
                "AND TABLE_NAME IN :table_names "
                "AND COLUMN_NAME IN :column_names"
            ).bindparams(
                bindparam("table_names", expanding=True),
                bindparam("column_names", expanding=True),
            )
            with engine.connect() as conn:
                rows = conn.execute(
                    query,
                    {
                        "table_names": list(registry_tables),
                        "column_names": list(proto_columns),
                    },
                ).fetchall()
            stale = [f"{table_name}.{column_name}" for table_name, column_name in rows]
            if stale:
                # NOTE: keep this doc path in sync with the actual file location.
                logger.error(
                    "SQL registry has %d column(s) still typed BLOB (64 KB cap) "
                    "on this %s database: %s. Large protos (e.g. a FeatureView) "
                    "will be silently truncated and fail to deserialize. "
                    "create_all() does not migrate existing columns; run the "
                    "ALTER TABLE ... MODIFY ... LONGBLOB migration documented at "
                    "docs/reference/registries/sql.md to fix this.",
                    len(stale),
                    engine.dialect.name,
                    ", ".join(sorted(stale)),
                )
        except Exception as e:
            # Diagnostics must never break registry startup.
            logger.debug("Could not check registry BLOB column widths: %s", e)

    def _sync_feast_metadata_to_projects_table(self):
        feast_metadata_projects: dict = {}
        projects_set: set = []
        with self.read_engine.begin() as conn:
            stmt = select(feast_metadata).where(
                feast_metadata.c.metadata_key == FeastMetadataKeys.PROJECT_UUID.value
            )
            rows = conn.execute(stmt).all()
            for row in rows:
                feast_metadata_projects[row._mapping["project_id"]] = int(
                    row._mapping["last_updated_timestamp"]
                )

        if len(feast_metadata_projects) > 0:
            with self.read_engine.begin() as conn:
                stmt = select(projects)
                rows = conn.execute(stmt).all()
                for row in rows:
                    projects_set.append(row._mapping["project_id"])

            # Find object in feast_metadata_projects but not in projects
            projects_to_sync = set(feast_metadata_projects.keys()) - set(projects_set)
            for project_name in projects_to_sync:
                try:
                    self.apply_project(
                        Project(
                            name=project_name,
                            created_timestamp=datetime.fromtimestamp(
                                feast_metadata_projects[project_name], tz=timezone.utc
                            ),
                        ),
                        commit=True,
                    )
                except IntegrityError:
                    logger.info(
                        "Project %s already created in projects table by another process.",
                        project_name,
                    )

            if self.purge_feast_metadata:
                with self.write_engine.begin() as conn:
                    for project_name in feast_metadata_projects:
                        stmt = delete(feast_metadata).where(
                            feast_metadata.c.project_id == project_name
                        )
                        conn.execute(stmt)

    def teardown(self):
        existing = set(sa_inspect(self.write_engine).get_table_names())
        for t in {
            entities,
            data_sources,
            feature_views,
            stream_feature_views,
            feature_services,
            on_demand_feature_views,
            saved_datasets,
            catalog_collections,
            saved_dataset_labels,
            validation_references,
            permissions,
            feature_view_version_history,
            label_views,
        }:
            if t.name not in existing:
                continue
            with self.write_engine.begin() as conn:
                stmt = delete(t)
                conn.execute(stmt)

    def _get_stream_feature_view(self, name: str, project: str):
        return self._get_object(
            table=stream_feature_views,
            name=name,
            project=project,
            proto_class=StreamFeatureViewProto,
            python_class=StreamFeatureView,
            id_field_name="feature_view_name",
            proto_field_name="feature_view_proto",
            not_found_exception=FeatureViewNotFoundException,
        )

    def _list_stream_feature_views(
        self, project: str, tags: Optional[dict[str, str]], **kwargs
    ) -> List[StreamFeatureView]:
        return self._list_objects(
            stream_feature_views,
            project,
            StreamFeatureViewProto,
            StreamFeatureView,
            "feature_view_proto",
            tags=tags,
            **kwargs,
        )

    def apply_entity(self, entity: Entity, project: str, commit: bool = True):
        return self._apply_object(
            table=entities,
            project=project,
            id_field_name="entity_name",
            obj=entity,
            proto_field_name="entity_proto",
        )

    def _get_entity(self, name: str, project: str) -> Entity:
        return self._get_object(
            table=entities,
            name=name,
            project=project,
            proto_class=EntityProto,
            python_class=Entity,
            id_field_name="entity_name",
            proto_field_name="entity_proto",
            not_found_exception=EntityNotFoundException,
        )

    def _get_any_feature_view(self, name: str, project: str) -> BaseFeatureView:
        fv = self._get_object(
            table=feature_views,
            name=name,
            project=project,
            proto_class=FeatureViewProto,
            python_class=FeatureView,
            id_field_name="feature_view_name",
            proto_field_name="feature_view_proto",
            not_found_exception=None,
        )

        if not fv:
            fv = self._get_object(
                table=on_demand_feature_views,
                name=name,
                project=project,
                proto_class=OnDemandFeatureViewProto,
                python_class=OnDemandFeatureView,
                id_field_name="feature_view_name",
                proto_field_name="feature_view_proto",
                not_found_exception=None,
            )

        if not fv:
            fv = self._get_object(
                table=stream_feature_views,
                name=name,
                project=project,
                proto_class=StreamFeatureViewProto,
                python_class=StreamFeatureView,
                id_field_name="feature_view_name",
                proto_field_name="feature_view_proto",
                not_found_exception=None,
            )

        if not fv:
            fv = self._get_object(
                table=label_views,
                name=name,
                project=project,
                proto_class=LabelViewProto,
                python_class=LabelView,
                id_field_name="feature_view_name",
                proto_field_name="feature_view_proto",
                not_found_exception=FeatureViewNotFoundException,
            )
        return fv

    def _list_all_feature_views(
        self,
        project: str,
        tags: Optional[dict[str, str]],
        updated_since: Optional[datetime] = None,
        **kwargs,
    ) -> List[BaseFeatureView]:
        return (
            cast(
                list[BaseFeatureView],
                self._list_feature_views(
                    project=project, tags=tags, updated_since=updated_since, **kwargs
                ),
            )
            + cast(
                list[BaseFeatureView],
                self._list_stream_feature_views(
                    project=project, tags=tags, updated_since=updated_since, **kwargs
                ),
            )
            + cast(
                list[BaseFeatureView],
                self._list_on_demand_feature_views(
                    project=project, tags=tags, updated_since=updated_since, **kwargs
                ),
            )
            + cast(
                list[BaseFeatureView],
                self._list_label_views(
                    project=project, tags=tags, updated_since=updated_since, **kwargs
                ),
            )
        )

    def _get_feature_view(self, name: str, project: str) -> FeatureView:
        return self._get_object(
            table=feature_views,
            name=name,
            project=project,
            proto_class=FeatureViewProto,
            python_class=FeatureView,
            id_field_name="feature_view_name",
            proto_field_name="feature_view_proto",
            not_found_exception=FeatureViewNotFoundException,
        )

    def _get_on_demand_feature_view(
        self, name: str, project: str
    ) -> OnDemandFeatureView:
        return self._get_object(
            table=on_demand_feature_views,
            name=name,
            project=project,
            proto_class=OnDemandFeatureViewProto,
            python_class=OnDemandFeatureView,
            id_field_name="feature_view_name",
            proto_field_name="feature_view_proto",
            not_found_exception=FeatureViewNotFoundException,
        )

    def _get_feature_service(self, name: str, project: str) -> FeatureService:
        return self._get_object(
            table=feature_services,
            name=name,
            project=project,
            proto_class=FeatureServiceProto,
            python_class=FeatureService,
            id_field_name="feature_service_name",
            proto_field_name="feature_service_proto",
            not_found_exception=FeatureServiceNotFoundException,
        )

    def _get_saved_dataset(self, name: str, project: str) -> SavedDataset:
        # Use a legacy projection when catalog columns are absent so
        # schema_mode=skip / unmigrated replicas do not SELECT missing cols.
        use_catalog_sql = getattr(self, "_read_has_catalog_columns", True)
        with self.read_engine.begin() as conn:
            stmt = _saved_datasets_select(use_catalog_sql).where(
                saved_datasets.c.saved_dataset_name == name,
                saved_datasets.c.project_id == project,
            )
            row = conn.execute(stmt).first()
            if row:
                return SavedDataset.from_proto(
                    SavedDatasetProto.FromString(row._mapping["saved_dataset_proto"])
                )
        raise SavedDatasetNotFound(name, project)

    def _get_validation_reference(self, name: str, project: str) -> ValidationReference:
        return self._get_object(
            table=validation_references,
            name=name,
            project=project,
            proto_class=ValidationReferenceProto,
            python_class=ValidationReference,
            id_field_name="validation_reference_name",
            proto_field_name="validation_reference_proto",
            not_found_exception=ValidationReferenceNotFound,
        )

    def _list_validation_references(
        self, project: str, tags: Optional[dict[str, str]] = None, **kwargs
    ) -> List[ValidationReference]:
        return self._list_objects(
            table=validation_references,
            project=project,
            proto_class=ValidationReferenceProto,
            python_class=ValidationReference,
            proto_field_name="validation_reference_proto",
            tags=tags,
            **kwargs,
        )

    def _list_entities(
        self, project: str, tags: Optional[dict[str, str]], **kwargs
    ) -> List[Entity]:
        return self._list_objects(
            entities,
            project,
            EntityProto,
            Entity,
            "entity_proto",
            tags=tags,
            **kwargs,
        )

    def delete_entity(self, name: str, project: str, commit: bool = True):
        return self._delete_object(
            entities, name, project, "entity_name", EntityNotFoundException
        )

    def delete_feature_view(self, name: str, project: str, commit: bool = True):
        with self.write_engine.begin() as conn:
            deleted_count = 0
            for table in {
                feature_views,
                on_demand_feature_views,
                stream_feature_views,
                label_views,
            }:
                stmt = delete(table).where(
                    table.c.feature_view_name == name,
                    table.c.project_id == project,
                )
                rows = conn.execute(stmt)
                deleted_count += rows.rowcount
            if deleted_count == 0:
                raise FeatureViewNotFoundException(name, project)
            # Clean up version history in the same transaction
            stmt = delete(feature_view_version_history).where(
                feature_view_version_history.c.feature_view_name == name,
                feature_view_version_history.c.project_id == project,
            )
            conn.execute(stmt)

        self.apply_project(
            self.get_project(name=project, allow_cache=False), commit=True
        )
        if not self.purge_feast_metadata:
            with self.write_engine.begin() as conn:
                self._set_last_updated_metadata(_utc_now(), project, conn)
        if self.cache_mode == "sync":
            self.refresh()

    def delete_feature_service(self, name: str, project: str, commit: bool = True):
        return self._delete_object(
            feature_services,
            name,
            project,
            "feature_service_name",
            FeatureServiceNotFoundException,
        )

    def _get_data_source(self, name: str, project: str) -> DataSource:
        return self._get_object(
            table=data_sources,
            name=name,
            project=project,
            proto_class=DataSourceProto,
            python_class=DataSource,
            id_field_name="data_source_name",
            proto_field_name="data_source_proto",
            not_found_exception=DataSourceObjectNotFoundException,
        )

    def _list_data_sources(
        self, project: str, tags: Optional[dict[str, str]], **kwargs
    ) -> List[DataSource]:
        return self._list_objects(
            data_sources,
            project,
            DataSourceProto,
            DataSource,
            "data_source_proto",
            tags=tags,
            **kwargs,
        )

    def apply_data_source(
        self, data_source: DataSource, project: str, commit: bool = True
    ):
        return self._apply_object(
            data_sources, project, "data_source_name", data_source, "data_source_proto"
        )

    def apply_feature_view(
        self,
        feature_view: BaseFeatureView,
        project: str,
        commit: bool = True,
        no_promote: bool = False,
    ):
        feature_view.ensure_valid()
        self._ensure_feature_view_name_is_unique(feature_view, project)
        fv_table = self._infer_fv_table(feature_view)
        fv_type_str = self._infer_fv_type_string(feature_view)

        is_latest, pin_version = parse_version(feature_view.version)

        if not is_latest:
            # Explicit version: check if it exists (pin/revert) or not (forward declaration)
            snapshot = self._get_version_snapshot(
                feature_view.name, project, pin_version
            )

            if snapshot is not None:
                # Version exists → pin/revert to that snapshot
                # Check that the user hasn't also modified the definition.
                # Compare user's FV (with version="latest") against active FV.
                try:
                    active_fv = self._get_any_feature_view(feature_view.name, project)
                    user_fv_copy = feature_view.__copy__()
                    user_fv_copy.version = "latest"
                    active_fv.version = "latest"
                    # Clear metadata that differs due to registry state
                    user_fv_copy.created_timestamp = active_fv.created_timestamp
                    user_fv_copy.last_updated_timestamp = (
                        active_fv.last_updated_timestamp
                    )
                    user_fv_copy.current_version_number = (
                        active_fv.current_version_number
                    )
                    if hasattr(active_fv, "materialization_intervals"):
                        user_fv_copy.materialization_intervals = (
                            active_fv.materialization_intervals
                        )
                    if user_fv_copy != active_fv:
                        raise FeatureViewPinConflict(
                            feature_view.name, version_tag(pin_version)
                        )
                except FeatureViewNotFoundException:
                    pass

                snap_type, snap_proto_bytes = snapshot
                proto_class, python_class = self._proto_class_for_type(snap_type)
                snap_proto = proto_class.FromString(snap_proto_bytes)
                restored_fv = python_class.from_proto(snap_proto)
                restored_fv.version = feature_view.version
                restored_fv.current_version_number = pin_version
                return self._apply_object(
                    fv_table,
                    project,
                    "feature_view_name",
                    restored_fv,
                    "feature_view_proto",
                )
            else:
                # Version doesn't exist → forward declaration: create it
                feature_view.current_version_number = pin_version
                snapshot_proto = feature_view.to_proto()
                snapshot_proto.spec.project = project
                snapshot_proto_bytes = snapshot_proto.SerializeToString()
                try:
                    self._save_version_snapshot(
                        feature_view.name,
                        project,
                        pin_version,
                        fv_type_str,
                        snapshot_proto_bytes,
                    )
                except IntegrityError:
                    raise ConcurrentVersionConflict(
                        f"Version v{pin_version} of '{feature_view.name}' was just created by "
                        f"another concurrent apply. Pull latest and retry."
                    )
                # Apply the FV as active
                return self._apply_object(
                    fv_table,
                    project,
                    "feature_view_name",
                    feature_view,
                    "feature_view_proto",
                )

        # Normal (latest) apply: snapshot old version if changed, then save new
        # First check if the FV already exists so we can snapshot the old one.
        # Use write_engine for both reads to avoid read replica lag issues.
        old_proto_bytes = None
        with self.write_engine.begin() as conn:
            stmt = select(fv_table).where(
                fv_table.c.feature_view_name == feature_view.name,
                fv_table.c.project_id == project,
            )
            row = conn.execute(stmt).first()
            if row:
                old_proto_bytes = row._mapping["feature_view_proto"]

        # Apply the object (handles idempotency check internally)
        # We need to detect if _apply_object actually made a change
        # by checking before/after
        self._apply_object(
            fv_table, project, "feature_view_name", feature_view, "feature_view_proto"
        )

        # After apply, read the current proto to see if it changed
        with self.write_engine.begin() as conn:
            stmt = select(fv_table).where(
                fv_table.c.feature_view_name == feature_view.name,
                fv_table.c.project_id == project,
            )
            row = conn.execute(stmt).first()
            if row:
                new_proto_bytes = row._mapping["feature_view_proto"]
            else:
                return  # shouldn't happen

        if old_proto_bytes is not None:
            # Deserialize both versions to compare schema/UDF changes
            proto_class, fv_class = self._proto_class_for_type(fv_type_str)
            old_proto = proto_class.FromString(old_proto_bytes)
            new_proto = proto_class.FromString(new_proto_bytes)

            old_fv = fv_class.from_proto(old_proto)
            new_fv = fv_class.from_proto(new_proto)

            if not new_fv._schema_or_udf_changed(old_fv):
                # No version-significant change, skip version creation
                return

        # Something changed (or new FV). Save version snapshot(s).
        if old_proto_bytes is not None:
            # Snapshot the old version first (if not already in history)
            next_ver = self._get_next_version_number(feature_view.name, project)
            if next_ver == 0:
                # First time versioning: save old as v0
                self._save_version_snapshot(
                    feature_view.name,
                    project,
                    0,
                    fv_type_str,
                    old_proto_bytes,
                )
                next_ver = 1

            # Retry loop: if a concurrent apply claimed the same version number,
            # re-read MAX+1 and try again. The client said "latest" so the
            # exact number doesn't matter.
            max_retries = 3
            for attempt in range(max_retries):
                # Update current_version_number before saving snapshot
                feature_view.current_version_number = next_ver
                snapshot_proto = feature_view.to_proto()
                snapshot_proto.spec.project = project
                snapshot_proto_bytes = snapshot_proto.SerializeToString()

                try:
                    # Save new as next version (with correct current_version_number)
                    self._save_version_snapshot(
                        feature_view.name,
                        project,
                        next_ver,
                        fv_type_str,
                        snapshot_proto_bytes,
                    )
                    break
                except IntegrityError:
                    if attempt == max_retries - 1:
                        raise ConcurrentVersionConflict(
                            f"Failed to assign version for '{feature_view.name}' after "
                            f"{max_retries} attempts due to concurrent applies. "
                            f"Please retry."
                        )
                    # Re-read the next available version number
                    next_ver = self._get_next_version_number(feature_view.name, project)

            if no_promote:
                # Save version snapshot but skip updating the active row.
                # The new version is accessible only via explicit @v<N> reads.
                return

            # Re-serialize with updated version number
            with self.write_engine.begin() as conn:
                update_stmt = (
                    update(fv_table)
                    .where(
                        fv_table.c.feature_view_name == feature_view.name,
                        fv_table.c.project_id == project,
                    )
                    .values(
                        feature_view_proto=snapshot_proto_bytes,
                    )
                )
                conn.execute(update_stmt)
        else:
            # New FV: save as v0
            feature_view.current_version_number = 0
            snapshot_proto = feature_view.to_proto()
            snapshot_proto.spec.project = project
            snapshot_proto_bytes = snapshot_proto.SerializeToString()
            self._save_version_snapshot(
                feature_view.name,
                project,
                0,
                fv_type_str,
                snapshot_proto_bytes,
            )
            with self.write_engine.begin() as conn:
                update_stmt = (
                    update(fv_table)
                    .where(
                        fv_table.c.feature_view_name == feature_view.name,
                        fv_table.c.project_id == project,
                    )
                    .values(
                        feature_view_proto=snapshot_proto_bytes,
                    )
                )
                conn.execute(update_stmt)

    def apply_feature_service(
        self, feature_service: FeatureService, project: str, commit: bool = True
    ):
        feature_service.prepare_for_apply(self, project, allow_cache=True)
        return self._apply_object(
            feature_services,
            project,
            "feature_service_name",
            feature_service,
            "feature_service_proto",
        )

    def delete_data_source(self, name: str, project: str, commit: bool = True):
        return self._delete_object(
            data_sources,
            name,
            project,
            "data_source_name",
            DataSourceObjectNotFoundException,
        )

    def _list_feature_services(
        self, project: str, tags: Optional[dict[str, str]], **kwargs
    ) -> List[FeatureService]:
        return self._list_objects(
            feature_services,
            project,
            FeatureServiceProto,
            FeatureService,
            "feature_service_proto",
            tags=tags,
            **kwargs,
        )

    def _list_feature_views(
        self, project: str, tags: Optional[dict[str, str]], **kwargs
    ) -> List[FeatureView]:
        return self._list_objects(
            feature_views,
            project,
            FeatureViewProto,
            FeatureView,
            "feature_view_proto",
            tags=tags,
            **kwargs,
        )

    def _list_saved_datasets(
        self,
        project: str,
        tags: Optional[dict[str, str]] = None,
        namespace: Optional[str] = None,
        collection: Optional[str] = None,
        asset_type: Optional[str] = None,
        format: Optional[str] = None,
        **kwargs,
    ) -> List[SavedDataset]:
        proto_only = kwargs.get("proto_only", False)
        updated_since = kwargs.get("updated_since")
        use_catalog_sql = getattr(self, "_read_has_catalog_columns", True)

        with self.read_engine.begin() as conn:
            stmt = _saved_datasets_select(use_catalog_sql).where(
                saved_datasets.c.project_id == project
            )
            if use_catalog_sql:
                if namespace is not None:
                    stmt = stmt.where(saved_datasets.c.namespace == namespace)
                if collection is not None:
                    stmt = stmt.where(saved_datasets.c.collection == collection)
                if asset_type is not None:
                    stmt = stmt.where(saved_datasets.c.asset_type == asset_type)
                if format is not None:
                    stmt = stmt.where(saved_datasets.c.format == format)
            if updated_since is not None:
                if updated_since.tzinfo is None:
                    updated_since_utc = updated_since.replace(tzinfo=timezone.utc)
                else:
                    updated_since_utc = updated_since.astimezone(timezone.utc)
                stmt = stmt.where(
                    saved_datasets.c.last_updated_timestamp
                    >= int(updated_since_utc.timestamp())
                )
            rows = conn.execute(stmt).all()

        if not rows:
            return []

        results: List[Any] = []
        for row in rows:
            proto = SavedDatasetProto.FromString(row._mapping["saved_dataset_proto"])
            if proto_only:
                if not use_catalog_sql:
                    dataset = SavedDataset.from_proto(proto)
                    if namespace is not None and dataset.namespace != namespace:
                        continue
                    if collection is not None and dataset.collection != collection:
                        continue
                    if asset_type is not None and dataset.asset_type != asset_type:
                        continue
                    if format is not None and dataset.format != format:
                        continue
                results.append(proto)
                continue
            dataset = SavedDataset.from_proto(proto)
            if not utils.has_all_tags(dataset.tags, tags):
                continue
            if not use_catalog_sql:
                if namespace is not None and dataset.namespace != namespace:
                    continue
                if collection is not None and dataset.collection != collection:
                    continue
                if asset_type is not None and dataset.asset_type != asset_type:
                    continue
                if format is not None and dataset.format != format:
                    continue
            results.append(dataset)
        return results

    def _list_on_demand_feature_views(
        self, project: str, tags: Optional[dict[str, str]], **kwargs
    ) -> List[OnDemandFeatureView]:
        return self._list_objects(
            on_demand_feature_views,
            project,
            OnDemandFeatureViewProto,
            OnDemandFeatureView,
            "feature_view_proto",
            tags=tags,
            **kwargs,
        )

    def _get_label_view(self, name: str, project: str) -> LabelView:
        return self._get_object(
            table=label_views,
            name=name,
            project=project,
            proto_class=LabelViewProto,
            python_class=LabelView,
            id_field_name="feature_view_name",
            proto_field_name="feature_view_proto",
            not_found_exception=FeatureViewNotFoundException,
        )

    def _list_label_views(
        self, project: str, tags: Optional[dict[str, str]], **kwargs
    ) -> List[LabelView]:
        return self._list_objects(
            label_views,
            project,
            LabelViewProto,
            LabelView,
            "feature_view_proto",
            tags=tags,
            **kwargs,
        )

    def delete_label_view(self, name: str, project: str, commit: bool = True):
        self._delete_object(
            label_views,
            name,
            project,
            "feature_view_name",
            FeatureViewNotFoundException,
        )

    def _list_project_metadata(self, project: str) -> List[ProjectMetadata]:
        with self.read_engine.begin() as conn:
            stmt = select(feast_metadata).where(
                feast_metadata.c.project_id == project,
            )
            rows = conn.execute(stmt).all()
            if rows:
                project_metadata = ProjectMetadata(project_name=project)
                for row in rows:
                    if (
                        row._mapping["metadata_key"]
                        == FeastMetadataKeys.PROJECT_UUID.value
                    ):
                        project_metadata.project_uuid = row._mapping["metadata_value"]
                        break
                    # TODO(adchia): Add other project metadata in a structured way
                return [project_metadata]
        return []

    def apply_saved_dataset(
        self,
        saved_dataset: SavedDataset,
        project: str,
        commit: bool = True,
    ):
        # Stable uuid: generate on first create; preserve on update when omitted.
        if not saved_dataset.uuid:
            try:
                existing = self._get_saved_dataset(saved_dataset.name, project)
                saved_dataset.uuid = existing.uuid or str(uuid.uuid4())
            except SavedDatasetNotFound:
                saved_dataset.uuid = str(uuid.uuid4())
        # Prefer display_name for UI when callers still use a scoped registry key.
        if not saved_dataset.display_name and "/" in saved_dataset.name:
            saved_dataset.display_name = saved_dataset.name.rsplit("/", 1)[-1]
        extra_values: Dict[str, Any] = {}
        if getattr(self, "_has_catalog_columns", False):
            extra_values = {
                "namespace": saved_dataset.namespace or "",
                "collection": saved_dataset.collection or "",
                "asset_type": saved_dataset.asset_type or "",
                "format": saved_dataset.format or "",
                "metadata_location": saved_dataset.metadata_location or "",
                "asset_uuid": saved_dataset.uuid or "",
            }
        result = self._apply_object(
            saved_datasets,
            project,
            "saved_dataset_name",
            saved_dataset,
            "saved_dataset_proto",
            extra_values=extra_values or None,
        )
        # Best-effort catalog side tables (created by metadata.create_all).
        # Implicit collection ensure is insert-only so re-applying a dataset
        # never wipes an existing collection description / properties.
        if self._catalog_side_tables_ready():
            if saved_dataset.namespace and saved_dataset.collection:
                self.apply_catalog_collection(
                    CatalogCollection(
                        namespace=saved_dataset.namespace,
                        name=saved_dataset.collection,
                    ),
                    project=project,
                    update_existing=False,
                )
            self._sync_saved_dataset_labels(saved_dataset, project)
        return result

    def delete_saved_dataset(self, name: str, project: str, commit: bool = True):
        if self._catalog_side_tables_ready():
            self._delete_saved_dataset_labels(name, project)
        return self._delete_object(
            saved_datasets,
            name,
            project,
            "saved_dataset_name",
            SavedDatasetNotFound,
        )

    def _catalog_side_tables_ready(self) -> bool:
        tables = set(sa_inspect(self.write_engine).get_table_names())
        return "catalog_collections" in tables and "saved_dataset_labels" in tables

    def apply_catalog_collection(
        self,
        collection: CatalogCollection,
        project: str,
        *,
        update_existing: bool = True,
    ) -> None:
        """Create or update a catalog collection row.

        Args:
            collection: Collection metadata to persist.
            project: Feast project id.
            update_existing: When True (default), overwrite description and
                properties on an existing row. When False, only insert if the
                collection is missing — used for implicit ensure-on-dataset-apply
                so empty CatalogCollection stubs do not erase owner metadata.
        """
        if not collection.namespace or not collection.name:
            raise ValueError("CatalogCollection requires non-empty namespace and name")
        update_datetime = _utc_now()
        update_time = int(update_datetime.timestamp())
        values = {
            "project_id": project,
            "namespace": collection.namespace,
            "collection_name": collection.name,
            "description": collection.description or "",
            "properties_json": json.dumps(collection.properties or {}),
            "last_updated_timestamp": update_time,
        }
        with self.write_engine.begin() as conn:
            stmt = select(catalog_collections).where(
                catalog_collections.c.project_id == project,
                catalog_collections.c.namespace == collection.namespace,
                catalog_collections.c.collection_name == collection.name,
            )
            row = conn.execute(stmt).first()
            if row:
                if not update_existing:
                    return
                conn.execute(
                    update(catalog_collections)
                    .where(
                        catalog_collections.c.project_id == project,
                        catalog_collections.c.namespace == collection.namespace,
                        catalog_collections.c.collection_name == collection.name,
                    )
                    .values(
                        description=values["description"],
                        properties_json=values["properties_json"],
                        last_updated_timestamp=update_time,
                    )
                )
            else:
                try:
                    with conn.begin_nested():
                        conn.execute(insert(catalog_collections).values(values))
                except IntegrityError:
                    logger.info(
                        "Catalog collection %s/%s in project %s already created.",
                        collection.namespace,
                        collection.name,
                        project,
                    )

    def list_catalog_collections(
        self,
        project: str,
        namespace: Optional[str] = None,
    ) -> List[CatalogCollection]:
        with self.read_engine.begin() as conn:
            stmt = select(catalog_collections).where(
                catalog_collections.c.project_id == project
            )
            if namespace is not None:
                stmt = stmt.where(catalog_collections.c.namespace == namespace)
            rows = conn.execute(stmt).all()
        results: List[CatalogCollection] = []
        for row in rows:
            try:
                props = json.loads(row.properties_json or "{}")
            except (TypeError, ValueError, json.JSONDecodeError):
                props = {}
            if not isinstance(props, dict):
                props = {}
            results.append(
                CatalogCollection(
                    namespace=row.namespace,
                    name=row.collection_name,
                    description=row.description or "",
                    properties={str(k): str(v) for k, v in props.items()},
                    last_updated_timestamp=datetime.fromtimestamp(
                        row.last_updated_timestamp, tz=timezone.utc
                    ),
                )
            )
        return results

    def delete_catalog_collection(
        self,
        namespace: str,
        name: str,
        project: str,
        *,
        allow_nonempty: bool = False,
    ) -> None:
        """Delete a catalog collection row.

        By default refuses when SavedDatasets still reference the collection
        (namespace + collection match), so empty-collection lifecycle is safe.
        """
        if not allow_nonempty:
            lingering = self._list_saved_datasets(
                project, namespace=namespace, collection=name
            )
            if lingering:
                raise ValueError(
                    f"Collection {namespace}/{name} is not empty "
                    f"({len(lingering)} saved dataset(s)); "
                    "delete assets first or pass allow_nonempty=True"
                )
        with self.write_engine.begin() as conn:
            conn.execute(
                delete(catalog_collections).where(
                    catalog_collections.c.project_id == project,
                    catalog_collections.c.namespace == namespace,
                    catalog_collections.c.collection_name == name,
                )
            )

    def get_saved_dataset_by_uuid(
        self, asset_uuid: str, project: str, allow_cache: bool = False
    ) -> SavedDataset:
        """Look up a SavedDataset by stable ``uuid`` (catalog identity).

        Uses the ``asset_uuid`` index when catalog columns exist; otherwise
        (or on index miss / denorm lag) scans protos so unmigrated registries
        and tag-lifted uuids still resolve without SQL errors.
        """
        if not asset_uuid:
            raise SavedDatasetNotFound(asset_uuid, project)
        if allow_cache and self._use_cache(True):
            return super().get_saved_dataset_by_uuid(
                asset_uuid, project, allow_cache=True
            )
        if getattr(self, "_read_has_catalog_columns", False):
            with self.read_engine.begin() as conn:
                stmt = select(saved_datasets).where(
                    saved_datasets.c.project_id == project,
                    saved_datasets.c.asset_uuid == asset_uuid,
                )
                row = conn.execute(stmt).first()
            if row:
                return SavedDataset.from_proto(
                    SavedDatasetProto.FromString(row._mapping["saved_dataset_proto"])
                )
            # Fall through: denorm may lag behind proto/tag uuid.
        for dataset in self._list_saved_datasets(project):
            if dataset.uuid == asset_uuid:
                return dataset
        raise SavedDatasetNotFound(asset_uuid, project)

    def list_saved_datasets_by_label(
        self, project: str, label: str, allow_cache: bool = False
    ) -> List[SavedDataset]:
        """List SavedDatasets that carry a normalized catalog label.

        Uses ``saved_dataset_labels`` only on a fully migrated catalog schema.
        Unmigrated / partial schemas fall back to proto ``labels`` (and legacy
        tags) so callers get a valid list instead of missing-column errors or
        empty results from an unused side table.
        """
        if allow_cache and self._use_cache(True):
            return super().list_saved_datasets_by_label(
                project, label, allow_cache=True
            )
        use_label_table = (
            getattr(self, "_read_has_catalog_columns", False)
            and self._catalog_side_tables_ready()
        )
        if not use_label_table:
            return super().list_saved_datasets_by_label(
                project, label, allow_cache=False
            )
        with self.read_engine.begin() as conn:
            stmt = select(saved_dataset_labels.c.saved_dataset_name).where(
                saved_dataset_labels.c.project_id == project,
                saved_dataset_labels.c.label == label,
            )
            names = {row.saved_dataset_name for row in conn.execute(stmt).all()}
        if not names:
            # Side table empty or not yet synced — still honor proto labels.
            return super().list_saved_datasets_by_label(
                project, label, allow_cache=False
            )
        return [ds for ds in self._list_saved_datasets(project) if ds.name in names]

    def _sync_saved_dataset_labels(
        self, saved_dataset: SavedDataset, project: str
    ) -> None:
        labels = [label for label in (saved_dataset.labels or []) if label]
        with self.write_engine.begin() as conn:
            conn.execute(
                delete(saved_dataset_labels).where(
                    saved_dataset_labels.c.project_id == project,
                    saved_dataset_labels.c.saved_dataset_name == saved_dataset.name,
                )
            )
            for label in labels:
                try:
                    with conn.begin_nested():
                        conn.execute(
                            insert(saved_dataset_labels).values(
                                project_id=project,
                                saved_dataset_name=saved_dataset.name,
                                label=label,
                            )
                        )
                except IntegrityError:
                    pass

    def _delete_saved_dataset_labels(self, name: str, project: str) -> None:
        with self.write_engine.begin() as conn:
            conn.execute(
                delete(saved_dataset_labels).where(
                    saved_dataset_labels.c.project_id == project,
                    saved_dataset_labels.c.saved_dataset_name == name,
                )
            )

    def apply_validation_reference(
        self,
        validation_reference: ValidationReference,
        project: str,
        commit: bool = True,
    ):
        return self._apply_object(
            validation_references,
            project,
            "validation_reference_name",
            validation_reference,
            "validation_reference_proto",
        )

    def apply_materialization(
        self,
        feature_view: Union[FeatureView, OnDemandFeatureView, LabelView],
        project: str,
        start_date: datetime,
        end_date: datetime,
        commit: bool = True,
    ):
        table = self._infer_fv_table(feature_view)
        python_class, proto_class = self._infer_fv_classes(feature_view)

        if python_class in {OnDemandFeatureView, LabelView}:
            raise ValueError(
                f"Cannot apply materialization for feature {feature_view.name} of type {python_class}"
            )
        fv: Union[FeatureView, StreamFeatureView] = self._get_object(
            table,
            feature_view.name,
            project,
            proto_class,
            python_class,
            "feature_view_name",
            "feature_view_proto",
            FeatureViewNotFoundException,
        )
        fv.add_materialization_interval(
            start_date,
            end_date,
            self.registry_config.materialization_intervals_retention_mode,
            self.registry_config.materialization_intervals_retention_value,
        )
        if hasattr(fv, "state"):
            from feast.feature_view import FeatureViewState

            fv.state = FeatureViewState.AVAILABLE_ONLINE
        self._apply_object(
            table, project, "feature_view_name", fv, "feature_view_proto"
        )

    def delete_validation_reference(self, name: str, project: str, commit: bool = True):
        self._delete_object(
            validation_references,
            name,
            project,
            "validation_reference_name",
            ValidationReferenceNotFound,
        )

    def update_infra(self, infra: Infra, project: str, commit: bool = True):
        self._apply_object(
            table=managed_infra,
            project=project,
            id_field_name="infra_name",
            obj=infra,
            proto_field_name="infra_proto",
            name="infra_obj",
        )

    def _get_infra(self, project: str) -> Infra:
        infra_object = self._get_object(
            table=managed_infra,
            name="infra_obj",
            project=project,
            proto_class=InfraProto,
            python_class=Infra,
            id_field_name="infra_name",
            proto_field_name="infra_proto",
            not_found_exception=None,
        )
        if infra_object:
            return infra_object
        return Infra()

    def apply_user_metadata(
        self,
        project: str,
        feature_view: BaseFeatureView,
        metadata_bytes: Optional[bytes],
    ):
        table = self._infer_fv_table(feature_view)

        name = feature_view.name
        with self.write_engine.begin() as conn:
            stmt = select(table).where(
                getattr(table.c, "feature_view_name") == name,
                table.c.project_id == project,
            )
            row = conn.execute(stmt).first()
            update_datetime = _utc_now()
            update_time = int(update_datetime.timestamp())
            if row:
                values = {
                    "user_metadata": metadata_bytes,
                    "last_updated_timestamp": update_time,
                }
                update_stmt = (
                    update(table)
                    .where(
                        getattr(table.c, "feature_view_name") == name,
                        table.c.project_id == project,
                    )
                    .values(
                        values,
                    )
                )
                conn.execute(update_stmt)
            else:
                raise FeatureViewNotFoundException(feature_view.name, project=project)

    def _infer_fv_table(self, feature_view):
        if isinstance(feature_view, LabelView):
            table = label_views
        elif isinstance(feature_view, StreamFeatureView):
            table = stream_feature_views
        elif isinstance(feature_view, FeatureView):
            table = feature_views
        elif isinstance(feature_view, OnDemandFeatureView):
            table = on_demand_feature_views
        else:
            raise ValueError(f"Unexpected feature view type: {type(feature_view)}")
        return table

    def _infer_fv_classes(self, feature_view):
        if isinstance(feature_view, LabelView):
            python_class, proto_class = LabelView, LabelViewProto
        elif isinstance(feature_view, StreamFeatureView):
            python_class, proto_class = StreamFeatureView, StreamFeatureViewProto
        elif isinstance(feature_view, FeatureView):
            python_class, proto_class = FeatureView, FeatureViewProto
        elif isinstance(feature_view, OnDemandFeatureView):
            python_class, proto_class = OnDemandFeatureView, OnDemandFeatureViewProto
        else:
            raise ValueError(f"Unexpected feature view type: {type(feature_view)}")
        return python_class, proto_class

    def _infer_fv_type_string(self, feature_view) -> str:
        from feast.labeling.label_view import LabelView

        if isinstance(feature_view, LabelView):
            return "label_view"
        elif isinstance(feature_view, StreamFeatureView):
            return "stream_feature_view"
        elif isinstance(feature_view, FeatureView):
            return "feature_view"
        elif isinstance(feature_view, OnDemandFeatureView):
            return "on_demand_feature_view"
        else:
            raise ValueError(f"Unexpected feature view type: {type(feature_view)}")

    def _proto_class_for_type(self, fv_type: str):
        from feast.labeling.label_view import LabelView
        from feast.protos.feast.core.LabelView_pb2 import (
            LabelView as LabelViewProto,
        )

        if fv_type == "label_view":
            return LabelViewProto, LabelView
        elif fv_type == "stream_feature_view":
            return StreamFeatureViewProto, StreamFeatureView
        elif fv_type == "feature_view":
            return FeatureViewProto, FeatureView
        elif fv_type == "on_demand_feature_view":
            return OnDemandFeatureViewProto, OnDemandFeatureView
        else:
            raise ValueError(f"Unknown feature view type: {fv_type}")

    def _get_next_version_number(self, name: str, project: str) -> int:
        with self.write_engine.begin() as conn:
            stmt = select(
                func.coalesce(
                    func.max(feature_view_version_history.c.version_number) + 1, 0
                )
            ).where(
                feature_view_version_history.c.feature_view_name == name,
                feature_view_version_history.c.project_id == project,
            )
            result = conn.execute(stmt).scalar()
            return result or 0

    def _save_version_snapshot(
        self,
        name: str,
        project: str,
        version_number: int,
        fv_type: str,
        proto_bytes: bytes,
    ):
        now = int(_utc_now().timestamp())
        vid = generate_version_id()
        with self.write_engine.begin() as conn:
            stmt = insert(feature_view_version_history).values(
                feature_view_name=name,
                project_id=project,
                version_number=version_number,
                feature_view_type=fv_type,
                feature_view_proto=proto_bytes,
                created_timestamp=now,
                description="",
                version_id=vid,
            )
            conn.execute(stmt)

    def _get_version_snapshot(
        self, name: str, project: str, version_number: int
    ) -> Optional[tuple]:
        with self.read_engine.begin() as conn:
            stmt = select(feature_view_version_history).where(
                feature_view_version_history.c.feature_view_name == name,
                feature_view_version_history.c.project_id == project,
                feature_view_version_history.c.version_number == version_number,
            )
            row = conn.execute(stmt).first()
            if row:
                return (
                    row._mapping["feature_view_type"],
                    row._mapping["feature_view_proto"],
                )
            return None

    def get_feature_view_by_version(
        self, name: str, project: str, version_number: int, allow_cache: bool = False
    ) -> BaseFeatureView:
        snapshot = self._get_version_snapshot(name, project, version_number)
        if snapshot is None:
            raise FeatureViewVersionNotFound(name, version_tag(version_number), project)
        snap_type, snap_proto_bytes = snapshot
        proto_class, python_class = self._proto_class_for_type(snap_type)
        snap_proto = proto_class.FromString(snap_proto_bytes)
        fv = python_class.from_proto(snap_proto)
        fv.current_version_number = version_number
        return fv

    def list_feature_view_versions(
        self, name: str, project: str
    ) -> List[Dict[str, Any]]:
        with self.read_engine.begin() as conn:
            stmt = (
                select(feature_view_version_history)
                .where(
                    feature_view_version_history.c.feature_view_name == name,
                    feature_view_version_history.c.project_id == project,
                )
                .order_by(feature_view_version_history.c.version_number)
            )
            rows = conn.execute(stmt).all()
            return [
                {
                    "version": version_tag(row._mapping["version_number"]),
                    "version_number": row._mapping["version_number"],
                    "feature_view_type": row._mapping["feature_view_type"],
                    "created_timestamp": datetime.fromtimestamp(
                        row._mapping["created_timestamp"], tz=timezone.utc
                    ),
                    "version_id": row._mapping["version_id"],
                }
                for row in rows
            ]

    def get_user_metadata(
        self, project: str, feature_view: BaseFeatureView
    ) -> Optional[bytes]:
        table = self._infer_fv_table(feature_view)

        name = feature_view.name
        with self.read_engine.begin() as conn:
            stmt = select(table).where(getattr(table.c, "feature_view_name") == name)
            row = conn.execute(stmt).first()
            if row:
                return row._mapping["user_metadata"]
            else:
                raise FeatureViewNotFoundException(feature_view.name, project=project)

    def proto(self) -> RegistryProto:
        r = RegistryProto()
        last_updated_timestamps = []

        def process_project(project: Project):
            nonlocal r, last_updated_timestamps
            project_name = project.name
            last_updated_timestamp = project.last_updated_timestamp

            r.projects.extend([project.to_proto()])
            last_updated_timestamps.append(last_updated_timestamp)

            # proto_only=True: return raw protos without calling from_proto(),
            # which would trigger dill.loads() on UDFs and fail for cross-project
            # modules. The _list_* helpers hit the DB directly (no cache), avoiding
            # infinite recursion since proto() itself builds the cache.
            for lister, registry_proto_field in [
                (self._list_entities, r.entities),
                (self._list_feature_views, r.feature_views),
                (self._list_data_sources, r.data_sources),
                (self._list_on_demand_feature_views, r.on_demand_feature_views),
                (self._list_stream_feature_views, r.stream_feature_views),
                (self._list_feature_services, r.feature_services),
                (self._list_saved_datasets, r.saved_datasets),
                (self._list_validation_references, r.validation_references),
                (self._list_permissions, r.permissions),
                (self._list_label_views, r.label_views),
            ]:
                objs: List[Any] = lister(project_name, tags=None, proto_only=True)  # type: ignore
                if objs:
                    for obj_proto in objs:
                        if "spec" in obj_proto.DESCRIPTOR.fields_by_name:
                            obj_proto.spec.project = project_name
                        else:
                            obj_proto.project = project_name
                    registry_proto_field.extend(objs)

            # This is suuuper jank. Because of https://github.com/feast-dev/feast/issues/2783,
            # the registry proto only has a single infra field, which we're currently setting as the "last" project.
            r.infra.CopyFrom(self.get_infra(project_name).to_proto())

        projects_list = self.list_projects(allow_cache=False)
        if self.thread_pool_executor_worker_count == 0:
            for project in projects_list:
                process_project(project)
        else:
            with ThreadPoolExecutor(
                max_workers=self.thread_pool_executor_worker_count
            ) as executor:
                executor.map(process_project, projects_list)

        if last_updated_timestamps:
            r.last_updated.FromDatetime(max(last_updated_timestamps))

        return r

    def commit(self):
        # This method is a no-op since we're always writing values eagerly to the db.
        pass

    def _initialize_project_if_not_exists(self, project_name: str):
        try:
            self.get_project(project_name, allow_cache=True)
            return
        except ProjectObjectNotFoundException:
            try:
                self.get_project(project_name, allow_cache=False)
                return
            except ProjectObjectNotFoundException:
                self.apply_project(Project(name=project_name), commit=True)

    def _apply_object(
        self,
        table: Table,
        project: str,
        id_field_name: str,
        obj: Any,
        proto_field_name: str,
        name: Optional[str] = None,
        extra_values: Optional[Dict[str, Any]] = None,
    ):
        if not self.purge_feast_metadata:
            self._maybe_init_project_metadata(project)
        # Initialize project is necessary because FeatureStore object can apply objects individually without "feast apply" cli option
        if not isinstance(obj, Project):
            self._initialize_project_if_not_exists(project_name=project)
        name = name or (obj.name if hasattr(obj, "name") else None)
        assert name, f"name needs to be provided for {obj}"

        with self.write_engine.begin() as conn:
            update_datetime = _utc_now()
            update_time = int(update_datetime.timestamp())
            # Avoid selecting catalog columns that may not exist yet on
            # unmigrated saved_datasets (schema_mode=skip / lagging replica).
            if table is saved_datasets and not getattr(
                self, "_has_catalog_columns", True
            ):
                stmt = _saved_datasets_select(False).where(
                    getattr(table.c, id_field_name) == name,
                    table.c.project_id == project,
                )
            else:
                stmt = select(table).where(
                    getattr(table.c, id_field_name) == name,
                    table.c.project_id == project,
                )
            row = conn.execute(stmt).first()

            if row:
                if proto_field_name in [
                    "entity_proto",
                    "saved_dataset_proto",
                    "feature_view_proto",
                    "feature_service_proto",
                    "permission_proto",
                    "project_proto",
                    "data_source_proto",
                ]:
                    deserialized_proto = self.deserialize_registry_values(
                        row._mapping[proto_field_name], type(obj)
                    )
                    if deserialized_proto is not None:
                        # Check if the object has actually changed (same as feature views)
                        existing_obj = type(obj).from_proto(deserialized_proto)
                        # __eq__ ignores `enabled`, so compare it separately
                        unchanged = existing_obj == obj and getattr(
                            existing_obj, "enabled", None
                        ) == getattr(obj, "enabled", None)
                        if unchanged:
                            # Proto unchanged — still heal denormalized SQL columns.
                            if not extra_values or all(
                                row._mapping.get(key) == value
                                for key, value in extra_values.items()
                            ):
                                return

                        # Object has changed (or denorm columns need repair)
                        if not unchanged:
                            # As in the file registry, applying an unchanged schema
                            # without a lifecycle state keeps the stored one
                            if (
                                getattr(obj, "state", None)
                                == FeatureViewState.STATE_UNSPECIFIED
                                and not obj._schema_or_udf_changed(existing_obj)
                            ):
                                obj.state = existing_obj.state
                            obj.created_timestamp = deserialized_proto.meta.created_timestamp.ToDatetime().replace(
                                tzinfo=timezone.utc
                            )
                            if hasattr(obj, "last_updated_timestamp"):
                                obj.last_updated_timestamp = update_datetime
                            if isinstance(obj, (FeatureView, StreamFeatureView)):
                                obj.update_materialization_intervals(
                                    type(obj)
                                    .from_proto(deserialized_proto)
                                    .materialization_intervals
                                )

                values = {
                    proto_field_name: obj.to_proto().SerializeToString(),
                    "last_updated_timestamp": update_time,
                }
                if extra_values:
                    values.update(extra_values)
                update_stmt = (
                    update(table)
                    .where(
                        getattr(table.c, id_field_name) == name,
                        table.c.project_id == project,
                    )
                    .values(
                        values,
                    )
                )
                conn.execute(update_stmt)
            else:
                # Creating new object - set timestamps consistently for all objects
                if hasattr(obj, "created_timestamp"):
                    obj.created_timestamp = update_datetime
                if hasattr(obj, "last_updated_timestamp"):
                    obj.last_updated_timestamp = update_datetime

                obj_proto = obj.to_proto()

                if hasattr(obj_proto, "meta") and hasattr(
                    obj_proto.meta, "created_timestamp"
                ):
                    if not obj_proto.meta.HasField("created_timestamp"):
                        obj_proto.meta.created_timestamp.FromDatetime(update_datetime)

                values = {
                    id_field_name: name,
                    proto_field_name: obj_proto.SerializeToString(),
                    "last_updated_timestamp": update_time,
                    "project_id": project,
                }
                if extra_values:
                    values.update(extra_values)
                try:
                    with conn.begin_nested():
                        conn.execute(insert(table).values(values))
                except IntegrityError:
                    logger.info(
                        "Object %s in project %s already created by another "
                        "process, skipping.",
                        name,
                        project,
                    )

            if not isinstance(obj, Project):
                self.apply_project(
                    self.get_project(name=project, allow_cache=False), commit=True
                )
            if not self.purge_feast_metadata:
                self._set_last_updated_metadata(update_datetime, project, conn)

        if self.cache_mode == "sync":
            self.refresh()

    def _maybe_init_project_metadata(self, project):
        # Initialize project metadata if needed
        with self.write_engine.begin() as conn:
            update_datetime = _utc_now()
            update_time = int(update_datetime.timestamp())
            stmt = select(feast_metadata).where(
                feast_metadata.c.metadata_key == FeastMetadataKeys.PROJECT_UUID.value,
                feast_metadata.c.project_id == project,
            )
            row = conn.execute(stmt).first()
            if not row:
                new_project_uuid = f"{uuid.uuid4()}"
                values = {
                    "metadata_key": FeastMetadataKeys.PROJECT_UUID.value,
                    "metadata_value": new_project_uuid,
                    "last_updated_timestamp": update_time,
                    "project_id": project,
                }
                try:
                    with conn.begin_nested():
                        conn.execute(insert(feast_metadata).values(values))
                except IntegrityError:
                    logger.info(
                        "Project metadata for %s already initialized by "
                        "another process.",
                        project,
                    )

    def _delete_object(
        self,
        table: Table,
        name: str,
        project: str,
        id_field_name: str,
        not_found_exception: Optional[Callable],
    ):
        with self.write_engine.begin() as conn:
            stmt = delete(table).where(
                getattr(table.c, id_field_name) == name, table.c.project_id == project
            )
            rows = conn.execute(stmt)
            if rows.rowcount < 1 and not_found_exception:
                raise not_found_exception(name, project)
            self.apply_project(
                self.get_project(name=project, allow_cache=False), commit=True
            )
            if not self.purge_feast_metadata:
                self._set_last_updated_metadata(_utc_now(), project, conn)

        # Refresh only after the transaction commits, otherwise the cache is
        # rebuilt from a snapshot that still contains the deleted object.
        if self.cache_mode == "sync":
            self.refresh()
        return rows.rowcount

    def _get_object(
        self,
        table: Table,
        name: str,
        project: str,
        proto_class: Any,
        python_class: Any,
        id_field_name: str,
        proto_field_name: str,
        not_found_exception: Optional[Callable],
    ):
        with self.read_engine.begin() as conn:
            stmt = select(table).where(
                getattr(table.c, id_field_name) == name, table.c.project_id == project
            )
            row = conn.execute(stmt).first()
            if row:
                _proto = proto_class.FromString(row._mapping[proto_field_name])
                return python_class.from_proto(_proto)
        if not_found_exception:
            raise not_found_exception(name, project)
        else:
            return None

    def _list_objects(
        self,
        table: Table,
        project: str,
        proto_class: Any,
        python_class: Any,
        proto_field_name: str,
        tags: Optional[dict[str, str]] = None,
        proto_only: bool = False,
        skip_udf: bool = False,
        updated_since: Optional[datetime] = None,
    ):
        """
        Args:
            proto_only: If True, return raw protobuf objects without calling
                from_proto(). Used by proto() to build the RegistryProto cache
                efficiently — avoids the from_proto()/to_proto() round-trip and
                works uniformly for all object types (entities, data sources, etc.).
            skip_udf: If True, call from_proto() but skip deserializing UDFs
                (dill.loads). Returns Python objects suitable for filtering and
                display without requiring the UDF's source module to be installed.
                Only relevant for feature view types that contain UDFs.
        """
        import inspect

        supports_skip_udf = (
            skip_udf
            and "skip_udf" in inspect.signature(python_class.from_proto).parameters
        )

        with self.read_engine.begin() as conn:
            stmt = select(table).where(table.c.project_id == project)
            if updated_since is not None:
                # Ensure naive datetimes are treated as UTC, consistent with
                # the Python-side filters that compare against offset-naive UTC
                # last_updated_timestamp values from protobuf.
                if updated_since.tzinfo is None:
                    updated_since_utc = updated_since.replace(tzinfo=timezone.utc)
                else:
                    updated_since_utc = updated_since.astimezone(timezone.utc)
                stmt = stmt.where(
                    table.c.last_updated_timestamp >= int(updated_since_utc.timestamp())
                )
            rows = conn.execute(stmt).all()
            if rows:
                objects = []
                for row in rows:
                    proto = proto_class.FromString(row._mapping[proto_field_name])
                    if proto_only:
                        objects.append(proto)
                    else:
                        obj = (
                            python_class.from_proto(proto, skip_udf=True)
                            if supports_skip_udf
                            else python_class.from_proto(proto)
                        )
                        if utils.has_all_tags(obj.tags, tags):
                            objects.append(obj)
                return objects
        return []

    def _set_last_updated_metadata(
        self, last_updated: datetime, project: str, conn=None
    ):
        if conn is None:
            with self.write_engine.begin() as conn:
                self._set_last_updated_metadata(last_updated, project, conn)
            return

        stmt = select(feast_metadata).where(
            feast_metadata.c.metadata_key
            == FeastMetadataKeys.LAST_UPDATED_TIMESTAMP.value,
            feast_metadata.c.project_id == project,
        )
        row = conn.execute(stmt).first()

        update_time = int(last_updated.timestamp())

        values = {
            "metadata_key": FeastMetadataKeys.LAST_UPDATED_TIMESTAMP.value,
            "metadata_value": f"{update_time}",
            "last_updated_timestamp": update_time,
            "project_id": project,
        }
        if row:
            update_stmt = (
                update(feast_metadata)
                .where(
                    feast_metadata.c.metadata_key
                    == FeastMetadataKeys.LAST_UPDATED_TIMESTAMP.value,
                    feast_metadata.c.project_id == project,
                )
                .values(values)
            )
            conn.execute(update_stmt)
        else:
            insert_stmt = insert(feast_metadata).values(
                values,
            )
            conn.execute(insert_stmt)

    def _get_last_updated_metadata(self, project: str):
        with self.read_engine.begin() as conn:
            stmt = select(feast_metadata).where(
                feast_metadata.c.metadata_key
                == FeastMetadataKeys.LAST_UPDATED_TIMESTAMP.value,
                feast_metadata.c.project_id == project,
            )
            row = conn.execute(stmt).first()
            if not row:
                return None
            update_time = int(row._mapping["last_updated_timestamp"])

            return datetime.fromtimestamp(update_time, tz=timezone.utc)

    def _get_permission(self, name: str, project: str) -> Permission:
        return self._get_object(
            table=permissions,
            name=name,
            project=project,
            proto_class=PermissionProto,
            python_class=Permission,
            id_field_name="permission_name",
            proto_field_name="permission_proto",
            not_found_exception=PermissionNotFoundException,
        )

    def _list_permissions(
        self, project: str, tags: Optional[dict[str, str]], **kwargs
    ) -> List[Permission]:
        return self._list_objects(
            permissions,
            project,
            PermissionProto,
            Permission,
            "permission_proto",
            tags=tags,
            **kwargs,
        )

    def apply_permission(
        self, permission: Permission, project: str, commit: bool = True
    ):
        return self._apply_object(
            permissions, project, "permission_name", permission, "permission_proto"
        )

    def delete_permission(self, name: str, project: str, commit: bool = True):
        return self._delete_object(
            permissions, name, project, "permission_name", PermissionNotFoundException
        )

    def _list_projects(
        self,
        tags: Optional[dict[str, str]],
    ) -> List[Project]:
        with self.read_engine.begin() as conn:
            stmt = select(projects)
            rows = conn.execute(stmt).all()
            if rows:
                objects = []
                for row in rows:
                    obj = Project.from_proto(
                        ProjectProto.FromString(row._mapping["project_proto"])
                    )
                    if utils.has_all_tags(obj.tags, tags):
                        objects.append(obj)
                return objects
        return []

    def _get_project(
        self,
        name: str,
    ) -> Project:
        return self._get_object(
            table=projects,
            name=name,
            project=name,
            proto_class=ProjectProto,
            python_class=Project,
            id_field_name="project_name",
            proto_field_name="project_proto",
            not_found_exception=ProjectObjectNotFoundException,
        )

    def apply_project(
        self,
        project: Project,
        commit: bool = True,
    ):
        return self._apply_object(
            projects, project.name, "project_name", project, "project_proto"
        )

    def delete_project(
        self,
        name: str,
        commit: bool = True,
    ):
        project = self.get_project(name, allow_cache=False)
        if project:
            existing = set(sa_inspect(self.write_engine).get_table_names())
            with self.write_engine.begin() as conn:
                for t in {
                    managed_infra,
                    saved_datasets,
                    catalog_collections,
                    saved_dataset_labels,
                    validation_references,
                    feature_services,
                    feature_views,
                    on_demand_feature_views,
                    stream_feature_views,
                    label_views,
                    data_sources,
                    entities,
                    permissions,
                    feature_view_version_history,
                    feast_metadata,
                    projects,
                }:
                    if t.name not in existing:
                        continue
                    stmt = delete(t).where(t.c.project_id == name)
                    conn.execute(stmt)

            # Evict the project from the cache instead of refreshing it: a
            # refresh goes through read_path, which may not have the delete
            # yet, and would mark that stale snapshot fresh for another TTL.
            if self.cache_mode == "sync":
                self._evict_project_from_cache(name)
            return

        raise ProjectNotFoundException(name)

    def _evict_project_from_cache(self, project: str):
        # Hold the refresh lock so a cached read can't publish a newer proto
        # and timestamp between reading the cache and swapping in the filtered
        # copy; the eviction then always filters the latest published proto.
        with self._refresh_lock:
            self.cached_registry_proto = self._registry_proto_without_project(
                self.cached_registry_proto, project
            )

    @staticmethod
    def _registry_proto_without_project(
        cached: RegistryProto, project: str
    ) -> RegistryProto:
        # Build a new proto rather than editing the cached one in place, so the
        # memoized proto_registry_utils lookups don't keep serving old results.
        evicted = RegistryProto()
        evicted.CopyFrom(cached)
        for attr in (
            "entities",
            "feature_views",
            "on_demand_feature_views",
            "stream_feature_views",
            "label_views",
            "feature_services",
            "saved_datasets",
            "permissions",
        ):
            del getattr(evicted, attr)[:]
            getattr(evicted, attr).extend(
                obj for obj in getattr(cached, attr) if obj.spec.project != project
            )
        for attr in ("data_sources", "validation_references", "project_metadata"):
            del getattr(evicted, attr)[:]
            getattr(evicted, attr).extend(
                obj for obj in getattr(cached, attr) if obj.project != project
            )
        del evicted.projects[:]
        evicted.projects.extend(p for p in cached.projects if p.spec.name != project)
        return evicted

    def set_project_metadata(self, project: str, key: str, value: str, conn=None):
        """Set a custom project metadata key-value pair in the feast_metadata table."""
        from feast.utils import _utc_now

        update_time = int(_utc_now().timestamp())

        if conn is None:
            with self.write_engine.begin() as conn:
                self.set_project_metadata(project, key, value, conn)
            return

        stmt = select(feast_metadata).where(
            feast_metadata.c.project_id == project,
            feast_metadata.c.metadata_key == key,
        )
        row = conn.execute(stmt).first()
        values = {
            "metadata_key": key,
            "metadata_value": value,
            "last_updated_timestamp": update_time,
            "project_id": project,
        }
        if row:
            update_stmt = (
                update(feast_metadata)
                .where(
                    feast_metadata.c.project_id == project,
                    feast_metadata.c.metadata_key == key,
                )
                .values(values)
            )
            conn.execute(update_stmt)
        else:
            insert_stmt = insert(feast_metadata).values(values)
            conn.execute(insert_stmt)

    def get_project_metadata(self, project: str, key: str) -> Optional[str]:
        """Get a custom project metadata value by key from the feast_metadata table."""
        with self.read_engine.begin() as conn:
            stmt = select(feast_metadata).where(
                feast_metadata.c.project_id == project,
                feast_metadata.c.metadata_key == key,
            )
            row = conn.execute(stmt).first()
            if row:
                return row._mapping["metadata_value"]
            return None
