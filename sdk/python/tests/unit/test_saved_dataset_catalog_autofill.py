"""Auto-fill catalog fields on SavedDataset + FeatureStore lookup APIs."""

from pathlib import Path

import pytest
from sqlalchemy import create_engine, text

from feast.data_format import DeltaFormat, ParquetFormat
from feast.errors import SavedDatasetNotFound
from feast.feature_store import FeatureStore
from feast.infra.offline_stores.file_source import SavedDatasetFileStorage
from feast.infra.online_stores.sqlite import SqliteOnlineStoreConfig
from feast.infra.registry.registry import Registry
from feast.infra.registry.sql import (
    SqlRegistry,
    SqlRegistryConfig,
)
from feast.infra.registry.sql import (
    metadata as registry_metadata,
)
from feast.project import Project
from feast.repo_config import RegistryConfig, RepoConfig
from feast.saved_dataset import (
    DATALAKE_TABLE_ASSET_TYPE,
    FEATURE_RETRIEVAL_ASSET_TYPE,
    SavedDataset,
    infer_catalog_fields_from_storage,
)


def test_infer_catalog_fields_from_file_parquet():
    storage = SavedDatasetFileStorage(
        path="s3://bucket/training/ds.parquet",
        file_format=ParquetFormat(),
    )
    inferred = infer_catalog_fields_from_storage(storage)
    assert inferred["format"] == "parquet"
    assert inferred["metadata_location"] == "s3://bucket/training/ds.parquet"


def test_infer_catalog_fields_from_file_delta():
    storage = SavedDatasetFileStorage(
        path="s3://bucket/delta_table",
        file_format=DeltaFormat(),
    )
    inferred = infer_catalog_fields_from_storage(storage)
    assert inferred["format"] == "delta"
    assert inferred["metadata_location"] == "s3://bucket/delta_table"


def test_infer_catalog_fields_from_spark_iceberg():
    from feast.infra.offline_stores.contrib.spark_offline_store.spark_source import (
        SavedDatasetSparkStorage,
    )
    from feast.table_format import IcebergFormat

    storage = SavedDatasetSparkStorage(
        path="s3://warehouse/db/customers",
        table_format=IcebergFormat(catalog="spark_catalog", namespace="db"),
    )
    inferred = infer_catalog_fields_from_storage(storage)
    assert inferred["format"] == "iceberg"
    # Iceberg catalog → namespace, Iceberg namespace → collection
    assert inferred["namespace"] == "spark_catalog"
    assert inferred["collection"] == "db"
    assert inferred["metadata_location"] == "s3://warehouse/db/customers"


def test_infer_catalog_fields_iceberg_namespace_only():
    from feast.infra.offline_stores.contrib.spark_offline_store.spark_source import (
        SavedDatasetSparkStorage,
    )
    from feast.table_format import IcebergFormat

    storage = SavedDatasetSparkStorage(
        path="s3://warehouse/db/customers",
        table_format=IcebergFormat(namespace="db"),
    )
    inferred = infer_catalog_fields_from_storage(storage)
    assert inferred["namespace"] == "db"
    assert inferred["collection"] == ""


def test_fill_catalog_defaults_sets_uuid_and_asset_type():
    ds = SavedDataset(
        name="ns1/training/customers",
        features=["fv:f1"],
        join_keys=["id"],
        storage=SavedDatasetFileStorage(path="file:///tmp/customers.parquet"),
    )
    ds.fill_catalog_defaults()
    assert ds.uuid
    assert ds.asset_type == FEATURE_RETRIEVAL_ASSET_TYPE
    assert ds.format == "parquet"
    assert ds.metadata_location == "file:///tmp/customers.parquet"
    assert ds.display_name == "customers"


def test_fill_open_table_catalog_defaults_uses_table_asset_type():
    from feast.infra.offline_stores.contrib.spark_offline_store.spark_source import (
        SavedDatasetSparkStorage,
    )
    from feast.table_format import IcebergFormat

    ds = SavedDataset(
        name="customers",
        features=[],
        join_keys=[],
        storage=SavedDatasetSparkStorage(
            path="s3://warehouse/db/customers",
            table_format=IcebergFormat(catalog="hive", namespace="analytics"),
        ),
    )
    ds.fill_open_table_catalog_defaults()
    assert ds.asset_type == DATALAKE_TABLE_ASSET_TYPE
    assert ds.format == "iceberg"
    assert ds.namespace == "hive"
    assert ds.collection == "analytics"
    assert ds.uuid


def test_fill_catalog_defaults_preserves_explicit_fields():
    ds = SavedDataset(
        name="customers",
        features=["fv:f1"],
        join_keys=["id"],
        storage=SavedDatasetFileStorage(path="file:///tmp/customers.parquet"),
        asset_type="table",
        format="iceberg",
        metadata_location="s3://wh/t/metadata.json",
        uuid="11111111-1111-1111-1111-111111111111",
        display_name="Customers Table",
    )
    ds.fill_catalog_defaults()
    assert ds.asset_type == "table"
    assert ds.format == "iceberg"
    assert ds.metadata_location == "s3://wh/t/metadata.json"
    assert ds.uuid == "11111111-1111-1111-1111-111111111111"
    assert ds.display_name == "Customers Table"


def test_feature_store_get_by_uuid_and_list_by_label(tmp_path: Path):
    registry = SqlRegistryConfig(
        registry_type="sql",
        path=f"sqlite:///{tmp_path / 'autofill_registry.db'}",
        schema_mode="auto",
        cache_ttl_seconds=0,
    )
    store = FeatureStore(
        config=RepoConfig(
            project="proj",
            registry=registry,
            provider="local",
            online_store=SqliteOnlineStoreConfig(path=str(tmp_path / "online.db")),
            entity_key_serialization_version=3,
        )
    )
    store.registry.apply_project(Project(name="proj"), commit=True)

    ds = SavedDataset(
        name="training_v1",
        features=["fv:f1"],
        join_keys=["id"],
        storage=SavedDatasetFileStorage(path="file:///tmp/training_v1.parquet"),
        labels=["experiment-a", "gold"],
    )
    ds.fill_catalog_defaults()
    store.registry.apply_saved_dataset(ds, project="proj")

    by_uuid = store.get_saved_dataset_by_uuid(ds.uuid)
    assert by_uuid.name == "training_v1"
    assert by_uuid.format == "parquet"
    assert by_uuid.asset_type == FEATURE_RETRIEVAL_ASSET_TYPE

    labeled = store.list_saved_datasets_by_label("gold")
    assert [d.name for d in labeled] == ["training_v1"]

    parquet_only = store.list_saved_datasets(format="parquet")
    assert [d.name for d in parquet_only] == ["training_v1"]

    table_ds = SavedDataset(
        name="customers_table",
        features=[],
        join_keys=[],
        storage=SavedDatasetFileStorage(path="s3://wh/customers"),
        labels=["lakehouse"],
    )
    table_ds.fill_open_table_catalog_defaults()
    # Force iceberg format for filter coverage (file path alone → empty/parquet).
    table_ds.format = "iceberg"
    store.registry.apply_saved_dataset(table_ds, project="proj")

    tables = store.list_saved_datasets(asset_type=DATALAKE_TABLE_ASSET_TYPE)
    assert [d.name for d in tables] == ["customers_table"]
    iceberg = store.list_saved_datasets(asset_type="table", format="iceberg")
    assert [d.name for d in iceberg] == ["customers_table"]
    assert store.list_saved_datasets(asset_type="feature_retrieval")[0].name == (
        "training_v1"
    )


def _legacy_sql_registry(
    tmp_path: Path, *, drop_side_tables: bool = True
) -> SqlRegistry:
    """Build a SqlRegistry on a pre-catalog saved_datasets table."""
    db_path = tmp_path / "legacy_autofill.db"
    engine = create_engine(f"sqlite:///{db_path}")
    registry_metadata.create_all(engine)
    with engine.begin() as conn:
        conn.execute(text("DROP TABLE saved_datasets"))
        conn.execute(
            text(
                "CREATE TABLE saved_datasets ("
                "saved_dataset_name VARCHAR(255) NOT NULL, "
                "project_id VARCHAR(255) NOT NULL, "
                "last_updated_timestamp BIGINT NOT NULL, "
                "saved_dataset_proto BLOB NOT NULL, "
                "PRIMARY KEY (saved_dataset_name, project_id))"
            )
        )
        if drop_side_tables:
            conn.execute(text("DROP TABLE IF EXISTS catalog_collections"))
            conn.execute(text("DROP TABLE IF EXISTS saved_dataset_labels"))

    return SqlRegistry(
        SqlRegistryConfig(
            registry_type="sql",
            path=f"sqlite:///{db_path}",
            schema_mode="skip",
            cache_ttl_seconds=0,
        ),
        "proj",
        None,
    )


def test_autofill_and_lookups_on_unmigrated_sql_schema(tmp_path: Path):
    """Old saved_datasets schema: no crash; uuid/label/format via proto."""
    registry = _legacy_sql_registry(tmp_path, drop_side_tables=True)
    assert registry._has_catalog_columns is False
    assert registry._catalog_side_tables_ready() is False

    ds = SavedDataset(
        name="legacy_ds",
        features=["fv:f1"],
        join_keys=["id"],
        storage=SavedDatasetFileStorage(path="file:///tmp/legacy.parquet"),
        labels=["legacy-label"],
    )
    ds.fill_catalog_defaults()
    assert ds.uuid
    assert ds.format == "parquet"

    registry.apply_saved_dataset(ds, project="proj")

    got = registry.get_saved_dataset_by_uuid(ds.uuid, "proj")
    assert got.name == "legacy_ds"
    assert got.format == "parquet"
    assert got.asset_type == FEATURE_RETRIEVAL_ASSET_TYPE

    labeled = registry.list_saved_datasets_by_label("proj", "legacy-label")
    assert [d.name for d in labeled] == ["legacy_ds"]

    by_format = registry.list_saved_datasets("proj", format="parquet")
    assert [d.name for d in by_format] == ["legacy_ds"]

    # Missing uuid / unknown label: valid empty / not-found, not SQL errors.
    assert registry.list_saved_datasets_by_label("proj", "missing") == []
    with pytest.raises(SavedDatasetNotFound):
        registry.get_saved_dataset_by_uuid(
            "00000000-0000-0000-0000-000000000000", "proj"
        )


def test_lookups_when_side_tables_exist_but_catalog_columns_missing(tmp_path: Path):
    """Partial upgrade: side tables present, denorm columns not — still proto-safe."""
    registry = _legacy_sql_registry(tmp_path, drop_side_tables=False)
    assert registry._has_catalog_columns is False
    assert registry._catalog_side_tables_ready() is True

    ds = SavedDataset(
        name="partial_ds",
        features=["fv:f1"],
        join_keys=["id"],
        storage=SavedDatasetFileStorage(path="file:///tmp/partial.parquet"),
        labels=["partial-label"],
    )
    ds.fill_catalog_defaults()
    registry.apply_saved_dataset(ds, project="proj")

    assert registry.get_saved_dataset_by_uuid(ds.uuid, "proj").name == "partial_ds"
    assert [
        d.name for d in registry.list_saved_datasets_by_label("proj", "partial-label")
    ] == ["partial_ds"]


def test_file_registry_uuid_and_label_lookups(tmp_path: Path):
    """File registry uses BaseRegistry proto-scan defaults — no SQL dependency."""
    registry_path = tmp_path / "registry.pb"
    store = FeatureStore(
        config=RepoConfig(
            project="proj",
            registry=RegistryConfig(path=str(registry_path), cache_ttl_seconds=0),
            provider="local",
            online_store=SqliteOnlineStoreConfig(path=str(tmp_path / "online.db")),
            entity_key_serialization_version=3,
        )
    )
    assert isinstance(store.registry, Registry)

    ds = SavedDataset(
        name="file_ds",
        features=["fv:f1"],
        join_keys=["id"],
        storage=SavedDatasetFileStorage(path="file:///tmp/file_ds.parquet"),
        labels=["file-label"],
    )
    ds.fill_catalog_defaults()
    store.registry.apply_saved_dataset(ds, project="proj", commit=True)

    assert store.get_saved_dataset_by_uuid(ds.uuid).name == "file_ds"
    assert [d.name for d in store.list_saved_datasets_by_label("file-label")] == [
        "file_ds"
    ]
    assert [d.name for d in store.list_saved_datasets(format="parquet")] == ["file_ds"]
