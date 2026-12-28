"""SavedDataset catalog fields + SQL denorm migration (backward compatible)."""

from pathlib import Path

from sqlalchemy import create_engine, inspect, text

from feast.feature_store import FeatureStore
from feast.infra.offline_stores.file_source import SavedDatasetFileStorage
from feast.infra.online_stores.sqlite import SqliteOnlineStoreConfig
from feast.infra.registry.sql import (
    _SAVED_DATASET_CATALOG_COLUMNS,
    CatalogCollection,
    SqlRegistry,
    SqlRegistryConfig,
)
from feast.infra.registry.sql import (
    metadata as registry_metadata,
)
from feast.project import Project
from feast.repo_config import RepoConfig
from feast.saved_dataset import SavedDataset, SavedDatasetColumn


def _dataset(**kwargs) -> SavedDataset:
    defaults = dict(
        name="customers",
        features=["fv:f1"],
        join_keys=["entity_id"],
        storage=SavedDatasetFileStorage(path="file:///tmp/customers.parquet"),
    )
    defaults.update(kwargs)
    return SavedDataset(**defaults)


def test_saved_dataset_proto_roundtrip_catalog_fields():
    ds = _dataset(
        namespace="tenant-a",
        collection="training",
        asset_type="table",
        format="iceberg",
        metadata_location="s3://bucket/t/metadata/v1.metadata.json",
        uuid="11111111-1111-1111-1111-111111111111",
        display_name="customers",
        labels=["pii", "finance"],
        columns=[SavedDatasetColumn(name="id", type="long", nullable=False)],
        description="customer table",
    )
    restored = SavedDataset.from_proto(ds.to_proto())
    assert restored.namespace == "tenant-a"
    assert restored.collection == "training"
    assert restored.asset_type == "table"
    assert restored.format == "iceberg"
    assert restored.metadata_location.endswith("v1.metadata.json")
    assert restored.uuid == "11111111-1111-1111-1111-111111111111"
    assert restored.display_name == "customers"
    assert restored.effective_display_name == "customers"
    assert restored.labels == ["pii", "finance"]
    assert restored.columns[0].name == "id"
    assert restored.columns[0].nullable is False


def test_saved_dataset_lifts_catalog_fields_from_legacy_tags():
    ds = _dataset(
        tags={
            "asset_type": "volume",
            "format": "documents",
            "uuid": "abc",
            "_labels": '["raw","docs"]',
        }
    )
    # Simulate older proto with empty first-class fields but tags set.
    proto = ds.to_proto()
    proto.spec.asset_type = ""
    proto.spec.format = ""
    proto.spec.uuid = ""
    del proto.spec.labels[:]
    restored = SavedDataset.from_proto(proto)
    assert restored.asset_type == "volume"
    assert restored.format == "documents"
    assert restored.uuid == "abc"
    assert restored.labels == ["raw", "docs"]


def test_sql_registry_migrates_and_filters_catalog_columns(tmp_path: Path):
    db_path = tmp_path / "registry.db"
    config = SqlRegistryConfig(
        registry_type="sql",
        path=f"sqlite:///{db_path}",
        schema_mode="auto",
    )
    registry = SqlRegistry(config, "proj", None)

    assert registry._has_catalog_columns is True
    cols = {
        c["name"] for c in inspect(registry.write_engine).get_columns("saved_datasets")
    }
    for name in _SAVED_DATASET_CATALOG_COLUMNS:
        assert name in cols

    registry.apply_saved_dataset(
        _dataset(
            name="t1",
            namespace="ns1",
            collection="c1",
            asset_type="table",
            format="parquet",
            metadata_location="s3://b/t1",
        ),
        project="proj",
    )
    registry.apply_saved_dataset(
        _dataset(
            name="v1",
            namespace="ns1",
            collection="c1",
            asset_type="volume",
            format="documents",
        ),
        project="proj",
    )

    tables = registry._list_saved_datasets("proj", asset_type="table")
    assert [d.name for d in tables] == ["t1"]
    volumes = registry._list_saved_datasets("proj", format="documents")
    assert [d.name for d in volumes] == ["v1"]
    scoped = registry._list_saved_datasets("proj", namespace="ns1", collection="c1")
    assert {d.name for d in scoped} == {"t1", "v1"}

    stored = registry._get_saved_dataset("t1", "proj")
    assert stored.uuid  # auto-assigned
    assert stored.asset_type == "table"

    # Re-apply without uuid keeps the same stable id.
    prev = stored.uuid
    registry.apply_saved_dataset(
        _dataset(
            name="t1",
            namespace="ns1",
            collection="c1",
            asset_type="table",
            format="parquet",
            metadata_location="s3://b/t1",
        ),
        project="proj",
    )
    assert registry._get_saved_dataset("t1", "proj").uuid == prev


def test_sql_registry_additive_migration_on_legacy_table(tmp_path: Path):
    """Existing saved_datasets without catalog columns get ALTER + backfill."""
    db_path = tmp_path / "legacy.db"
    engine = create_engine(f"sqlite:///{db_path}")
    with engine.begin() as conn:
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
    ds = _dataset(
        name="legacy",
        namespace="ns",
        collection="col",
        asset_type="table",
        format="iceberg",
        metadata_location="s3://x/meta",
        uuid="22222222-2222-2222-2222-222222222222",
        tags={"asset_type": "table", "format": "iceberg"},
    )
    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO saved_datasets "
                "(saved_dataset_name, project_id, last_updated_timestamp, "
                "saved_dataset_proto) VALUES (:n, :p, 1, :proto)"
            ),
            {"n": "legacy", "p": "proj", "proto": ds.to_proto().SerializeToString()},
        )

    config = SqlRegistryConfig(
        registry_type="sql",
        path=f"sqlite:///{db_path}",
        schema_mode="auto",
    )
    registry = SqlRegistry(config, "proj", None)
    assert registry._has_catalog_columns is True

    with registry.write_engine.connect() as conn:
        row = conn.execute(
            text(
                "SELECT namespace, collection, asset_type, format, "
                "metadata_location, asset_uuid FROM saved_datasets "
                "WHERE saved_dataset_name='legacy'"
            )
        ).first()
    assert row is not None
    assert row.namespace == "ns"
    assert row.collection == "col"
    assert row.asset_type == "table"
    assert row.format == "iceberg"
    assert row.metadata_location == "s3://x/meta"
    assert row.asset_uuid == "22222222-2222-2222-2222-222222222222"


def test_catalog_collections_labels_and_uuid_lookup(tmp_path: Path):
    db_path = tmp_path / "catalog.db"
    registry = SqlRegistry(
        SqlRegistryConfig(
            registry_type="sql",
            path=f"sqlite:///{db_path}",
            schema_mode="auto",
        ),
        "proj",
        None,
    )

    # Empty collection without any assets.
    registry.apply_catalog_collection(
        CatalogCollection(
            namespace="ns1",
            name="empty",
            description="empty collection",
            properties={"owner": "team-a"},
        ),
        project="proj",
    )
    cols = registry.list_catalog_collections("proj", namespace="ns1")
    assert len(cols) == 1
    assert cols[0].name == "empty"
    assert cols[0].properties["owner"] == "team-a"

    registry.apply_saved_dataset(
        _dataset(
            name="asset-1",
            namespace="ns1",
            collection="training",
            asset_type="table",
            format="parquet",
            display_name="Customers",
            labels=["pii", "gold"],
        ),
        project="proj",
    )

    # Applying an asset auto-creates its collection row.
    names = {c.name for c in registry.list_catalog_collections("proj", namespace="ns1")}
    assert names == {"empty", "training"}

    stored = registry._get_saved_dataset("asset-1", "proj")
    by_uuid = registry.get_saved_dataset_by_uuid(stored.uuid, "proj")
    assert by_uuid.name == "asset-1"
    assert by_uuid.display_name == "Customers"

    labeled = registry.list_saved_datasets_by_label("proj", "pii")
    assert [d.name for d in labeled] == ["asset-1"]

    # Non-empty collection delete is refused.
    try:
        registry.delete_catalog_collection("ns1", "training", "proj")
        assert False, "expected ValueError"
    except ValueError:
        pass

    registry.delete_saved_dataset("asset-1", "proj")
    registry.delete_catalog_collection("ns1", "training", "proj")
    registry.delete_catalog_collection("ns1", "empty", "proj")
    assert registry.list_catalog_collections("proj") == []


def test_scoped_name_derives_display_name(tmp_path: Path):
    registry = SqlRegistry(
        SqlRegistryConfig(
            registry_type="sql",
            path=f"sqlite:///{tmp_path / 'scoped.db'}",
            schema_mode="auto",
        ),
        "proj",
        None,
    )
    registry.apply_saved_dataset(
        _dataset(
            name="ns1/training/customers",
            namespace="ns1",
            collection="training",
            asset_type="table",
        ),
        project="proj",
    )
    stored = registry._get_saved_dataset("ns1/training/customers", "proj")
    assert stored.display_name == "customers"
    assert stored.effective_display_name == "customers"


def test_legacy_schema_get_and_apply_without_catalog_columns(tmp_path: Path):
    """Unmigrated saved_datasets must not SELECT missing catalog columns."""
    db_path = tmp_path / "legacy_ops.db"
    engine = create_engine(f"sqlite:///{db_path}")
    # Full registry schema, then replace saved_datasets with a pre-catalog table.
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

    ds = _dataset(name="legacy_get", description="pre-catalog row")
    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO saved_datasets "
                "(saved_dataset_name, project_id, last_updated_timestamp, "
                "saved_dataset_proto) VALUES (:n, :p, 1, :proto)"
            ),
            {
                "n": "legacy_get",
                "p": "proj",
                "proto": ds.to_proto().SerializeToString(),
            },
        )

    registry = SqlRegistry(
        SqlRegistryConfig(
            registry_type="sql",
            path=f"sqlite:///{db_path}",
            schema_mode="skip",
        ),
        "proj",
        None,
    )
    assert registry._has_catalog_columns is False

    got = registry._get_saved_dataset("legacy_get", "proj")
    assert got.name == "legacy_get"
    assert got.description == "pre-catalog row"

    # UUID preserve path + apply must also work without catalog columns.
    registry.apply_saved_dataset(
        _dataset(name="legacy_get", description="updated"),
        project="proj",
    )
    updated = registry._get_saved_dataset("legacy_get", "proj")
    assert updated.description == "updated"
    assert updated.uuid  # assigned and preserved via get-before-apply


def test_implicit_collection_ensure_preserves_metadata(tmp_path: Path):
    registry = SqlRegistry(
        SqlRegistryConfig(
            registry_type="sql",
            path=f"sqlite:///{tmp_path / 'coll_meta.db'}",
            schema_mode="auto",
        ),
        "proj",
        None,
    )
    registry.apply_catalog_collection(
        CatalogCollection(
            namespace="ns1",
            name="training",
            description="curated training set",
            properties={"owner": "team-a"},
        ),
        project="proj",
    )
    registry.apply_saved_dataset(
        _dataset(
            name="asset-1",
            namespace="ns1",
            collection="training",
            asset_type="table",
        ),
        project="proj",
    )
    cols = registry.list_catalog_collections("proj", namespace="ns1")
    assert len(cols) == 1
    assert cols[0].description == "curated training set"
    assert cols[0].properties["owner"] == "team-a"


def test_reopening_migrated_registry_skips_catalog_backfill(tmp_path: Path):
    db_path = tmp_path / "reopen.db"
    config = SqlRegistryConfig(
        registry_type="sql",
        path=f"sqlite:///{db_path}",
        schema_mode="auto",
    )
    registry = SqlRegistry(config, "proj", None)
    registry.apply_saved_dataset(_dataset(name="classic"), project="proj")
    # Marker should be present after first ensure; second ensure updates nothing.
    assert SqlRegistry._catalog_backfill_marker_present(registry.write_engine)
    updated = SqlRegistry._backfill_saved_dataset_catalog_columns(registry.write_engine)
    assert updated == 0

    registry2 = SqlRegistry(config, "proj", None)
    assert registry2._has_catalog_columns is True
    assert SqlRegistry._catalog_backfill_marker_present(registry2.write_engine)
    assert (
        SqlRegistry._backfill_saved_dataset_catalog_columns(registry2.write_engine) == 0
    )


def test_teardown_clears_catalog_side_tables(tmp_path: Path):
    registry = SqlRegistry(
        SqlRegistryConfig(
            registry_type="sql",
            path=f"sqlite:///{tmp_path / 'teardown.db'}",
            schema_mode="auto",
        ),
        "proj",
        None,
    )
    registry.apply_catalog_collection(
        CatalogCollection(namespace="ns1", name="c1", description="d"),
        project="proj",
    )
    registry.apply_saved_dataset(
        _dataset(
            name="a1",
            namespace="ns1",
            collection="c1",
            labels=["gold"],
        ),
        project="proj",
    )
    assert registry.list_catalog_collections("proj")
    assert registry.list_saved_datasets_by_label("proj", "gold")

    registry.teardown()

    assert registry.list_catalog_collections("proj") == []
    assert registry.list_saved_datasets_by_label("proj", "gold") == []
    assert registry._list_saved_datasets("proj") == []


def test_feature_store_teardown_deletes_project_catalog_only(tmp_path: Path):
    """FeatureStore.teardown -> delete_project must clear catalog side tables
    for the torn-down project while preserving another project's catalog.
    """
    shared_registry = SqlRegistryConfig(
        registry_type="sql",
        path=f"sqlite:///{tmp_path / 'shared_catalog_registry.db'}",
        schema_mode="auto",
        cache_ttl_seconds=0,
    )
    gone_store = FeatureStore(
        config=RepoConfig(
            project="gone",
            registry=shared_registry,
            provider="local",
            online_store=SqliteOnlineStoreConfig(path=str(tmp_path / "gone_online.db")),
            entity_key_serialization_version=3,
        )
    )
    kept_store = FeatureStore(
        config=RepoConfig(
            project="kept",
            registry=shared_registry,
            provider="local",
            online_store=SqliteOnlineStoreConfig(path=str(tmp_path / "kept_online.db")),
            entity_key_serialization_version=3,
        )
    )

    # Ensure both projects exist in the shared SQL registry.
    gone_store.registry.apply_project(Project(name="gone"), commit=True)
    kept_store.registry.apply_project(Project(name="kept"), commit=True)

    gone_store.registry.apply_catalog_collection(
        CatalogCollection(
            namespace="ns",
            name="gone-coll",
            description="gone only",
            properties={"owner": "gone"},
        ),
        project="gone",
    )
    gone_store.registry.apply_saved_dataset(
        _dataset(
            name="gone-asset",
            namespace="ns",
            collection="gone-coll",
            labels=["gone-label"],
        ),
        project="gone",
    )
    kept_store.registry.apply_catalog_collection(
        CatalogCollection(
            namespace="ns",
            name="kept-coll",
            description="kept only",
            properties={"owner": "kept"},
        ),
        project="kept",
    )
    kept_store.registry.apply_saved_dataset(
        _dataset(
            name="kept-asset",
            namespace="ns",
            collection="kept-coll",
            labels=["kept-label"],
        ),
        project="kept",
    )

    gone_store.teardown()

    kept_check = FeatureStore(
        config=RepoConfig(
            project="kept",
            registry=shared_registry,
            provider="local",
            online_store=SqliteOnlineStoreConfig(path=str(tmp_path / "kept_online.db")),
            entity_key_serialization_version=3,
        )
    )
    assert [c.name for c in kept_check.registry.list_catalog_collections("kept")] == [
        "kept-coll"
    ]
    assert [
        d.name
        for d in kept_check.registry.list_saved_datasets_by_label("kept", "kept-label")
    ] == ["kept-asset"]

    # Gone project's catalog must not survive for reuse under the same name.
    assert kept_check.registry.list_catalog_collections("gone") == []
    assert kept_check.registry.list_saved_datasets_by_label("gone", "gone-label") == []
    assert kept_check.registry._list_saved_datasets("gone") == []
