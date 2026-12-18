import os
import sys
from datetime import datetime, timedelta
from pathlib import Path
from types import ModuleType

import pandas as pd
import pytest

from feast import Entity, FeatureStore, FeatureView, Field, FileSource
from feast.infra.offline_stores.bigquery_source import BigQuerySource
from feast.infra.offline_stores.file_source import SavedDatasetFileStorage
from feast.project import Project
from feast.repo_config import RepoConfig
from feast.saved_dataset import SavedDataset
from feast.types import Float32

PROJECT = "dest_confinement"
OTHER_PROJECT = "other_team"


def _install_grpc_addon_stubs() -> None:
    for name in (
        "grpc_health",
        "grpc_health.v1",
        "grpc_health.v1.health",
        "grpc_health.v1.health_pb2",
        "grpc_health.v1.health_pb2_grpc",
        "grpc_reflection",
        "grpc_reflection.v1alpha",
        "grpc_reflection.v1alpha.reflection",
        "grpc_reflection.v1alpha.reflection_pb2",
    ):
        if name not in sys.modules:
            sys.modules[name] = ModuleType(name)


def _registry_server_cls():
    _install_grpc_addon_stubs()
    from feast.registry_server import RegistryServer

    return RegistryServer


@pytest.fixture
def registry_server(tmp_path, monkeypatch):
    RegistryServer = _registry_server_cls()
    monkeypatch.setattr("feast.registry_server.is_auth_necessary", lambda sm: True)

    data_dir = tmp_path / "repo"
    project_data = data_dir / PROJECT / "data"
    project_data.mkdir(parents=True)

    pd.DataFrame(
        {
            "driver_id": [1001, 1002],
            "event_timestamp": [datetime(2024, 1, 1), datetime(2024, 1, 2)],
            "conv_rate": [0.1, 0.2],
        }
    ).to_parquet(str(project_data / "driver_stats.parquet"))

    store = FeatureStore(
        config=RepoConfig(
            project=PROJECT,
            registry=str(data_dir / "registry.db"),
            provider="local",
            repo_path=str(data_dir),
            entity_key_serialization_version=3,
        )
    )

    driver = Entity(name="driver", join_keys=["driver_id"])
    file_source = FileSource(
        name="driver_stats_source",
        path=f"{PROJECT}/data/driver_stats.parquet",
        timestamp_field="event_timestamp",
    )
    bq_source = BigQuerySource(
        name="driver_stats_bq",
        table="my-project.ds.driver_stats",
        timestamp_field="event_timestamp",
    )
    fv = FeatureView(
        name="driver_stats",
        entities=[driver],
        ttl=timedelta(days=1),
        schema=[Field(name="conv_rate", dtype=Float32)],
        source=file_source,
    )
    store.apply([driver, file_source, bq_source, fv])

    return RegistryServer(store.registry, store=store), str(data_dir)


def _validate(rs, storage_type, path, dataset_name=None, project=PROJECT):
    return rs._validate_saved_dataset_destination(
        storage_type=storage_type,
        storage_path=path,
        project=project,
        dataset_name=dataset_name,
    )


def test_in_project_prefix_path_is_allowed(registry_server):
    rs, repo = registry_server
    resolved = _validate(rs, "file", f"{PROJECT}/data/my_dataset.parquet")
    assert os.path.realpath(resolved).startswith(
        os.path.realpath(os.path.join(repo, PROJECT))
    )
    assert resolved.endswith("my_dataset.parquet")


def test_repo_path_outside_project_prefix_is_rejected(registry_server):
    rs, _ = registry_server
    with pytest.raises(ValueError, match="project storage prefix"):
        _validate(rs, "file", "data/shared.parquet")


def test_absolute_escape_is_rejected(registry_server):
    rs, _ = registry_server
    with pytest.raises(ValueError):
        _validate(rs, "file", "/etc/written-by-attacker.parquet")


def test_parent_traversal_is_rejected(registry_server):
    rs, _ = registry_server
    with pytest.raises(ValueError):
        _validate(rs, "file", f"{PROJECT}/../../etc/x.parquet")


def test_overwriting_registered_file_source_is_rejected(registry_server):
    rs, _ = registry_server
    with pytest.raises(ValueError):
        _validate(rs, "file", f"{PROJECT}/data/driver_stats.parquet")


def test_overwriting_registered_table_source_is_rejected(registry_server):
    rs, _ = registry_server
    with pytest.raises(ValueError):
        _validate(rs, "bigquery", "my-project.ds.driver_stats")


def test_new_table_is_allowed(registry_server):
    rs, _ = registry_server
    assert _validate(rs, "bigquery", "my-project.ds.new_dataset") == (
        "my-project.ds.new_dataset"
    )


def test_no_auth_keeps_raw_path(tmp_path, monkeypatch):
    RegistryServer = _registry_server_cls()
    monkeypatch.setattr("feast.registry_server.is_auth_necessary", lambda sm: False)
    data_dir = tmp_path / "repo"
    data_dir.mkdir()
    store = FeatureStore(
        config=RepoConfig(
            project=PROJECT,
            registry=str(data_dir / "registry.db"),
            provider="local",
            repo_path=str(data_dir),
            entity_key_serialization_version=3,
        )
    )
    rs = RegistryServer(store.registry, store=store)
    assert _validate(rs, "file", "/tmp/anywhere.parquet") == "/tmp/anywhere.parquet"


def test_file_at_uri_escape_is_rejected(registry_server):
    rs, _ = registry_server
    with pytest.raises(ValueError):
        _validate(rs, "file", "file://@/etc/written-by-attacker.parquet")


def test_file_uri_inside_project_prefix_is_allowed(registry_server):
    rs, repo = registry_server
    target = Path(repo) / PROJECT / "data" / "out.parquet"
    resolved = _validate(rs, "file", target.as_uri())
    assert os.path.realpath(resolved).startswith(
        os.path.realpath(os.path.join(repo, PROJECT))
    )


def test_http_storage_path_is_rejected(registry_server):
    rs, _ = registry_server
    with pytest.raises(ValueError, match="http"):
        _validate(rs, "file", "http://127.0.0.1:18091/x.parquet")


def test_unsupported_scheme_is_rejected(registry_server):
    rs, _ = registry_server
    with pytest.raises(ValueError, match="Unsupported"):
        _validate(rs, "file", "ftp://example/x.parquet")


def test_s3_destination_requires_project_prefix(registry_server):
    rs, _ = registry_server
    with pytest.raises(ValueError, match="project prefix"):
        _validate(rs, "file", "s3://bucket/datasets/out.parquet")
    assert _validate(rs, "file", f"s3://bucket/{PROJECT}/out.parquet") == (
        f"s3://bucket/{PROJECT}/out.parquet"
    )


def test_entity_source_http_is_rejected(registry_server):
    rs, _ = registry_server
    with pytest.raises(ValueError, match="http"):
        rs._validate_entity_source_path(
            "http://127.0.0.1:18091/entity.parquet", PROJECT
        )


def test_entity_source_outside_repo_is_rejected(registry_server):
    rs, _ = registry_server
    with pytest.raises(ValueError):
        rs._validate_entity_source_path("/etc/passwd.parquet", PROJECT)


def test_entity_source_in_project_prefix_is_allowed(registry_server):
    rs, repo = registry_server
    resolved = rs._validate_entity_source_path(
        f"{PROJECT}/data/entities.parquet", PROJECT
    )
    assert os.path.realpath(resolved).startswith(
        os.path.realpath(os.path.join(repo, PROJECT))
    )


def test_entity_source_registered_data_source_allowed(registry_server):
    rs, repo = registry_server
    resolved = rs._validate_entity_source_path(
        f"{PROJECT}/data/driver_stats.parquet", PROJECT
    )
    assert os.path.realpath(resolved) == os.path.realpath(
        os.path.join(repo, PROJECT, "data/driver_stats.parquet")
    )


def test_saved_dataset_storage_rejects_outside_repo(registry_server):
    rs, _ = registry_server
    ds = SavedDataset(
        name="escaped",
        features=[],
        join_keys=[],
        storage=SavedDatasetFileStorage(path="/tmp/outside.parquet"),
    )
    with pytest.raises(ValueError):
        rs._validate_saved_dataset_storage(ds, PROJECT)


def test_storage_path_owned_by_other_saved_dataset_is_rejected(registry_server):
    rs, repo = registry_server
    existing = SavedDataset(
        name="team_training_set",
        features=["driver_stats:conv_rate"],
        join_keys=["driver_id"],
        storage=SavedDatasetFileStorage(
            path=f"{PROJECT}/data/team_training_set.parquet"
        ),
    )
    rs.store.registry.apply_saved_dataset(existing, PROJECT)

    with pytest.raises(ValueError, match="already used by saved dataset"):
        _validate(
            rs,
            "file",
            f"{PROJECT}/data/team_training_set.parquet",
            dataset_name="scratch",
        )


def test_storage_path_same_saved_dataset_is_allowed(registry_server):
    rs, _ = registry_server
    existing = SavedDataset(
        name="team_training_set",
        features=["driver_stats:conv_rate"],
        join_keys=["driver_id"],
        storage=SavedDatasetFileStorage(
            path=f"{PROJECT}/data/team_training_set.parquet"
        ),
    )
    rs.store.registry.apply_saved_dataset(existing, PROJECT)

    resolved = _validate(
        rs,
        "file",
        f"{PROJECT}/data/team_training_set.parquet",
        dataset_name="team_training_set",
    )
    assert resolved.endswith("team_training_set.parquet")


def test_cross_project_table_collision_is_rejected(registry_server):
    from feast.infra.offline_stores.bigquery_source import (
        SavedDatasetBigQueryStorage,
    )

    rs, _ = registry_server
    rs.store.registry.apply_project(Project(name=OTHER_PROJECT), commit=True)
    existing = SavedDataset(
        name="shared_bq",
        features=[],
        join_keys=[],
        storage=SavedDatasetBigQueryStorage(table="my-project.ds.shared_table"),
    )
    rs.store.registry.apply_saved_dataset(existing, OTHER_PROJECT)

    with pytest.raises(ValueError, match="already used by saved dataset"):
        _validate(
            rs,
            "bigquery",
            "my-project.ds.shared_table",
            dataset_name="attacker",
            project=PROJECT,
        )


def test_other_project_prefix_is_rejected_for_local_writes(registry_server):
    rs, repo = registry_server
    (Path(repo) / OTHER_PROJECT / "data").mkdir(parents=True, exist_ok=True)
    with pytest.raises(ValueError, match="project storage prefix"):
        _validate(rs, "file", f"{OTHER_PROJECT}/data/steal.parquet")

    with pytest.raises(ValueError, match="project prefix"):
        _validate(rs, "file", f"s3://bucket/{OTHER_PROJECT}/steal.parquet")
