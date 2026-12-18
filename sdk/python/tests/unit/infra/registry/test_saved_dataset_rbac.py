import sys
from types import ModuleType
from unittest.mock import Mock

import pytest

from feast.errors import FeastPermissionError, SavedDatasetNotFound
from feast.infra.offline_stores.file_source import SavedDatasetFileStorage
from feast.permissions.permission import AuthzedAction, Permission
from feast.permissions.policy import RoleBasedPolicy
from feast.permissions.security_manager import (
    SecurityManager,
    no_security_manager,
    set_security_manager,
)
from feast.permissions.user import User
from feast.protos.feast.registry import RegistryServer_pb2
from feast.saved_dataset import SavedDataset


def _stub_module(name: str) -> ModuleType:
    module = ModuleType(name)
    sys.modules[name] = module
    return module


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
            _stub_module(name)


def _dataset(
    name: str,
    *,
    uuid: str = "",
    asset_type: str = "feature_retrieval",
    format: str = "parquet",
    labels: list[str] | None = None,
    tags: dict[str, str] | None = None,
) -> SavedDataset:
    return SavedDataset(
        name=name,
        features=["fv:f1"],
        join_keys=["id"],
        storage=SavedDatasetFileStorage(path=f"s3://datasets/proj/{name}.parquet"),
        uuid=uuid or f"00000000-0000-0000-0000-{name[:12].ljust(12, '0')}",
        asset_type=asset_type,
        format=format,
        labels=labels or [],
        tags=tags or {},
    )


@pytest.fixture
def saved_dataset_permissions():
    return [
        Permission(
            name="sd_reader",
            types=SavedDataset,
            name_patterns="allowed_.*",
            policy=RoleBasedPolicy(roles=["reader"]),
            actions=[AuthzedAction.DESCRIBE, AuthzedAction.READ_OFFLINE],
        ),
        Permission(
            name="sd_writer",
            types=SavedDataset,
            name_patterns="allowed_.*",
            policy=RoleBasedPolicy(roles=["writer"]),
            actions=[
                AuthzedAction.CREATE,
                AuthzedAction.DESCRIBE,
                AuthzedAction.UPDATE,
                AuthzedAction.DELETE,
            ],
        ),
        Permission(
            name="sd_tagged",
            types=SavedDataset,
            required_tags={"team": "ml"},
            policy=RoleBasedPolicy(roles=["tagged-reader"]),
            actions=[AuthzedAction.DESCRIBE],
        ),
    ]


@pytest.fixture
def auth_sm(saved_dataset_permissions):
    registry = Mock()
    registry.list_permissions = Mock(return_value=saved_dataset_permissions)
    registry.list_projects = Mock(return_value=[])
    sm = SecurityManager(project="proj", registry=registry)
    set_security_manager(sm)
    yield sm
    no_security_manager()


def _server(datasets: list[SavedDataset]):
    _install_grpc_addon_stubs()
    from feast.registry_server import RegistryServer

    by_name = {d.name: d for d in datasets}
    by_uuid = {d.uuid: d for d in datasets}

    registry = Mock()
    registry.list_saved_datasets = Mock(
        side_effect=lambda project, allow_cache=False, tags=None, **filters: [
            d
            for d in datasets
            if all(
                filters.get(k) is None or getattr(d, k) == filters.get(k)
                for k in ("namespace", "collection", "asset_type", "format")
            )
        ]
    )
    registry.get_saved_dataset = Mock(
        side_effect=lambda name, project, allow_cache=False: (
            by_name[name]
            if name in by_name
            else (_ for _ in ()).throw(SavedDatasetNotFound(name, project))
        )
    )
    registry.get_saved_dataset_by_uuid = Mock(
        side_effect=lambda asset_uuid, project, allow_cache=False: (
            by_uuid[asset_uuid]
            if asset_uuid in by_uuid
            else (_ for _ in ()).throw(SavedDatasetNotFound(asset_uuid, project))
        )
    )
    registry.list_saved_datasets_by_label = Mock(
        side_effect=lambda project, label, allow_cache=False: [
            d for d in datasets if label in (d.labels or [])
        ]
    )
    registry.apply_saved_dataset = Mock()
    registry.delete_saved_dataset = Mock()
    registry.list_data_sources = Mock(return_value=[])
    registry.list_projects = Mock(return_value=[])
    return RegistryServer(registry=registry), registry


def test_get_by_name_and_uuid_require_describe(auth_sm):
    allowed = _dataset("allowed_ds", uuid="11111111-1111-1111-1111-111111111111")
    denied = _dataset("secret_ds", uuid="22222222-2222-2222-2222-222222222222")
    server, _ = _server([allowed, denied])
    auth_sm.set_current_user(User("alice", ["reader"]))
    auth_sm.set_current_project("proj")

    ok = server.GetSavedDataset(
        RegistryServer_pb2.GetSavedDatasetRequest(name="allowed_ds", project="proj"),
        None,
    )
    assert ok.spec.name == "allowed_ds"

    by_uuid = server.GetSavedDatasetByUuid(
        RegistryServer_pb2.GetSavedDatasetByUuidRequest(
            uuid=allowed.uuid, project="proj"
        ),
        None,
    )
    assert by_uuid.spec.uuid == allowed.uuid

    with pytest.raises(FeastPermissionError):
        server.GetSavedDataset(
            RegistryServer_pb2.GetSavedDatasetRequest(name="secret_ds", project="proj"),
            None,
        )
    with pytest.raises(FeastPermissionError):
        server.GetSavedDatasetByUuid(
            RegistryServer_pb2.GetSavedDatasetByUuidRequest(
                uuid=denied.uuid, project="proj"
            ),
            None,
        )


def test_list_filters_and_by_label_respect_describe(auth_sm):
    allowed = _dataset(
        "allowed_table",
        asset_type="table",
        format="iceberg",
        labels=["gold"],
    )
    secret = _dataset(
        "secret_table",
        asset_type="table",
        format="iceberg",
        labels=["gold"],
    )
    server, _ = _server([allowed, secret])
    auth_sm.set_current_user(User("alice", ["reader"]))
    auth_sm.set_current_project("proj")

    listed = server.ListSavedDatasets(
        RegistryServer_pb2.ListSavedDatasetsRequest(
            project="proj",
            asset_type="table",
            storage_format="iceberg",
        ),
        None,
    )
    assert [d.spec.name for d in listed.saved_datasets] == ["allowed_table"]

    labeled = server.ListSavedDatasetsByLabel(
        RegistryServer_pb2.ListSavedDatasetsByLabelRequest(
            project="proj",
            label="gold",
        ),
        None,
    )
    assert [d.spec.name for d in labeled.saved_datasets] == ["allowed_table"]


def test_apply_and_delete_require_write_actions(auth_sm):
    existing = _dataset("allowed_ds")
    server, registry = _server([existing])
    auth_sm.set_current_project("proj")

    auth_sm.set_current_user(User("reader-only", ["reader"]))
    with pytest.raises(FeastPermissionError):
        server.ApplySavedDataset(
            RegistryServer_pb2.ApplySavedDatasetRequest(
                saved_dataset=_dataset("allowed_new").to_proto(),
                project="proj",
            ),
            None,
        )
    with pytest.raises(FeastPermissionError):
        server.DeleteSavedDataset(
            RegistryServer_pb2.DeleteSavedDatasetRequest(
                name="allowed_ds", project="proj"
            ),
            None,
        )

    auth_sm.set_current_user(User("writer", ["writer"]))
    server.ApplySavedDataset(
        RegistryServer_pb2.ApplySavedDatasetRequest(
            saved_dataset=_dataset("allowed_new").to_proto(),
            project="proj",
        ),
        None,
    )
    registry.apply_saved_dataset.assert_called_once()

    server.DeleteSavedDataset(
        RegistryServer_pb2.DeleteSavedDatasetRequest(name="allowed_ds", project="proj"),
        None,
    )
    registry.delete_saved_dataset.assert_called_once()


def test_get_dataset_data_requires_read_offline(auth_sm):
    allowed = _dataset("allowed_ds")
    server, _ = _server([allowed])
    server.store = Mock()
    server.store.project = "proj"
    server.store.set_current_project = Mock(return_value="token")
    server.store.reset_current_project = Mock()
    server.store.registry = server.proxied_registry
    server.store.retrieve_dataset_data = Mock(
        return_value=__import__("pandas").DataFrame({"id": [1]})
    )

    auth_sm.set_current_user(User("alice", ["reader"]))
    auth_sm.set_current_project("proj")
    response = server.GetDatasetData(
        RegistryServer_pb2.GetDatasetDataRequest(
            name="allowed_ds", project="proj", limit=1
        ),
        None,
    )
    assert response.columns == ["id"]

    auth_sm.set_current_user(User("tagged", ["tagged-reader"]))
    with pytest.raises(FeastPermissionError):
        server.GetDatasetData(
            RegistryServer_pb2.GetDatasetDataRequest(
                name="allowed_ds", project="proj", limit=1
            ),
            None,
        )


def test_dataset_job_status_scoped_to_job_project(auth_sm):
    from feast.dataset_job_manager import DatasetJob, JobStatus, get_dataset_job_manager

    allowed = _dataset("allowed_ds")
    server, _ = _server([allowed])
    job_manager = get_dataset_job_manager()
    job_manager._jobs.clear()
    try:
        job_manager._jobs["job-1"] = DatasetJob(
            job_id="job-1",
            name="allowed_ds",
            project="other-proj",
            status=JobStatus.COMPLETED,
        )
        job_manager._jobs["job-2"] = DatasetJob(
            job_id="job-2",
            name="secret_ds",
            project="proj",
            status=JobStatus.COMPLETED,
        )

        auth_sm.set_current_user(User("alice", ["reader"]))
        auth_sm.set_current_project("proj")

        with pytest.raises(FeastPermissionError):
            server.GetDatasetJobStatus(
                RegistryServer_pb2.GetDatasetJobStatusRequest(job_id="job-2"),
                None,
            )

        ok = server.GetDatasetJobStatus(
            RegistryServer_pb2.GetDatasetJobStatusRequest(job_id="job-1"),
            None,
        )
        assert ok.dataset_name == "allowed_ds"
        assert ok.project == "other-proj"

        listed = server.ListDatasetJobs(
            RegistryServer_pb2.ListDatasetJobsRequest(project=""),
            None,
        )
        assert [j.job_id for j in listed.jobs] == ["job-1"]
    finally:
        job_manager._jobs.clear()
