"""SavedDataset catalog filters on remote client + registry server RPCs."""

import sys
from types import ModuleType
from unittest.mock import Mock, patch

from feast.infra.offline_stores.file_source import SavedDatasetFileStorage
from feast.infra.registry.remote import RemoteRegistry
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
    asset_type: str = "",
    format: str = "",
    labels: list[str] | None = None,
) -> SavedDataset:
    return SavedDataset(
        name=name,
        features=["fv:f1"],
        join_keys=["id"],
        storage=SavedDatasetFileStorage(path=f"file:///tmp/{name}.parquet"),
        uuid=uuid,
        asset_type=asset_type,
        format=format,
        labels=labels or [],
    )


class _FakeRegistry:
    def __init__(self, datasets: list[SavedDataset]):
        self._datasets = datasets

    def list_saved_datasets(self, project, allow_cache=False, tags=None, **filters):
        results = list(self._datasets)
        for key in ("namespace", "collection", "asset_type", "format"):
            value = filters.get(key)
            if value is not None:
                results = [d for d in results if getattr(d, key) == value]
        return results

    def get_saved_dataset_by_uuid(self, asset_uuid, project, allow_cache=False):
        for dataset in self._datasets:
            if dataset.uuid == asset_uuid:
                return dataset
        raise KeyError(asset_uuid)

    def list_saved_datasets_by_label(self, project, label, allow_cache=False):
        return [d for d in self._datasets if label in (d.labels or [])]


def test_remote_list_request_includes_storage_format():
    stub = Mock()
    stub.ListSavedDatasets.return_value = RegistryServer_pb2.ListSavedDatasetsResponse()
    registry = RemoteRegistry.__new__(RemoteRegistry)
    registry.stub = stub

    registry.list_saved_datasets(
        project="proj",
        asset_type="table",
        format="delta",
    )

    request = stub.ListSavedDatasets.call_args.args[0]
    assert request.asset_type == "table"
    assert request.storage_format == "delta"


def test_remote_list_client_filters_when_server_ignores_catalog_fields():
    """Older registry servers ignore asset_type/storage_format; client must filter."""
    mixed = RegistryServer_pb2.ListSavedDatasetsResponse(
        saved_datasets=[
            _dataset("iceberg_table", asset_type="table", format="iceberg").to_proto(),
            _dataset(
                "parquet_retrieval",
                asset_type="feature_retrieval",
                format="parquet",
            ).to_proto(),
            _dataset("delta_table", asset_type="table", format="delta").to_proto(),
        ]
    )
    stub = Mock()
    stub.ListSavedDatasets.return_value = mixed
    registry = RemoteRegistry.__new__(RemoteRegistry)
    registry.stub = stub

    iceberg = registry.list_saved_datasets(
        project="proj", asset_type="table", format="iceberg"
    )
    assert [d.name for d in iceberg] == ["iceberg_table"]

    tables = registry.list_saved_datasets(project="proj", asset_type="table")
    assert [d.name for d in tables] == ["iceberg_table", "delta_table"]

    parquet = registry.list_saved_datasets(project="proj", format="parquet")
    assert [d.name for d in parquet] == ["parquet_retrieval"]

    request = stub.ListSavedDatasets.call_args_list[0].args[0]
    assert request.asset_type == "table"
    assert request.storage_format == "iceberg"


def test_remote_get_by_uuid_and_list_by_label_requests():
    stub = Mock()
    stub.GetSavedDatasetByUuid.return_value = _dataset(
        "customers", uuid="11111111-1111-1111-1111-111111111111"
    ).to_proto()
    stub.ListSavedDatasetsByLabel.return_value = (
        RegistryServer_pb2.ListSavedDatasetsResponse(
            saved_datasets=[_dataset("gold_ds", labels=["gold"]).to_proto()]
        )
    )
    registry = RemoteRegistry.__new__(RemoteRegistry)
    registry.stub = stub

    got = registry.get_saved_dataset_by_uuid(
        "11111111-1111-1111-1111-111111111111", "proj"
    )
    assert got.name == "customers"
    assert stub.GetSavedDatasetByUuid.call_args.args[0].uuid == (
        "11111111-1111-1111-1111-111111111111"
    )

    labeled = registry.list_saved_datasets_by_label("proj", "gold")
    assert [d.name for d in labeled] == ["gold_ds"]
    assert stub.ListSavedDatasetsByLabel.call_args.args[0].label == "gold"


def test_list_saved_datasets_passes_asset_type_and_format_filters():
    _install_grpc_addon_stubs()
    from feast.registry_server import RegistryServer

    table = _dataset("customers", asset_type="table", format="iceberg")
    retrieval = _dataset("training", asset_type="feature_retrieval", format="parquet")
    server = RegistryServer(_FakeRegistry([table, retrieval]))  # type: ignore[arg-type]

    with patch(
        "feast.registry_server.permitted_resources",
        side_effect=lambda resources, actions: resources,
    ):
        response = server.ListSavedDatasets(
            RegistryServer_pb2.ListSavedDatasetsRequest(
                project="proj",
                asset_type="table",
                storage_format="iceberg",
            ),
            context=None,
        )

    assert [d.spec.name for d in response.saved_datasets] == ["customers"]


def test_get_saved_dataset_by_uuid_and_list_by_label_rpcs():
    _install_grpc_addon_stubs()
    from feast.registry_server import RegistryServer

    ds = _dataset(
        "customers",
        uuid="11111111-1111-1111-1111-111111111111",
        asset_type="table",
        labels=["gold"],
    )
    server = RegistryServer(_FakeRegistry([ds]))  # type: ignore[arg-type]

    with patch(
        "feast.registry_server.assert_permissions",
        side_effect=lambda resource, actions: resource,
    ):
        response = server.GetSavedDatasetByUuid(
            RegistryServer_pb2.GetSavedDatasetByUuidRequest(
                uuid=ds.uuid,
                project="proj",
            ),
            context=None,
        )
    assert response.spec.name == "customers"
    assert response.spec.uuid == ds.uuid

    with patch(
        "feast.registry_server.permitted_resources",
        side_effect=lambda resources, actions: resources,
    ):
        labeled = server.ListSavedDatasetsByLabel(
            RegistryServer_pb2.ListSavedDatasetsByLabelRequest(
                project="proj",
                label="gold",
            ),
            context=None,
        )
    assert [d.spec.name for d in labeled.saved_datasets] == ["customers"]
