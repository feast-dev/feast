"""Unit tests for ``spec.project`` on the typed registry ``Get*``/``List*`` RPCs.

``RegistryServer.Proto`` fills ``spec.project`` because Python objects never set it
(#7330). The typed RPCs build their protos the same way, from ``to_proto()`` on the
objects the registry returns, so they must fill it from the requested project too.
"""

from pathlib import Path
from unittest.mock import Mock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from google.protobuf.empty_pb2 import Empty

from feast.api.registry.rest.saved_datasets import get_saved_dataset_router
from feast.data_source import PushSource
from feast.entity import Entity
from feast.feature_service import FeatureService
from feast.feature_view import FeatureView
from feast.field import Field
from feast.infra.offline_stores.file_source import FileSource, SavedDatasetFileStorage
from feast.infra.registry.registry import Registry
from feast.labeling.label_view import LabelView
from feast.on_demand_feature_view import OnDemandFeatureView
from feast.permissions.permission import Permission
from feast.project import Project
from feast.protos.feast.core.Registry_pb2 import Registry as RegistryProto
from feast.protos.feast.registry import RegistryServer_pb2
from feast.registry_server import RegistryServer
from feast.repo_config import RegistryConfig
from feast.saved_dataset import SavedDataset
from feast.stream_feature_view import StreamFeatureView
from feast.transformation.python_transformation import PythonTransformation
from feast.types import Int64
from feast.value_type import ValueType

PROJECT = "proj_a"

# Object type -> field of the List<type>s RPC response that holds the protos.
_LIST_FIELDS = {
    "Entity": "entities",
    "FeatureView": "feature_views",
    "StreamFeatureView": "stream_feature_views",
    "OnDemandFeatureView": "on_demand_feature_views",
    "LabelView": "label_views",
    "FeatureService": "feature_services",
    "SavedDataset": "saved_datasets",
    "Permission": "permissions",
}

# Feature view type -> member of the AnyFeatureView oneof that carries it.
_INNER_FIELD = {
    "FeatureView": "feature_view",
    "StreamFeatureView": "stream_feature_view",
    "OnDemandFeatureView": "on_demand_feature_view",
    "LabelView": "label_view",
}


def _entity(name: str) -> Entity:
    return Entity(name=name, value_type=ValueType.STRING)


def _source(name: str) -> FileSource:
    return FileSource(name=name, path=f"/tmp/{name}.parquet", timestamp_field="ts")


def _objects() -> dict:
    fv = FeatureView(
        name="fv",
        entities=[_entity("driver")],
        schema=[Field(name="f", dtype=Int64)],
        source=_source("fv_src"),
    )
    return {
        "Entity": _entity("driver"),
        "FeatureView": fv,
        "StreamFeatureView": StreamFeatureView(
            name="sfv",
            entities=[_entity("driver")],
            schema=[Field(name="f", dtype=Int64)],
            source=PushSource(name="sfv_push", batch_source=_source("sfv_batch")),
        ),
        "OnDemandFeatureView": OnDemandFeatureView(
            name="odfv",
            sources=[fv],
            schema=[Field(name="g", dtype=Int64)],
            feature_transformation=PythonTransformation(
                udf=lambda inputs: {"g": [1]}, udf_string="lambda inputs: {'g': [1]}"
            ),
            mode="python",
        ),
        "LabelView": LabelView(
            name="lv",
            entities=[_entity("driver")],
            schema=[Field(name="label", dtype=Int64)],
            source=_source("lv_src"),
        ),
        "FeatureService": FeatureService(name="fs", features=[fv]),
        "SavedDataset": SavedDataset(
            name="ds",
            features=["fv:f"],
            join_keys=["driver"],
            storage=SavedDatasetFileStorage(path="/tmp/ds.parquet"),
        ),
        "Permission": Permission(name="perm"),
    }


class _FakeRegistry:
    """BaseRegistry stand-in: returns one stored object per requested project."""

    def __init__(self, objects: dict):
        self._objects = objects
        # Projects each get_*/list_* call was asked for, in call order.
        self.requested_projects: list = []
        # Feature view type returned by get_any_feature_view / list_all_feature_views.
        self.any_kind = "FeatureView"

    def _get(self, kind, project):
        self.requested_projects.append(project)
        return self._objects[kind]

    def _list(self, kind, project, **kwargs):
        return [self._get(kind, project)]

    def proto(self):
        return RegistryProto()

    def list_projects(self, allow_cache=False, tags=None):
        return [Project(name=PROJECT)]

    def list_data_sources(self, project, allow_cache=False, tags=None):
        return []

    def list_validation_references(self, project, allow_cache=False, tags=None):
        return []

    def get_entity(self, name, project, allow_cache=False):
        return self._get("Entity", project)

    def list_entities(self, project, allow_cache=False, tags=None):
        return self._list("Entity", project)

    def get_feature_view(self, name, project, allow_cache=False):
        return self._get("FeatureView", project)

    def list_feature_views(self, project, allow_cache=False, tags=None, **kwargs):
        return self._list("FeatureView", project)

    def get_stream_feature_view(self, name, project, allow_cache=False):
        return self._get("StreamFeatureView", project)

    def list_stream_feature_views(self, project, allow_cache=False, tags=None, **kw):
        return self._list("StreamFeatureView", project)

    def get_on_demand_feature_view(self, name, project, allow_cache=False):
        return self._get("OnDemandFeatureView", project)

    def list_on_demand_feature_views(self, project, allow_cache=False, tags=None, **kw):
        return self._list("OnDemandFeatureView", project)

    def get_label_view(self, name, project, allow_cache=False):
        return self._get("LabelView", project)

    def list_label_views(self, project, allow_cache=False, tags=None):
        return self._list("LabelView", project)

    def get_feature_service(self, name, project, allow_cache=False):
        return self._get("FeatureService", project)

    def list_feature_services(self, project, allow_cache=False, tags=None):
        return self._list("FeatureService", project)

    def get_saved_dataset(self, name, project, allow_cache=False):
        return self._get("SavedDataset", project)

    def list_saved_datasets(self, project, allow_cache=False, tags=None, **kwargs):
        return self._list("SavedDataset", project)

    def get_permission(self, name, project, allow_cache=False):
        return self._get("Permission", project)

    def list_permissions(self, project, allow_cache=False, tags=None):
        return self._list("Permission", project)

    def get_any_feature_view(self, name, project, allow_cache=False):
        return self._get(self.any_kind, project)

    def list_all_feature_views(self, project, allow_cache=False, tags=None, **kw):
        return self._list(self.any_kind, project)


def _server(objects=None):
    registry = _FakeRegistry(objects if objects is not None else _objects())
    return RegistryServer(registry), registry  # type: ignore[arg-type]


def _get_request(kind: str):
    return getattr(RegistryServer_pb2, f"Get{kind}Request")(name="x", project=PROJECT)


@pytest.mark.parametrize("kind", sorted(_LIST_FIELDS))
def test_get_rpcs_set_spec_project_from_request(kind):
    server, registry = _server()

    response = getattr(server, f"Get{kind}")(_get_request(kind), context=None)

    assert response.spec.project == PROJECT
    assert registry.requested_projects == [PROJECT]
    # The registry-held object is untouched: a fresh to_proto() still has no project.
    assert registry._objects[kind].to_proto().spec.project == ""


@pytest.mark.parametrize("kind", sorted(_LIST_FIELDS))
def test_list_rpcs_set_spec_project_from_request(kind):
    server, registry = _server()
    list_rpc = "ListEntities" if kind == "Entity" else f"List{kind}s"
    request = getattr(RegistryServer_pb2, f"{list_rpc}Request")(project=PROJECT)

    response = getattr(server, list_rpc)(request, context=None)

    assert [o.spec.project for o in getattr(response, _LIST_FIELDS[kind])] == [PROJECT]
    assert registry.requested_projects == [PROJECT]
    assert registry._objects[kind].to_proto().spec.project == ""


@pytest.mark.parametrize("kind", sorted(_INNER_FIELD))
def test_get_any_feature_view_sets_spec_project_on_the_typed_proto(kind):
    server, registry = _server()
    registry.any_kind = kind

    wrapper = server.GetAnyFeatureView(
        RegistryServer_pb2.GetAnyFeatureViewRequest(name="x", project=PROJECT),
        context=None,
    ).any_feature_view

    assert wrapper.WhichOneof("any_feature_view") == _INNER_FIELD[kind]
    assert getattr(wrapper, _INNER_FIELD[kind]).spec.project == PROJECT


@pytest.mark.parametrize(
    "kind", ["FeatureView", "StreamFeatureView", "OnDemandFeatureView"]
)
def test_list_all_feature_views_sets_spec_project_on_the_typed_proto(kind):
    server, registry = _server()
    registry.any_kind = kind

    wrappers = server.ListAllFeatureViews(
        RegistryServer_pb2.ListAllFeatureViewsRequest(project=PROJECT),
        context=None,
    ).feature_views

    assert len(wrappers) == 1
    assert wrappers[0].WhichOneof("any_feature_view") == _INNER_FIELD[kind]
    assert getattr(wrappers[0], _INNER_FIELD[kind]).spec.project == PROJECT


@pytest.mark.parametrize("kind", sorted(_LIST_FIELDS))
def test_get_rpc_keeps_an_existing_spec_project(kind):
    """A proto that already carries a project is not overwritten."""
    proto = _objects()[kind].to_proto()
    proto.spec.project = "already_set"
    server, registry = _server({})
    getter = "get_" + "".join(
        c if c.islower() else "_" + c.lower() for c in kind
    ).strip("_")
    setattr(registry, getter, lambda *args, **kwargs: Mock(to_proto=lambda: proto))

    response = getattr(server, f"Get{kind}")(_get_request(kind), context=None)

    assert response.spec.project == "already_set"


def test_proto_rpc_still_sets_spec_project_with_the_shared_helper():
    """Proto() uses the same helper as the typed RPCs and keeps its behaviour."""
    server, _ = _server()

    result = server.Proto(Empty(), context=None)

    for field in (
        result.entities,
        result.feature_views,
        result.feature_services,
        result.permissions,
    ):
        assert [o.spec.project for o in field] == [PROJECT]


_DATASET_UUID = "11111111-1111-4111-8111-111111111111"


@pytest.mark.parametrize(
    "path, params, is_list, expected_names",
    [
        ("/saved_datasets/customers", {}, False, ["customers"]),
        (f"/saved_datasets/by_uuid/{_DATASET_UUID}", {}, False, ["customers"]),
        ("/saved_datasets", {"format": "parquet"}, True, ["customers"]),
        ("/saved_datasets/by_label/gold", {}, True, ["customers"]),
        ("/saved_datasets/by_label/missing", {}, True, []),
    ],
    ids=["name", "uuid", "list", "label", "unmatched-label"],
)
def test_saved_dataset_rest_responses_include_project(
    tmp_path: Path,
    path: str,
    params: dict[str, str],
    is_list: bool,
    expected_names: list[str],
) -> None:
    registry = Registry(
        PROJECT, RegistryConfig(path=str(tmp_path / "registry.pb")), tmp_path
    )
    dataset = SavedDataset(
        name="customers",
        features=["fv:f"],
        join_keys=["driver"],
        storage=SavedDatasetFileStorage(path=str(tmp_path / "customers.parquet")),
        uuid=_DATASET_UUID,
        format="parquet",
        labels=["gold"],
    )
    registry.apply_saved_dataset(dataset, project=PROJECT, commit=True)
    app = FastAPI()
    app.include_router(get_saved_dataset_router(RegistryServer(registry)))
    with TestClient(app) as client:
        response = client.get(path, params={"project": PROJECT, **params})

    assert response.status_code == 200, response.text
    payload = response.json()
    rows = payload["savedDatasets"] if is_list else [payload]
    assert [row["spec"]["name"] for row in rows] == expected_names
    assert [row["spec"].get("project", "") for row in rows] == [
        PROJECT for _ in expected_names
    ]
