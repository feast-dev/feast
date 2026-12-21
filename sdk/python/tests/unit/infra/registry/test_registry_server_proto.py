"""Unit tests for the ``RegistryServer.Proto`` RPC (issue #6558).

The RPC must build the ``RegistryProto`` from individually RBAC-filtered list calls
rather than returning ``proxied_registry.proto()`` directly (which would bypass
permissions). Under ``NoAuthConfig`` filtering is a no-op, so the full registry is
returned; with auth enabled only ``DESCRIBE``-permitted objects are included.
"""

from datetime import datetime, timezone
from types import FunctionType
from typing import cast
from unittest.mock import Mock, patch

import pytest
from google.protobuf.empty_pb2 import Empty

from feast.data_source import DataSource, PushSource
from feast.entity import Entity
from feast.feast_object import FeastObject
from feast.feature_service import FeatureService
from feast.feature_view import FeatureView
from feast.field import Field
from feast.infra.offline_stores.file_source import FileSource, SavedDatasetFileStorage
from feast.infra.registry.base_registry import BaseRegistry
from feast.labeling.label_view import LabelView
from feast.on_demand_feature_view import OnDemandFeatureView
from feast.permissions.action import AuthzedAction
from feast.permissions.permission import Permission
from feast.permissions.policy import RoleBasedPolicy
from feast.permissions.security_manager import SecurityManager
from feast.permissions.user import User
from feast.project import Project
from feast.protos.feast.core.Registry_pb2 import Registry as RegistryProto
from feast.protos.feast.registry import RegistryServer_pb2
from feast.registry_server import RegistryServer
from feast.saved_dataset import SavedDataset
from feast.stream_feature_view import StreamFeatureView
from feast.transformation.python_transformation import PythonTransformation
from feast.types import Int64
from feast.value_type import ValueType

# The registry's authentic metadata, returned by _FakeRegistry.proto(). Proto() must carry these
# through rather than stamping "now" (issue #6558 review feedback).
_REGISTRY_LAST_UPDATED = datetime(2024, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
_REGISTRY_VERSION_ID = "test-version-id"


class _FakeRegistry:
    """Minimal BaseRegistry stand-in exposing only the list_* calls Proto uses."""

    def __init__(self, projects, entities_by_project, data_sources_by_project):
        self._projects = projects
        self._entities = entities_by_project
        self._data_sources = data_sources_by_project

    def proto(self) -> RegistryProto:
        # Source of the authentic last_updated / version_id metadata. Proto() reads only these
        # scalar fields from here (no objects), so RBAC filtering is unaffected.
        proto = RegistryProto()
        proto.version_id = _REGISTRY_VERSION_ID
        proto.last_updated.FromDatetime(_REGISTRY_LAST_UPDATED)
        return proto

    def list_projects(self, allow_cache: bool = False, tags=None):
        return self._projects

    def list_entities(self, project: str, allow_cache: bool = False, tags=None):
        return self._entities.get(project, [])

    def list_data_sources(self, project: str, allow_cache: bool = False, tags=None):
        return self._data_sources.get(project, [])

    # Every other object type is empty for this fixture.
    def _empty(self, *args, **kwargs):
        return []

    list_feature_views = _empty
    list_stream_feature_views = _empty
    list_on_demand_feature_views = _empty
    list_label_views = _empty
    list_feature_services = _empty
    list_saved_datasets = _empty
    list_validation_references = _empty
    list_permissions = _empty


def _entity(name: str) -> Entity:
    return Entity(name=name, value_type=ValueType.STRING)


def _data_source(name: str) -> DataSource:
    return FileSource(name=name, path=f"/tmp/{name}.parquet", timestamp_field="ts")


def _build_server() -> tuple[RegistryServer, _FakeRegistry]:
    registry = _FakeRegistry(
        projects=[Project(name="proj_a"), Project(name="proj_b")],
        entities_by_project={
            "proj_a": [_entity("driver"), _entity("customer")],
            "proj_b": [_entity("merchant")],
        },
        data_sources_by_project={"proj_a": [_data_source("src_a")]},
    )
    return RegistryServer(registry), registry  # type: ignore[arg-type]


def test_proto_returns_full_registry_when_no_auth():
    """NoAuthConfig (no security manager) -> every object across all projects."""
    server, _ = _build_server()

    result = server.Proto(Empty(), context=None)

    assert {p.spec.name for p in result.projects} == {"proj_a", "proj_b"}
    assert {e.spec.name for e in result.entities} == {"driver", "customer", "merchant"}
    assert {d.name for d in result.data_sources} == {"src_a"}
    # last_updated / version_id are carried from the registry's real proto (not stamped "now"),
    # so cache consumers see the registry's authentic freshness metadata.
    assert result.version_id == _REGISTRY_VERSION_ID
    assert result.last_updated.ToDatetime(tzinfo=timezone.utc) == _REGISTRY_LAST_UPDATED


def test_proto_filters_by_describe_permission():
    """With RBAC, only DESCRIBE-permitted objects are included."""
    server, _ = _build_server()

    # Simulate a security manager that permits everything except the "customer"
    # entity, regardless of object type (filters by DESCRIBE).
    def fake_permitted(resources: list[FeastObject], actions):
        return [r for r in resources if getattr(r, "name", None) != "customer"]

    with patch(
        "feast.registry_server.permitted_resources", side_effect=fake_permitted
    ) as mocked:
        result = server.Proto(Empty(), context=None)

    assert mocked.called
    # "customer" is filtered out; everything else survives.
    assert {e.spec.name for e in result.entities} == {"driver", "merchant"}
    assert {p.spec.name for p in result.projects} == {"proj_a", "proj_b"}
    assert {d.name for d in result.data_sources} == {"src_a"}


@pytest.mark.parametrize("project", ["proj_a", "proj_b"])
def test_proto_enforces_permissions_per_project(project: str) -> None:
    projects = ["proj_a", "proj_b"]
    registry = Mock(
        spec=BaseRegistry,
        wraps=_FakeRegistry(
            projects=[Project(name=name) for name in projects],
            entities_by_project={name: [_entity("driver")] for name in projects},
            data_sources_by_project={},
        ),
    )
    permissions = {
        name: Permission(
            name=f"{name}_reader",
            name_patterns=".*",
            actions=[AuthzedAction.DESCRIBE],
            policy=RoleBasedPolicy(roles=[f"{name}_reader"]),
        )
        for name in projects
    }
    registry.list_permissions.side_effect = lambda project: [permissions[project]]
    sm = SecurityManager(project="proj_a", registry=registry)
    sm.set_current_user(User("reader", [f"{project}_reader"]))

    with patch("feast.permissions.security_manager._sm", sm):
        result = RegistryServer(registry).Proto(Empty(), context=None)

    assert {p.spec.name for p in result.projects} == {project}
    assert {(e.spec.project, e.spec.name) for e in result.entities} == {
        (project, "driver")
    }
    assert sm.permissions == [permissions["proj_a"]]


def test_proto_filters_unauthorized_projects_with_unscoped_permissions() -> None:
    projects = ["proj_a", "proj_b"]
    registry = Mock(
        spec=BaseRegistry,
        wraps=_FakeRegistry(
            projects=[Project(name=name) for name in projects],
            entities_by_project={name: [_entity(name)] for name in projects},
            data_sources_by_project={},
        ),
    )
    permissions = {
        name: Permission(
            name=f"{name}_reader",
            actions=[AuthzedAction.DESCRIBE],
            policy=RoleBasedPolicy(roles=[f"{name}_reader"]),
        )
        for name in projects
    }
    registry.list_permissions.side_effect = lambda project: [permissions[project]]
    sm = SecurityManager(project="proj_a", registry=registry)
    sm.set_current_user(User("reader", ["proj_a_reader"]))

    with patch("feast.permissions.security_manager._sm", sm):
        result = RegistryServer(registry).Proto(Empty(), context=None)

    assert {project.spec.name for project in result.projects} == {"proj_a"}
    assert {entity.spec.name for entity in result.entities} == {"proj_a"}


def test_list_projects_enforces_permissions_per_project() -> None:
    projects = ["proj_a", "proj_b"]
    registry = Mock(
        spec=BaseRegistry,
        wraps=_FakeRegistry(
            projects=[Project(name=name) for name in projects],
            entities_by_project={},
            data_sources_by_project={},
        ),
    )
    permissions = {
        name: Permission(
            name=f"{name}_reader",
            actions=[AuthzedAction.DESCRIBE],
            policy=RoleBasedPolicy(roles=[f"{name}_reader"]),
        )
        for name in (*projects, "server")
    }
    registry.list_permissions.side_effect = lambda project: [permissions[project]]
    sm = SecurityManager(project="server", registry=registry)
    sm.set_current_user(User("reader", ["proj_b_reader"]))

    with patch("feast.permissions.security_manager._sm", sm):
        result = RegistryServer(registry).ListProjects(
            RegistryServer_pb2.ListProjectsRequest(), context=None
        )

    assert {project.spec.name for project in result.projects} == {"proj_b"}
    assert sm.permissions == [permissions["server"]]


def test_proto_restores_project_context_on_error() -> None:
    registry = Mock(
        spec=BaseRegistry,
        wraps=_FakeRegistry([Project(name="target")], {}, {}),
    )
    permissions = {
        name: Permission(name=f"{name}_reader")
        for name in ("server", "previous", "target")
    }
    registry.list_permissions.side_effect = lambda project: [permissions[project]]
    sm = SecurityManager(project="server", registry=registry)
    sm.set_current_user(User("reader", []))
    observed_permissions: list[list[Permission]] = []

    def fail_entities_read(project: str) -> list[Entity]:
        observed_permissions.append(sm.permissions)
        raise RuntimeError("registry read failed")

    registry.list_entities.side_effect = fail_entities_read
    token = sm.set_current_project("previous")
    try:
        with patch("feast.permissions.security_manager._sm", sm):
            with pytest.raises(RuntimeError, match="registry read failed"):
                RegistryServer(registry).Proto(Empty(), context=None)

        assert sm.permissions == [permissions["previous"]]
        assert observed_permissions == [[permissions["target"]]]
    finally:
        sm.reset_current_project(token)


def test_proto_empty_registry():
    """No projects -> empty (but valid) RegistryProto, not an error."""
    server = RegistryServer(_FakeRegistry([], {}, {}))  # type: ignore[arg-type]

    result = server.Proto(Empty(), context=None)

    assert len(result.projects) == 0
    assert len(result.entities) == 0


def _feature_view(name: str) -> FeatureView:
    return FeatureView(
        name=name,
        entities=[_entity("driver")],
        schema=[Field(name="f", dtype=Int64)],
        source=_data_source(f"{name}_src"),
    )


def _on_demand_feature_view(name: str, source: FeatureView) -> OnDemandFeatureView:
    return OnDemandFeatureView(
        name=name,
        sources=[source],
        schema=[Field(name="g", dtype=Int64)],
        feature_transformation=PythonTransformation(
            udf=cast(FunctionType, lambda inputs: {"g": [1]}),
            udf_string="lambda inputs: {'g': [1]}",
        ),
        mode="python",
    )


def _stream_feature_view(name: str) -> StreamFeatureView:
    return StreamFeatureView(
        name=name,
        entities=[_entity("driver")],
        schema=[Field(name="f", dtype=Int64)],
        source=PushSource(name=f"{name}_push", batch_source=_data_source(f"{name}_b")),
    )


def test_proto_sets_spec_project_on_every_object_per_project():
    """Same object names in two projects must each come back under their own project."""
    projects = ["proj_a", "proj_b"]
    registry = _FakeRegistry(
        projects=[Project(name=p) for p in projects],
        entities_by_project={p: [_entity("driver")] for p in projects},
        data_sources_by_project={},
    )
    fvs = {p: _feature_view("shared_fv") for p in projects}
    registry.list_feature_views = lambda project, **kw: [fvs[project]]
    registry.list_stream_feature_views = lambda project, **kw: [
        _stream_feature_view("shared_sfv")
    ]
    registry.list_on_demand_feature_views = lambda project, **kw: [
        _on_demand_feature_view("shared_odfv", fvs[project])
    ]
    registry.list_feature_services = lambda project, **kw: [
        FeatureService(name="shared_fs", features=[fvs[project]])
    ]

    result = RegistryServer(registry).Proto(Empty(), context=None)  # type: ignore[arg-type]

    for field in (
        result.entities,
        result.feature_views,
        result.stream_feature_views,
        result.on_demand_feature_views,
        result.feature_services,
    ):
        assert sorted(o.spec.project for o in field) == projects
    # Registry-held objects are untouched: a fresh to_proto() still has no project.
    assert all(fvs[p].to_proto().spec.project == "" for p in projects)


def test_proto_sets_spec_project_on_label_views_saved_datasets_and_permissions():
    """Label views, saved datasets and permissions sharing a name come back per project."""
    projects = ["proj_a", "proj_b"]
    registry = _FakeRegistry([Project(name=p) for p in projects], {}, {})
    registry.list_label_views = lambda project, **kw: [
        LabelView(
            name="shared_lv",
            entities=[_entity("driver")],
            schema=[Field(name="label", dtype=Int64)],
            source=_data_source("shared_lv_src"),
        )
    ]
    registry.list_saved_datasets = lambda project, **kw: [
        SavedDataset(
            name="shared_ds",
            features=["shared_fv:f"],
            join_keys=["driver"],
            storage=SavedDatasetFileStorage(path="/tmp/shared_ds.parquet"),
        )
    ]
    registry.list_permissions = lambda project, **kw: [Permission(name="shared_perm")]

    result = RegistryServer(registry).Proto(Empty(), context=None)  # type: ignore[arg-type]

    for field in (result.label_views, result.saved_datasets, result.permissions):
        assert sorted(o.spec.project for o in field) == projects


def test_proto_keeps_existing_spec_project():
    """A spec.project already present on the built proto is not overwritten."""
    registry = _FakeRegistry([Project(name="proj_a")], {}, {})
    entity = _entity("driver")
    proto = entity.to_proto()
    proto.spec.project = "already_set"
    registry.list_entities = lambda project, **kw: [Mock(to_proto=lambda: proto)]

    result = RegistryServer(registry).Proto(Empty(), context=None)  # type: ignore[arg-type]

    assert [e.spec.project for e in result.entities] == ["already_set"]
