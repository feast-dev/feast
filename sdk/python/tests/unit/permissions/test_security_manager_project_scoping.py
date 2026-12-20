"""Project-scoping tests for the security manager.

A client scopes authorization to a request's project. A project that defines no
permissions of its own must not become an open door: it falls back to the
server project's permissions, and an empty permission set grants full access
only when the registry defines no permissions anywhere.
"""

from unittest.mock import MagicMock, Mock

import pytest

from feast import FeatureView
from feast.data_source import DataSource
from feast.errors import (
    FeastPermissionError,
    FeastProjectPermissionsNotConfiguredError,
)
from feast.infra.registry.base_registry import BaseRegistry
from feast.permissions.action import AuthzedAction
from feast.permissions.permission import Permission
from feast.permissions.policy import RoleBasedPolicy
from feast.permissions.security_manager import SecurityManager
from feast.permissions.user import User
from feast.project import Project

SERVER_PROJECT = "server"
NEW_PROJECT = "brand_new"


def _feature_view(name: str = "fv") -> FeatureView:
    source = MagicMock(spec=DataSource)
    source.created_timestamp_column = None
    source.timestamp_field = None
    source.date_partition_column = None
    return FeatureView(name=name, source=source, tags={})


def _admin_create_permission() -> Permission:
    return Permission(
        name="admin",
        types=FeatureView,
        policy=RoleBasedPolicy(roles=["admin"]),
        actions=[AuthzedAction.CREATE],
    )


def _security_manager(permissions_by_project: dict) -> SecurityManager:
    registry = Mock(spec=BaseRegistry)
    registry.list_permissions = Mock(
        side_effect=lambda project, **kwargs: list(
            permissions_by_project.get(project, [])
        )
    )
    registry.list_projects = Mock(
        side_effect=lambda **kwargs: [
            Project(name=name) for name in permissions_by_project
        ]
    )
    return SecurityManager(project=SERVER_PROJECT, registry=registry)


def _assert_create(sm: SecurityManager, user: User, project: str):
    token = sm.set_current_project(project)
    sm.set_current_user(user)
    try:
        return sm.assert_permissions(
            resources=[_feature_view()], actions=[AuthzedAction.CREATE]
        )
    finally:
        sm.reset_current_project(token)


def test_new_project_inherits_server_permissions_and_denies_unauthorized_create():
    # Server project restricts CREATE to admins; the new project defines nothing.
    sm = _security_manager({SERVER_PROJECT: [_admin_create_permission()]})
    with pytest.raises(FeastPermissionError):
        _assert_create(sm, User("reader", ["reader"]), NEW_PROJECT)


def test_new_project_inherits_server_permissions_and_allows_authorized_create():
    sm = _security_manager({SERVER_PROJECT: [_admin_create_permission()]})
    result = _assert_create(sm, User("admin", ["admin"]), NEW_PROJECT)
    assert len(result) == 1


def test_registry_without_any_permissions_allows_authenticated_user():
    # No project defines permissions: unconfigured registry stays open.
    sm = _security_manager({SERVER_PROJECT: [], "p1": []})
    result = _assert_create(sm, User("anyone", []), NEW_PROJECT)
    assert len(result) == 1


def test_denied_when_permissions_defined_only_in_another_project():
    # Permissions exist (in "other"); a project with none must not fall open.
    sm = _security_manager(
        {SERVER_PROJECT: [], "other": [_admin_create_permission()], NEW_PROJECT: []}
    )
    # Distinct error so clients can tell "configure permissions for this
    # project" apart from an ordinary role denial.
    with pytest.raises(FeastProjectPermissionsNotConfiguredError) as exc_info:
        _assert_create(sm, User("anyone", []), NEW_PROJECT)
    assert isinstance(exc_info.value, FeastPermissionError)
    assert exc_info.value.error_code == "PROJECT_PERMISSIONS_NOT_CONFIGURED"


def test_unauthenticated_request_is_denied_without_probing_registry_state():
    # No current user is set -> unauthenticated (empty username). The request is
    # denied regardless, and must not trigger the uncached registry-wide probe.
    sm = _security_manager({SERVER_PROJECT: [], "other": [_admin_create_permission()]})
    with pytest.raises(FeastPermissionError):
        sm.assert_permissions(
            resources=[_feature_view()], actions=[AuthzedAction.CREATE]
        )
    sm._registry.list_projects.assert_not_called()


def test_stale_empty_cache_does_not_disable_enforcement(tmp_path):
    """A SQL registry whose cache was warmed empty must not be treated as
    "RBAC disabled" after another client applies the first permission.

    The per-project reads in ``SecurityManager.permissions`` already bypass the
    cache, but the registry-wide check must be authoritative too — otherwise a
    stale, empty cached snapshot (a zero TTL never expires, and a failed refresh
    is swallowed) would grant full access and reopen the bypass. Regression for
    ``_registry_defines_permissions`` reading with ``allow_cache=True``.
    """
    from feast.infra.registry.sql import SqlRegistry, SqlRegistryConfig

    url = f"sqlite:///{tmp_path / 'registry.db'}"

    def make_registry() -> SqlRegistry:
        return SqlRegistry(
            SqlRegistryConfig(
                registry_type="sql",
                path=url,
                cache_ttl_seconds=0,  # never expires: a warmed snapshot stays stale
                cache_mode="sync",
                purge_feast_metadata=False,
            ),
            SERVER_PROJECT,
            None,
        )

    server_registry = make_registry()
    other_registry = make_registry()
    try:
        # The server project exists but defines no permissions yet.
        server_registry.apply_project(Project(name=SERVER_PROJECT), commit=True)
        # Warm the server's cache while the whole registry has no permissions.
        server_registry.refresh()
        assert server_registry.list_permissions(SERVER_PROJECT, allow_cache=True) == []

        # A second client applies the first permission (in another project) and
        # creates the empty project the caller will target.
        other_registry.apply_project(Project(name="other"), commit=True)
        other_registry.apply_permission(
            _admin_create_permission(), project="other", commit=True
        )
        other_registry.apply_project(Project(name=NEW_PROJECT), commit=True)

        sm = SecurityManager(project=SERVER_PROJECT, registry=server_registry)

        # The server's cache is now stale-empty, but enforcement must read
        # authoritatively and still see that the registry enforces RBAC.
        assert sm._registry_defines_permissions() is True
        with pytest.raises(FeastProjectPermissionsNotConfiguredError):
            _assert_create(sm, User("anyone", []), NEW_PROJECT)
    finally:
        server_registry.teardown()
        other_registry.teardown()


if __name__ == "__main__":
    raise SystemExit(pytest.main([__file__, "-q"]))
