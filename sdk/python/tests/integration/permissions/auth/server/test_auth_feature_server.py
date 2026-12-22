from __future__ import annotations

from unittest.mock import MagicMock

import pytest
from fastapi.testclient import TestClient
from kubernetes import client

from feast import FeatureView, RepoConfig
from feast.feature_server import get_app
from feast.permissions.action import AuthzedAction
from feast.permissions.permission import Permission
from feast.permissions.policy import GroupBasedPolicy, RoleBasedPolicy
from feast.permissions.server.utils import (
    AuthManagerType,
    ServerType,
    init_auth_manager,
    init_security_manager,
)
from tests.unit.test_feature_server import (
    _build_push_feature_store,
    get_online_features_body,
)

pytestmark = [pytest.mark.integration, pytest.mark.rbac_remote_integration_test]


@pytest.mark.parametrize(
    "settings,policy,expected_status",
    [
        ({}, GroupBasedPolicy(groups=["team"]), 200),
        (
            {"enable_namespace_group_discovery": False},
            GroupBasedPolicy(groups=["team"]),
            403,
        ),
        (
            {"enable_namespace_group_discovery": False},
            RoleBasedPolicy(roles=["reader"]),
            200,
        ),
    ],
)
def test_online_service_account_discovery(
    tmp_path, monkeypatch, settings, policy, expected_status
):
    monkeypatch.delenv(
        "FEAST_KUBERNETES_ENABLE_NAMESPACE_GROUP_DISCOVERY", raising=False
    )
    monkeypatch.setattr("kubernetes.config.load_incluster_config", lambda: None)
    monkeypatch.setattr(
        "feast.permissions.auth.kubernetes_token_parser.KubernetesTokenParser._read_namespace_from_file",
        lambda self: "features",
    )
    review = MagicMock()
    review.create_token_review.return_value.status.user = client.V1UserInfo(
        username="system:serviceaccount:features:app"
    )
    review.create_token_review.return_value.status.authenticated = True
    monkeypatch.setattr(client, "AuthenticationV1Api", lambda: review)
    rbac = MagicMock()
    monkeypatch.setattr(client, "RbacAuthorizationV1Api", lambda: rbac)
    rbac.list_namespaced_role_binding.return_value.items = [
        client.V1RoleBinding(
            role_ref=client.V1RoleRef(
                api_group="rbac.authorization.k8s.io", kind="Role", name="reader"
            ),
            subjects=[
                client.RbacV1Subject(
                    kind="ServiceAccount", namespace="features", name="app"
                )
            ],
        )
    ]
    rbac.list_cluster_role_binding.return_value.items = [
        client.V1ClusterRoleBinding(
            role_ref=client.V1RoleRef(
                api_group="rbac.authorization.k8s.io", kind="ClusterRole", name="viewer"
            ),
            subjects=[client.RbacV1Subject(kind="Group", name="team")],
        )
    ]
    rbac.list_cluster_role.return_value.items = [
        client.V1ClusterRole(
            metadata=client.V1ObjectMeta(name="viewer"),
            rules=[client.V1PolicyRule(resources=["namespaces"], verbs=["get"])],
        )
    ]

    store = _build_push_feature_store(tmp_path)
    try:
        store.apply(
            [
                Permission(
                    name="read",
                    types=FeatureView,
                    actions=[AuthzedAction.READ_ONLINE],
                    policy=policy,
                )
            ]
        )
        config = RepoConfig(
            project=store.project,
            registry=store.config.registry,
            auth={"type": "kubernetes", **settings},
        )
        with monkeypatch.context() as auth:
            auth.setattr("feast.permissions.auth.auth_manager._auth_manager", None)
            auth.setattr("feast.permissions.security_manager._sm", None)
            init_security_manager(AuthManagerType.KUBERNETES, store)
            init_auth_manager(
                ServerType.REST, AuthManagerType.KUBERNETES, config.auth_config
            )
            http = TestClient(get_app(store), raise_server_exceptions=False)
            response = http.post(
                "/get-online-features",
                headers={"Authorization": "Bearer test-token"},
                json=get_online_features_body(),
            )
            assert response.status_code == expected_status, response.text
            review.create_token_review.assert_called_once()
            rbac.read_cluster_role.assert_not_called()
    finally:
        store.teardown()
