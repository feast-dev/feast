# Setting up the kubernetes Auth

This document describes the authentication and authorization capabilities in Feast that support groups, namespaces and roles extraction from Kubernetes tokens.

## Overview

Feast supports extracting user groups, namespaces and roles of both Service Account and User from Kubernetes authentication tokens. This allows for more granular access control based on:

- **Groups**: User groups associated directly with User/SA and from associated namespace 
- **Namespaces**: Kubernetes namespaces associated with User/SA
- **Roles**: Kubernetes roles associated with User/SA

## Operator Default Behavior

When deploying Feast using the Feast operator, **Kubernetes authentication is enabled by default**. You do not need to explicitly configure `authz` in the `FeatureStore` CR — the operator automatically applies `kubernetes` auth to all deployed services.

### What This Means

- All HTTP/gRPC requests to Feast services must include a valid Kubernetes bearer token in the `Authorization` header.
- The server validates the token via the Kubernetes Token Access Review API and extracts user identity (username, groups, namespaces, roles).
- If no `Permission` objects are defined **anywhere in the registry**, authenticated users get full access (with a warning logged). Once any project defines permissions, a project with none of its own falls back to the server project's permissions and is otherwise denied — see [Shared and multi-project registries](../../getting-started/architecture/rbac.md#shared-and-multi-project-registries).
- Unauthenticated requests receive a `401 Unauthorized` response.

### Disabling Authentication

If you need to run Feast without authentication (e.g., for local development or testing), explicitly set `noAuth: true` in the `FeatureStore` CR:

```yaml
apiVersion: feast.dev/v1
kind: FeatureStore
metadata:
  name: my-feature-store
spec:
  feastProject: my_project
  authz:
    noAuth: true
```

{% hint style="warning" %}
`noAuth: true` disables all authentication and authorization checks. All endpoints become publicly accessible. Use only in non-production environments.
{% endhint %}

### Choosing an Auth Mode

| `spec.authz` Setting | Behavior |
| --- | --- |
| _(not specified)_ | Kubernetes auth enabled (default) |
| `kubernetes: {}` | Kubernetes auth enabled (explicit) |
| `oidc: { ... }` | OIDC auth enabled |
| `noAuth: true` | All auth disabled |

## Key Features

### Setting Up Kubernetes RBAC for Feast

#### Role based auth setup

To ensure the Kubernetes RBAC environment aligns with Feast's RBAC configuration, follow these guidelines:
* The roles defined in Feast `Permission` instances must have corresponding Kubernetes RBAC `Role` names. 
* The Kubernetes RBAC `Role` must reside in the same namespace as the Feast service.
* The client application can run in a different namespace, using its own dedicated `ServiceAccount`.
* Finally, the `RoleBinding` that links the client `ServiceAccount` to the RBAC `Role` must be defined in the namespace of the Feast service.

#### Group and Namespace based auth setup

To ensure the Kubernetes RBAC environment aligns with Feast's RBAC configuration, follow these guidelines:
* The groups and namespaces defined in Feast `Permission` instances must have corresponding Kubernetes `Group` and `Namespace` names.
* The user or service account must reside in the group or namespace defined in the Feast `Permission` instances.
* The client application can run in a different namespace, using its own dedicated `ServiceAccount` or user.
* Finally, the feast service grants access based on the group and namespace association defined in the Feast `Permission` instances.

## Policy Types

### RoleBasedPolicy
Grants access based on user role membership.

```python
from feast.permissions.policy import RoleBasedPolicy

policy = RoleBasedPolicy(roles=["data-team", "ml-engineers"])
```

### GroupBasedPolicy
Grants access based on user group membership.

```python
from feast.permissions.policy import GroupBasedPolicy

policy = GroupBasedPolicy(groups=["data-team", "ml-engineers"])
```

#### NamespaceBasedPolicy
Grants access based on user namespace association.

```python
from feast.permissions.policy import NamespaceBasedPolicy

policy = NamespaceBasedPolicy(namespaces=["production", "staging"])
```

#### CombinedGroupNamespacePolicy
Grants access only when user is added into either permitted groups OR namespaces.

```python
from feast.permissions.policy import CombinedGroupNamespacePolicy

policy = CombinedGroupNamespacePolicy(
    groups=["data-team"],
    namespaces=["production"]
)
```

## Configuration

### Server Configuration

By default, Feast supplements the groups returned by Kubernetes TokenReview for a service account with groups discovered through RoleBindings in the account's namespace and ClusterRoleBindings. Feast lists ClusterRoles once per discovery when there are group subjects to check. If Kubernetes denies `list` with HTTP 403, Feast falls back to individual `get` requests for the referenced roles.

If your policies do not depend on these additional groups, disable discovery in the server's `feature_store.yaml`:

```yaml
auth:
  type: kubernetes
  enable_namespace_group_discovery: false
```

Alternatively, set `FEAST_KUBERNETES_ENABLE_NAMESPACE_GROUP_DISCOVERY=false` on the server container. An explicit YAML setting takes precedence. This skips both sources of supplemental groups, not TokenReview, the service account's own namespace, or role resolution in the Feast namespace. Regular user lookups are unchanged and can still require listing ClusterRoleBindings.

### Client Configuration

For external users (not service accounts), you can provide a user token in the configuration:

Refer examples of providing the token are described in doc [User Token Provisioning](./user_token_provisioning.md)

## Usage Examples

### Basic Permission Setup

```python
from feast.feast_object import ALL_RESOURCE_TYPES
from feast.permissions.action import READ, AuthzedAction, ALL_ACTIONS
from feast.permissions.permission import Permission
from feast.permissions.policy import (
    RoleBasedPolicy,
    GroupBasedPolicy,
    NamespaceBasedPolicy,
    CombinedGroupNamespacePolicy
)

# Role-based permission
role_perm = Permission(
    name="role_permission",
    types=ALL_RESOURCE_TYPES,
    policy=RoleBasedPolicy(roles=["reader-role"]),
    actions=[AuthzedAction.DESCRIBE] + READ
)

# Group-based permission (new)
data_team_perm = Permission(
    name="data_team_permission",
    types=ALL_RESOURCE_TYPES,
    policy=GroupBasedPolicy(groups=["data-team", "ml-engineers"]),
    actions=[AuthzedAction.DESCRIBE] + READ
)

# Namespace-based permission (new)
prod_perm = Permission(
    name="production_permission",
    types=ALL_RESOURCE_TYPES,
    policy=NamespaceBasedPolicy(namespaces=["production"]),
    actions=[AuthzedAction.DESCRIBE] + READ
)

# Combined permission (new)
dev_staging_perm = Permission(
    name="dev_staging_permission",
    types=ALL_RESOURCE_TYPES,
    policy=CombinedGroupNamespacePolicy(
        groups=["dev-team"],
        namespaces=["staging"]
    ),
    actions=ALL_ACTIONS
)
```

### Applying Permissions

Run `feast apply` from CLI/API/SDK on server or from client(if permitted) to apply the permissions.

## Troubleshooting

### Common Issues

1. **401 Unauthorized After Upgrading**
   - The Feast operator now defaults to Kubernetes authentication. If your existing FeatureStore CR did not specify `authz`, the upgrade enables auth automatically.
   - **Quick fix for testing**: Add `authz.noAuth: true` to your `FeatureStore` CR to restore the previous unauthenticated behavior.
   - **Recommended**: Update your client applications to include a valid Kubernetes bearer token in requests.

2. **Token Access Review Fails**
   - Check that the Feast server has the required RBAC permissions
   - Verify the token is valid and not expired
   - Check server logs for detailed error messages in debug mode

3. **Groups/Namespaces Not Extracted**
   - Verify the token contains the expected claims
   - Check that the user is properly configured in Kubernetes/ODH/RHOAI

4. **Permission Denied**
   - Verify the user is added to required groups/namespaces Or has the required role assigned
   - Check that the policy is correctly configured
   - Review the permission evaluation logs

5. **"No permissions defined" Warning in Logs**
   - This is expected when Kubernetes auth is enabled but no `Permission` objects have been applied.
   - When the registry has no permissions at all, authenticated users get full access by default. Define permissions via `permissions.py` + `feast apply` to enforce fine-grained authorization. Once any project defines permissions, projects without their own permissions are no longer open — they fall back to the server project and are otherwise denied.

## Migration Guide

### From Role-Based to Group/Namespace-Based

1. **Identify User Groups**: Determine which groups your users belong to
2. **Map Namespaces**: Identify which namespaces users should have access to
3. **Create New Policies**: Define group-based and namespace-based policies
4. **Test Gradually**: Start with read-only permissions and gradually expand
5. **Monitor**: Watch logs to ensure proper authentication and authorization

### Upgrading to enforced multi-project permissions

Earlier releases treated a project with no `Permission` objects as open to all authenticated users, even when other projects were protected. Feast now treats the registry as enforcing as soon as **any** project defines permissions: a project without its own permissions falls back to the server project's permissions and is otherwise denied. See [Shared and multi-project registries](../../getting-started/architecture/rbac.md#shared-and-multi-project-registries).

After upgrading:

1. **Ensure the server project has permissions.** Requests not tied to a specific project (for example `ListProjects`) are authorized against the server project. If it defines none while other projects do, callers may be denied — define at least the permissions your readers and admins need there.
2. **Declare intentionally open projects explicitly.** If you relied on a project being open because it had no permissions, apply a `Permission` with the default `AllowAll` policy to it.
3. **Review projects created by unprivileged users.** Before this change, any authenticated user could create and write to a permission-less project; audit and remove any that should not exist.


## Best Practices

1. **Principle of Least Privilege**: Grant only the minimum required permissions
2. **Group Organization**: Organize users into logical groups based on their responsibilities
3. **Namespace Isolation**: Use namespaces to isolate different environments or teams
4. **Regular Audits**: Periodically review and audit permissions

## Related Documentation

- [Authorization Manager](../../getting-started/components/authz_manager.md)
- [Permission Model](../../getting-started/concepts/permission.md)
- [RBAC Architecture](../../getting-started/architecture/rbac.md)
- [Kubernetes RBAC Authorization](../../getting-started/components/authz_manager.md#kubernetes-rbac-authorization)
