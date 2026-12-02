# Role-Based Access Control (RBAC) in Feast

## Introduction

Role-Based Access Control (RBAC) is a security mechanism that restricts access to resources based on the roles/groups/namespaces of individual users within an organization. In the context of the Feast, RBAC ensures that only authorized users or groups/namespaces can access or modify specific resources, thereby maintaining data security and operational integrity.

## Functional Requirements

The RBAC implementation in Feast is designed to:

- **Assign Permissions**: Allow administrators to assign permissions for various operations and resources to users or groups/namespaces.
- **Seamless Integration**: Integrate smoothly with existing business code without requiring significant modifications.
- **Backward Compatibility**: Maintain support for non-authorized models as the default to ensure backward compatibility.

## Business Goals

The primary business goals of implementing RBAC in the Feast are:

1. **Feature Sharing**: Enable multiple teams to share the feature store while ensuring controlled access. This allows for collaborative work without compromising data security.
2. **Access Control Management**: Prevent unauthorized access to team-specific resources and spaces, governing the operations that each user or group can perform.

## Reference Architecture

Feast operates as a collection of connected services, each enforcing authorization permissions. The architecture is designed as a distributed microservices system with the following key components:

- **Service Endpoints**: These enforce authorization permissions, ensuring that only authorized requests are processed.
- **Client Integration**: Clients authenticate with feature servers by attaching authorization token to each request.
- **Service-to-Service Communication**: This is always granted.

![rbac.jpg](rbac.jpg)

## Permission Model

The RBAC system in Feast uses a permission model that defines the following concepts:

- **Resource**: An object within Feast that needs to be secured against unauthorized access.
- **Action**: A logical operation performed on a resource, such as Create, Describe, Update, Delete, Read, or write operations.
- **Policy**: A set of rules that enforce authorization decisions on resources. The polices are based on user roles or groups or namespaces or combined.

## Shared and Multi-Project Registries

A single registry server can host many projects, and permissions are defined **per project**. Each request is authorized against the project it targets, so the request's project determines which `Permission` objects apply.

Because the project is supplied by the client, the absence of permissions on a project cannot be treated as "open" once the registry is used for access control — otherwise a user could escape enforcement simply by targeting a project that has none (for example a newly created one). Feast therefore applies the following rules:

- **No permissions anywhere in the registry**: the registry is considered unconfigured, and all authenticated users are granted full access (a warning is logged). This preserves backward compatibility and gradual adoption.
- **At least one project defines permissions**: the registry is considered to be enforcing RBAC. A project that defines no permissions of its own falls back to the **server project's** permissions (the project the registry server was started with). If neither the target project nor the server project grants access, the request is **denied**.
- **Intentionally open projects**: to leave a specific project open to all authenticated users, apply a `Permission` with the default `AllowAll` policy to that project. Do not rely on the absence of permissions to mean "open".

This ensures that enabling RBAC on any project cannot be bypassed by reading from or writing to a project that has no permissions of its own.

## Authorization Architecture

The authorization architecture in Feast is built with the following components:

- **Token Extractor**: Extracts the authorization token from the request header.
- **Token Parser**: Parses the token to retrieve user details.
- **Policy Enforcer**: Validates the secured endpoint against the retrieved user details.
- **Token Injector**: Adds the authorization token to each secured request header.







