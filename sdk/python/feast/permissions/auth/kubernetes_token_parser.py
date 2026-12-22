import asyncio
import logging

import jwt
from kubernetes import client, config
from kubernetes.client.exceptions import ApiException
from starlette.authentication import (
    AuthenticationError,
)

from feast.permissions.auth.intra_comm import (
    decode_intra_comm_token,
    get_intra_comm_secret,
)
from feast.permissions.auth.token_parser import TokenParser
from feast.permissions.user import User

logger = logging.getLogger(__name__)
_namespace_file_path = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"


class KubernetesTokenParser(TokenParser):
    """
    A `TokenParser` implementation to use Kubernetes RBAC resources to retrieve the user details.
    The assumption is that the request header includes an authorization bearer with the token of the
    client `ServiceAccount`.
    By inspecting the role bindings, this `TokenParser` extracts the associated `Role`s.

    The client `ServiceAccount` is instead used as the user name, together with the current namespace.
    """

    def __init__(self, *, enable_namespace_group_discovery: bool = True) -> None:
        self.enable_namespace_group_discovery = enable_namespace_group_discovery
        config.load_incluster_config()
        self.v1 = client.CoreV1Api()
        self.rbac_v1 = client.RbacAuthorizationV1Api()
        self.auth_v1 = client.AuthenticationV1Api()

    async def user_details_from_access_token(self, access_token: str) -> User:
        """
        Extract user details from the token using Token Access Review.
        Handles both service account tokens (JWTs) and user tokens (opaque tokens).

        Returns:
            User: Current user, with associated roles, groups, and namespaces.

        Raises:
            AuthenticationError if any error happens.
        """
        # Intra-server calls are trusted only when signed with the shared secret
        secret = get_intra_comm_secret()
        claims = decode_intra_comm_token(access_token)
        if secret and claims and claims.get("sub") == f":::{secret}":
            return User(username=secret, roles=[], groups=[], namespaces=[])

        # The Kubernetes client performs synchronous I/O for TokenReview and RBAC.
        return await asyncio.to_thread(self._resolve_user, access_token)

    def _resolve_user(self, access_token: str) -> User:
        username, groups, namespaces = self._extract_groups_and_namespaces_from_token(
            access_token
        )
        if not username:
            raise AuthenticationError("Could not extract username from token")

        if username.startswith("system:serviceaccount:"):
            parts = username.split(":")
            if len(parts) != 4 or not parts[2] or not parts[3]:
                raise AuthenticationError(
                    f"Invalid service account username: {username}"
                )
            _, _, sa_namespace, sa_name = parts
            logger.info(
                f"Request received from ServiceAccount: {sa_name} in namespace: {sa_namespace}"
            )

            current_namespace = self._read_namespace_from_file()
            logger.info(
                f"Looking for ServiceAccount roles of {sa_namespace}:{sa_name} in {current_namespace}"
            )

            # Get roles using existing method
            roles = self.get_roles(
                current_namespace=current_namespace,
                service_account_namespace=sa_namespace,
                service_account_name=sa_name,
            )
            logger.info(f"Roles: {roles}")

            return User(
                username=f"{sa_namespace}:{sa_name}",
                roles=roles,
                groups=groups,
                namespaces=namespaces,
            )

        logger.info(f"Request received from User: {username}")

        # Extract roles for the user from RoleBindings and ClusterRoleBindings
        logger.info(f"Extracting roles for user {username} with groups: {groups}")
        roles = self.get_user_roles(username, groups)

        return User(
            username=username, roles=roles, groups=groups, namespaces=namespaces
        )

    def _read_namespace_from_file(self):
        try:
            with open(_namespace_file_path, "r") as file:
                namespace = file.read().strip()
            return namespace
        except Exception as e:
            raise e

    def get_roles(
        self,
        current_namespace: str,
        service_account_namespace: str,
        service_account_name: str,
    ) -> list[str]:
        """
        Fetches the Kubernetes `Role`s associated to the given `ServiceAccount` in `current_namespace` namespace.

        The running deployment must be granted enough permissions to query for such instances in this namespace.

        Returns:
            list[str]: Name of the `Role`s associated to the service account. No string manipulation is performed on the role name.
        """
        role_bindings = self.rbac_v1.list_namespaced_role_binding(current_namespace)
        roles: set[str] = set()

        for binding in role_bindings.items:
            if binding.subjects is not None:
                for subject in binding.subjects:
                    if (
                        subject.kind == "ServiceAccount"
                        and subject.name == service_account_name
                        and subject.namespace == service_account_namespace
                    ):
                        roles.add(binding.role_ref.name)

        return list(roles)

    def get_user_roles(self, username: str, groups: list[str]) -> list[str]:
        """
        Fetches the Kubernetes `Role`s and `ClusterRole`s associated to the given user and their groups.

        This method checks both namespaced RoleBindings and ClusterRoleBindings for:
        - Direct user assignments
        - Group-based assignments where the user is a member

        Returns:
            list[str]: Names of the `Role`s and `ClusterRole`s associated to the user.
        """
        roles: set[str] = set()

        try:
            # Get all namespaced RoleBindings across all namespaces
            all_role_bindings = self.rbac_v1.list_role_binding_for_all_namespaces()

            for binding in all_role_bindings.items:
                if binding.subjects is not None:
                    for subject in binding.subjects:
                        # Check for direct user assignment
                        if subject.kind == "User" and subject.name == username:
                            roles.add(binding.role_ref.name)
                        # Check for group-based assignment
                        elif subject.kind == "Group" and subject.name in groups:
                            roles.add(binding.role_ref.name)

            # Get all ClusterRoleBindings
            cluster_role_bindings = self.rbac_v1.list_cluster_role_binding()

            for cluster_binding in cluster_role_bindings.items:
                if cluster_binding.subjects is not None:
                    for subject in cluster_binding.subjects:
                        # Check for direct user assignment
                        if subject.kind == "User" and subject.name == username:
                            roles.add(cluster_binding.role_ref.name)
                        # Check for group-based assignment
                        elif subject.kind == "Group" and subject.name in groups:
                            roles.add(cluster_binding.role_ref.name)

            logger.info(f"Found {len(roles)} roles for user {username}: {list(roles)}")

        except Exception as e:
            logger.error(f"Failed to extract user roles for {username}: {e}")

        return list(roles)

    def _extract_groups_and_namespaces_from_token(
        self, access_token: str
    ) -> tuple[str, list[str], list[str]]:
        """
        Extract the username, groups and namespaces from the token using Kubernetes Token Access Review.

        Args:
            access_token: The token to analyze

        Returns:
            tuple[str, list[str], list[str]]: A tuple containing (username, groups, namespaces).
            The username is empty if the Token Access Review did not authenticate the token.
        """
        username = ""
        groups: list[str] = []
        namespaces: list[str] = []
        try:
            # Create TokenReview object
            token_review = client.V1TokenReview(
                spec=client.V1TokenReviewSpec(token=access_token)
            )

            # Call Token Access Review API
            response = self.auth_v1.create_token_review(token_review)
            if response.status is None:
                raise AuthenticationError("TokenReview returned no status")

            if response.status.authenticated:
                # Extract groups and namespaces from the response
                # Groups are in response.status.user.groups, not response.status.groups
                if response.status.user and hasattr(response.status.user, "groups"):
                    groups = response.status.user.groups or []
                else:
                    groups = []

                # Extract namespaces from the user info
                if response.status.user:
                    username = getattr(response.status.user, "username", "") or ""

                    if ":" in username and username.startswith(
                        "system:serviceaccount:"
                    ):
                        # Service account logic - extract namespace from username
                        parts = username.split(":")
                        if len(parts) >= 4:
                            service_account_namespace = parts[
                                2
                            ]  # namespace is the 3rd part
                            namespaces.append(service_account_namespace)

                            if self.enable_namespace_group_discovery:
                                groups.extend(
                                    self._extract_namespace_access_groups(
                                        service_account_namespace
                                    )
                                )
                    else:
                        # Regular user logic - extract namespaces from dashboard-permissions RoleBindings
                        user_namespaces = self._extract_user_project_namespaces(
                            username
                        )
                        namespaces.extend(user_namespaces)
                        logger.info(
                            f"Found {len(user_namespaces)} data science projects for user {username}: {user_namespaces}"
                        )

                    # Also check if there are namespace-specific groups
                    for group in groups:
                        if group.startswith("system:serviceaccounts:"):
                            # Extract namespace from service account group
                            parts = group.split(":")
                            if len(parts) >= 3:
                                namespaces.append(parts[2])

                logger.debug(
                    f"Token Access Review successful. Groups: {groups}, Namespaces: {namespaces}"
                )
            else:
                logger.warning(f"Token Access Review failed: {response.status.error}")

        except Exception as e:
            logger.error(f"Failed to perform Token Access Review: {e}")
            # We dont need to extract groups and namespaces from jwt decoding, not ideal for kubernetes auth

        # Remove duplicates
        groups = sorted(list(set(groups)))
        namespaces = sorted(list(set(namespaces)))
        return username, groups, namespaces

    def _extract_namespace_access_groups(self, namespace: str) -> list[str]:
        """
        Extract groups that have access to a specific namespace by querying RoleBindings and ClusterRoleBindings.

        Args:
            namespace: The namespace to check for group access

        Returns:
            list[str]: List of groups that have access to the namespace
        """
        groups = []
        try:
            # Get RoleBindings in the namespace
            role_bindings = self.rbac_v1.list_namespaced_role_binding(
                namespace=namespace
            )
            for rb in role_bindings.items:
                for subject in rb.subjects or []:
                    if subject.kind == "Group":
                        groups.append(subject.name)
                        logger.debug(
                            "Found group %s in namespace %s", subject.name, namespace
                        )

            groups_by_role: dict[str, set[str]] = {}
            for binding in self.rbac_v1.list_cluster_role_binding().items:
                for subject in binding.subjects or []:
                    if subject.kind == "Group":
                        groups_by_role.setdefault(binding.role_ref.name, set()).add(
                            subject.name
                        )

            if groups_by_role:
                roles = self._get_cluster_roles(set(groups_by_role))
                for name, role in roles.items():
                    if self._cluster_role_grants_namespace_access(role, namespace):
                        groups.extend(groups_by_role[name])

            # Remove duplicates and sort
            groups = sorted(list(set(groups)))
            logger.info(
                f"Found {len(groups)} groups with access to namespace {namespace}: {groups}"
            )

        except Exception as e:
            logger.error(
                f"Failed to extract namespace access groups for {namespace}: {e}"
            )

        return groups

    def _extract_user_project_namespaces(self, username: str) -> list[str]:
        """
        Extract data science project namespaces where a user has been added via dashboard-permissions RoleBindings.

        This method queries all RoleBindings where the user is a subject and filters for
        'dashboard-permissions-*' RoleBindings or 'admin' RoleBindings, which indicate the user has been added to that data science project.

        Args:
            username: The username to search for in RoleBindings

        Returns:
            list[str]: List of namespace names where the user has dashboard or admin permissions
        """
        user_namespaces = []
        try:
            # Query all RoleBindings where the user is a subject
            # This is much more efficient than scanning all namespaces
            all_role_bindings = self.rbac_v1.list_role_binding_for_all_namespaces()

            for rb in all_role_bindings.items:
                if not rb.metadata or not rb.metadata.name or not rb.metadata.namespace:
                    logger.warning("Skipping RoleBinding with incomplete metadata")
                    continue
                # Check if this is a dashboard-permissions RoleBinding
                is_dashboard_permissions = (
                    rb.metadata.name.startswith("dashboard-permissions-")
                    and rb.metadata.labels
                    and rb.metadata.labels.get("opendatahub.io/dashboard") == "true"
                )

                # Check if this is an admin RoleBinding
                is_admin_rolebinding = (
                    rb.role_ref
                    and rb.role_ref.kind == "ClusterRole"
                    and rb.role_ref.name == "admin"
                )

                if is_dashboard_permissions or is_admin_rolebinding:
                    # Check if the user is a subject in this RoleBinding
                    for subject in rb.subjects or []:
                        if subject.kind == "User" and subject.name == username:
                            namespace_name = rb.metadata.namespace
                            user_namespaces.append(namespace_name)
                            rolebinding_type = (
                                "dashboard-permissions"
                                if is_dashboard_permissions
                                else "admin"
                            )
                            logger.debug(
                                f"Found user {username} in {rolebinding_type} RoleBinding "
                                f"{rb.metadata.name} in namespace {namespace_name}"
                            )
                            break  # Found the user in this RoleBinding, no need to check other subjects

            # Remove duplicates and sort
            user_namespaces = sorted(list(set(user_namespaces)))
            logger.info(
                f"User {username} has dashboard or admin permissions in {len(user_namespaces)} namespaces: {user_namespaces}"
            )

        except Exception as e:
            logger.error(
                f"Failed to extract user data science projects for {username}: {e}"
            )

        return user_namespaces

    def _get_cluster_roles(self, names: set[str]) -> dict[str, client.V1ClusterRole]:
        try:
            return {
                role.metadata.name: role
                for role in self.rbac_v1.list_cluster_role().items
                if role.metadata and role.metadata.name and role.metadata.name in names
            }
        except ApiException as exc:
            if exc.status != 403:
                raise
            # Older RBAC configurations may grant get but not list.
            logger.debug("Cannot list ClusterRoles; reading referenced roles instead")

        roles = {}
        for name in names:
            try:
                roles[name] = self.rbac_v1.read_cluster_role(name=name)
            except ApiException as exc:
                logger.debug("Cannot read ClusterRole %s: %s", name, exc)
            except Exception as exc:
                # One failed read must not discard the roles already read.
                logger.warning("Failed to read ClusterRole %s: %s", name, exc)
        return roles

    @staticmethod
    def _cluster_role_grants_namespace_access(
        cluster_role: client.V1ClusterRole, namespace: str
    ) -> bool:
        for rule in cluster_role.rules or []:
            if (
                rule.resources
                and ("namespaces" in rule.resources or "*" in rule.resources)
                and rule.verbs
                and ("get" in rule.verbs or "list" in rule.verbs or "*" in rule.verbs)
            ):
                return True
            if rule.resource_names and namespace in rule.resource_names:
                return True
        return False


def _decode_token(access_token: str) -> tuple[str, str]:
    """
    The `sub` portion of the decoded token includes the service account name in the format: `system:serviceaccount:NAMESPACE:SA_NAME`

    Returns:
        str: the namespace name.
        str: the `ServiceAccount` name.
    """
    try:
        decoded_token = jwt.decode(access_token, options={"verify_signature": False})
        if "sub" in decoded_token:
            subject: str = decoded_token["sub"]
            if len(subject.split(":")) != 4:
                raise AuthenticationError(
                    f"Expecting 4 elements separated by : in th subject section, instead of {len(subject.split(':'))}."
                )
            _, _, sa_namespace, sa_name = subject.split(":")
            return (sa_namespace, sa_name)
        else:
            raise AuthenticationError("Missing sub section in received token.")
    except jwt.DecodeError as e:
        raise AuthenticationError(f"Error decoding JWT token: {e}")
