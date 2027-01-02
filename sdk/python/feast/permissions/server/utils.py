"""
A module with utility functions to support the authorization management in Feast servers.
"""

import enum
import logging

import feast
from feast.permissions.auth.auth_manager import (
    AllowAll,
    AuthManager,
    set_auth_manager,
)
from feast.permissions.auth.oidc_token_parser import OidcTokenParser
from feast.permissions.auth.token_extractor import TokenExtractor
from feast.permissions.auth.token_parser import TokenParser
from feast.permissions.auth_model import (
    AuthConfig,
    OidcAuthConfig,
    OpaAuthorizationConfig,
)
from feast.permissions.authorizer import OpaAuthorizer
from feast.permissions.security_manager import (
    SecurityManager,
    no_security_manager,
    set_security_manager,
)
from feast.permissions.server.arrow_flight_token_extractor import (
    ArrowFlightTokenExtractor,
)
from feast.permissions.server.grpc_token_extractor import GrpcTokenExtractor
from feast.permissions.server.rest_token_extractor import RestTokenExtractor

logger = logging.getLogger(__name__)


class ServerType(enum.Enum):
    """
    Identify the server type.
    """

    REST = "rest"
    ARROW = "arrow"
    GRPC = "grpc"  # TODO RBAC: to be completed


class AuthManagerType(enum.Enum):
    """
    Identify the type of authorization manager.
    """

    NONE = "no_auth"
    OIDC = "oidc"
    KUBERNETES = "kubernetes"


def str_to_auth_manager_type(value: str) -> AuthManagerType:
    for t in AuthManagerType.__members__.values():
        if t.value.lower() == value.lower():
            return t

    logger.warning(
        f"Requested unmanaged AuthManagerType of value {value}. Using NONE instead."
    )
    return AuthManagerType.NONE


def init_security_manager(auth_type: AuthManagerType, fs: "feast.FeatureStore"):
    """
    Initialize the global security manager.
    Must be invoked at Feast server initialization time to create the `SecurityManager` instance.

    Args:
        auth_type: The authorization manager type.
        fs: The feature store.
    """
    if auth_type == AuthManagerType.NONE:
        logger.warning(
            "Running with auth_type=no_auth. All endpoints are unauthenticated. "
            "This is suitable for local development only. For production "
            "deployments, configure 'kubernetes' or 'oidc' authentication."
        )
        no_security_manager()
    else:
        authorization = fs.config.auth_config.authorization
        authorizer = None
        if isinstance(authorization, OpaAuthorizationConfig):
            logger.info(
                "Authorizing requests with OPA. Permissions defined in Feast are not used."
            )
            authorizer = OpaAuthorizer(authorization)
        # TODO permissions from registry
        set_security_manager(
            SecurityManager(
                project=fs.project,
                registry=fs.registry,
                authorizer=authorizer,
            )
        )


def init_auth_manager(
    server_type: ServerType, auth_type: AuthManagerType, auth_config: AuthConfig
):
    """
    Initialize the global authorization manager.
    Must be invoked at Feast server initialization time to create the `AuthManager` instance.

    Args:
        server_type: The server type.
        auth_type: The authorization manager type.

    Raises:
        ValueError: If any input argument has an unmanaged value.
    """
    if auth_type == AuthManagerType.NONE:
        set_auth_manager(AllowAll())
    else:
        token_extractor: TokenExtractor
        token_parser: TokenParser

        if server_type == ServerType.REST:
            token_extractor = RestTokenExtractor()
        elif server_type == ServerType.ARROW:
            token_extractor = ArrowFlightTokenExtractor()
        elif server_type == ServerType.GRPC:
            token_extractor = GrpcTokenExtractor()
        else:
            raise ValueError(f"Unmanaged server type {server_type}")

        if auth_type == AuthManagerType.KUBERNETES:
            from feast.permissions.auth.kubernetes_token_parser import (
                KubernetesTokenParser,
            )

            token_parser = KubernetesTokenParser()
        elif auth_type == AuthManagerType.OIDC:
            assert isinstance(auth_config, OidcAuthConfig)
            token_parser = OidcTokenParser(auth_config=auth_config)
        else:
            raise ValueError(f"Unmanaged authorization manager type {auth_type}")

        auth_manager = AuthManager(
            token_extractor=token_extractor, token_parser=token_parser
        )
        set_auth_manager(auth_manager)
