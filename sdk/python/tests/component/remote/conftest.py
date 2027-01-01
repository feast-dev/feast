import pytest

from tests.utils.keycloak_fixture import start_keycloak_server  # noqa: F401


@pytest.fixture(scope="module")
def is_integration_test() -> bool:
    """Use a real Keycloak for OIDC and skip Kubernetes auth.

    The root fixture infers this from the ``integration`` marker, which component
    tests do not carry.
    """
    return True
