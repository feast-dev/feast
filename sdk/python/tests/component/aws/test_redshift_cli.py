"""CLI checks against real Redshift. Run with: pixi run -e aws-tests test-cloud"""

import os

import pytest

from tests.universal.feature_repos.integration_test_repo_config import (
    IntegrationTestRepoConfig,
)
from tests.universal.feature_repos.universal.data_sources.redshift import (
    RedshiftDataSourceCreator,
)
from tests.utils.e2e_test_validation import validate_nullable_online_store


@pytest.mark.skipif(
    os.getenv("FEAST_RUN_CLOUD_TESTS") != "True", reason="Needs real Redshift"
)
def test_nullable_online_store() -> None:
    validate_nullable_online_store(
        IntegrationTestRepoConfig(
            provider="aws",
            offline_store_creator=RedshiftDataSourceCreator,
            online_store=None,
        )
    )
