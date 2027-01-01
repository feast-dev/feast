from tests.universal.feature_repos.integration_test_repo_config import (
    IntegrationTestRepoConfig,
)
from tests.universal.feature_repos.universal.online_store.mysql import (
    BatchWriteMySQLOnlineStoreCreator,
    MySQLOnlineStoreCreator,
)

FULL_REPO_CONFIGS = [
    # online_store is only the key the suite registers each config under; without
    # distinct values, one config silently replaces the other.
    IntegrationTestRepoConfig(
        online_store="mysql", online_store_creator=MySQLOnlineStoreCreator
    ),
    IntegrationTestRepoConfig(
        online_store="mysql_batch_write",
        online_store_creator=BatchWriteMySQLOnlineStoreCreator,
    ),
]
