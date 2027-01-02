"""Online stores timed by tests/benchmarks.

Uses real cloud services, or emulators if FEAST_LOCAL_ONLINE_CONTAINER is set.
"""

from tests.universal.feature_repos import (
    aws_repo_configuration,
    gcp_repo_configuration,
    milvus_repo_configuration,
    redis_repo_configuration,
)
from tests.universal.feature_repos.universal.data_sources.file import (
    FileDataSourceCreator,
)

AVAILABLE_OFFLINE_STORES = [("local", FileDataSourceCreator)]
AVAILABLE_ONLINE_STORES = {
    "sqlite": ({"type": "sqlite"}, None),
    **redis_repo_configuration.AVAILABLE_ONLINE_STORES,
    **aws_repo_configuration.AVAILABLE_ONLINE_STORES,
    **gcp_repo_configuration.AVAILABLE_ONLINE_STORES,
    **milvus_repo_configuration.AVAILABLE_ONLINE_STORES,
}
