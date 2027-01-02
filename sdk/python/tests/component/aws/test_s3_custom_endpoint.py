import pandas as pd
import pytest

from tests.universal.feature_repos.integration_test_repo_config import (
    IntegrationTestRepoConfig,
)
from tests.universal.feature_repos.repo_configuration import (
    construct_test_environment,
    construct_universal_feature_views,
    construct_universal_test_data,
)
from tests.universal.feature_repos.universal.data_sources.file import (
    S3FileDataSourceCreator,
)
from tests.universal.feature_repos.universal.entities import (
    customer,
    driver,
    location,
)


@pytest.fixture
def s3_environment(monkeypatch, worker_id):
    # Use the MinIO credentials for this test only. The nightly run has real AWS
    # credentials in the environment, which MinIO would reject.
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", S3FileDataSourceCreator.access_key)
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", S3FileDataSourceCreator.secret)
    monkeypatch.delenv("AWS_SESSION_TOKEN", raising=False)
    monkeypatch.delenv("AWS_SECURITY_TOKEN", raising=False)  # older name, still read
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")

    environment = construct_test_environment(
        IntegrationTestRepoConfig(offline_store_creator=S3FileDataSourceCreator),
        fixture_request=None,
        worker_id=worker_id,
    )
    try:
        environment.setup()
        yield environment
    finally:
        environment.teardown()


def test_registration_and_retrieval_from_custom_s3_endpoint(s3_environment):
    fs = s3_environment.feature_store
    _, _, data_sources = construct_universal_test_data(s3_environment)
    feature_views = construct_universal_feature_views(data_sources)

    fs.apply([driver(), customer(), location(), *feature_views.values()])
    fs.materialize(s3_environment.start_date, s3_environment.end_date)

    features = ["driver_stats:conv_rate"]
    online = fs.get_online_features(
        features=features, entity_rows=[{"driver_id": 5001}]
    ).to_dict()
    historical = fs.get_historical_features(
        entity_df=pd.DataFrame(
            {"driver_id": [5001], "event_timestamp": [s3_environment.end_date]}
        ),
        features=features,
    ).to_df()

    assert online["conv_rate"][0] is not None
    assert online["conv_rate"][0] == pytest.approx(historical["conv_rate"][0])
