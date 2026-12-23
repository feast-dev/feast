import os
from datetime import timedelta

import pytest

from feast.entity import Entity
from feast.feature_view import FeatureView
from feast.field import Field
from feast.types import Float32
from tests.data.data_creator import create_basic_driver_dataset
from tests.universal.feature_repos.integration_test_repo_config import (
    IntegrationTestRepoConfig,
    RegistryLocation,
)
from tests.universal.feature_repos.repo_configuration import (
    construct_test_environment,
)
from tests.universal.feature_repos.universal.data_sources.redshift import (
    RedshiftDataSourceCreator,
)
from tests.utils.e2e_test_validation import validate_offline_online_store_consistency

# The flink_application engine submits a FlinkDeployment to the Apache Flink
# Kubernetes Operator, so this test needs a reachable cluster with the operator
# installed and a feast-flink image the cluster can pull. That cannot be
# provisioned in CI, so the test is gated on FEAST_FLINK_APPLICATION_IMAGE (the
# image URI). Set it, along with AWS credentials for the DynamoDB / Redshift / S3
# stores, to run the full operator path through to the assertions below. The
# engine rejects file-based backends, so network-accessible stores are required.
FLINK_APPLICATION_IMAGE = os.environ.get("FEAST_FLINK_APPLICATION_IMAGE")


@pytest.mark.integration
@pytest.mark.skipif(
    not FLINK_APPLICATION_IMAGE,
    reason="Set FEAST_FLINK_APPLICATION_IMAGE (and AWS credentials) to run against "
    "a cluster with the Apache Flink Kubernetes Operator installed.",
)
def test_flink_application_materialization():
    """Full operator-path e2e for the flink_application engine.

    Submits a FlinkDeployment via the Apache Flink Kubernetes Operator and
    verifies online values and registry intervals through
    ``validate_offline_online_store_consistency`` (network-accessible stores
    only, since the engine rejects file-based backends).
    """
    config = IntegrationTestRepoConfig(
        provider="aws",
        online_store={"type": "dynamodb", "region": "us-west-2"},
        offline_store_creator=RedshiftDataSourceCreator,
        batch_engine={
            "type": "flink_application",
            "image": FLINK_APPLICATION_IMAGE,
            "namespace": os.environ.get("FEAST_FLINK_APPLICATION_NAMESPACE", "feast"),
            "service_account": os.environ.get(
                "FEAST_FLINK_APPLICATION_SERVICE_ACCOUNT", "flink"
            ),
            "flink_version": os.environ.get("FEAST_FLINK_VERSION", "v2_2"),
        },
        registry_location=RegistryLocation.S3,
    )
    env = construct_test_environment(config, None, entity_key_serialization_version=3)

    df = create_basic_driver_dataset()
    ds = env.data_source_creator.create_data_source(
        df,
        env.feature_store.project,
        field_mapping={"ts_1": "ts"},
    )

    fs = env.feature_store
    driver = Entity(
        name="driver_id",
        join_keys=["driver_id"],
    )

    driver_stats_fv = FeatureView(
        name="driver_hourly_stats",
        entities=[driver],
        ttl=timedelta(weeks=52),
        schema=[Field(name="value", dtype=Float32)],
        source=ds,
    )

    try:
        fs.apply([driver, driver_stats_fv])

        # Materialization is run in two steps; use a timestamp from the generated
        # dataframe as the split point.
        split_dt = df["ts_1"][4].to_pydatetime() - timedelta(seconds=1)

        validate_offline_online_store_consistency(fs, driver_stats_fv, split_dt)
    finally:
        fs.teardown()
