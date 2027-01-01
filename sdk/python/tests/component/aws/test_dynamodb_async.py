"""Async push and retrieval against a credential-isolated DynamoDB Local."""

import pytest

from tests.integration.online_store.test_push_features_to_online_store import (
    _ingest_df,
    assert_response,
)
from tests.integration.online_store.test_universal_online import (
    _do_async_retrieval_test,
)
from tests.universal.feature_repos.repo_configuration import (
    construct_universal_feature_views,
)
from tests.universal.feature_repos.universal.entities import location


@pytest.mark.asyncio
async def test_push_features_and_read_async_dynamodb(dynamodb_local_environment):
    """Async push + async read for DynamoDB with a credential-isolated environment.

    DynamoDB Local 2.x rejects requests that carry an expired AWS session
    token.  In CI, real (possibly expired) STS credentials exist in the
    environment.  The shared ``environment`` fixture resolves credentials
    before the async client is created, so those bad credentials bleed in.

    This test uses ``dynamodb_local_environment``, which sets dummy
    credentials *before* any boto client is instantiated, guaranteeing that
    both the sync boto3 table-provisioning client and the async aiobotocore
    client start with clean, token-free credentials.
    """
    environment, universal_test_data = dynamodb_local_environment
    store = environment.feature_store
    _, _, data_sources = universal_test_data

    feature_views = construct_universal_feature_views(data_sources)
    location_fv = feature_views.pushed_locations
    store.apply([location(), location_fv])

    await store.push_async("location_stats_push_source", _ingest_df())

    online_resp = await store.get_online_features_async(
        features=["pushable_location_stats:temperature"],
        entity_rows=[{"location_id": 1}],
    )
    assert_response(online_resp)


@pytest.mark.asyncio
async def test_async_online_retrieval_with_event_timestamps_dynamo(
    dynamodb_local_environment,
):
    """Async online retrieval for DynamoDB with a credential-isolated environment.

    Uses ``dynamodb_local_environment`` (its own DynamoDB Local container +
    FileDataSourceCreator) so that dummy credentials are set before any boto
    client is created.  This avoids the expired-STS-token problem that
    occurs when aiobotocore lazily resolves credentials from the shared
    environment in CI.
    """
    environment, universal_data_sources = dynamodb_local_environment
    await _do_async_retrieval_test(environment, universal_data_sources)
