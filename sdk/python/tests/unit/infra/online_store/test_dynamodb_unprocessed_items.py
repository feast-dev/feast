"""BatchWriteItem can store part of a request and list the rest in UnprocessedItems.

These tests answer the async write that way, as DynamoDB does when a table is
throttled, and check that the rest is sent again.
"""

from typing import Any, Dict, List
from unittest.mock import patch

import pytest
from moto import mock_dynamodb
from tenacity import wait_none

from feast.infra.offline_stores.dask import DaskOfflineStoreConfig
from feast.infra.online_stores.dynamodb import (
    DynamoDBOnlineStore,
    DynamoDBOnlineStoreConfig,
)
from feast.infra.utils import aws_utils
from feast.infra.utils.aws_utils import (
    DynamoUnprocessedWriteItems,
    dynamo_write_items_async,
)
from feast.repo_config import RepoConfig
from tests.utils.dynamo_table_creator import (
    create_n_customer_test_samples,
    create_test_table,
)

PROJECT = "test_aws"
REGION = "us-west-2"


class _PartialBatchWrite:
    """Async client that stores only the first ``stored`` items of every
    BatchWriteItem call and returns the others as UnprocessedItems."""

    def __init__(self, inner: Any, stored: int):
        self._inner = inner
        self._stored = stored
        self.batch_sizes: List[int] = []

    async def batch_write_item(self, RequestItems: Dict[str, Any]) -> Dict[str, Any]:
        [(table_name, requests)] = RequestItems.items()
        self.batch_sizes.append(len(requests))
        response = self._inner.batch_write_item(
            RequestItems={table_name: requests[: self._stored]}
        )
        if len(requests) > self._stored:
            response["UnprocessedItems"] = {table_name: requests[self._stored :]}
        return response


class _FeatureView:
    def __init__(self, name: str):
        self.name = name
        self.tags = None


def _put(item_id: int) -> Dict[str, Any]:
    return {"PutRequest": {"Item": {"id": {"N": str(item_id)}}}}


@pytest.fixture(autouse=True)
def no_retry_delay():
    with patch.object(aws_utils, "wait_exponential", return_value=wait_none()):
        yield


@pytest.mark.parametrize(
    "n_samples, first_batches",
    [(10, [10]), (60, [25, 25, 10])],
    ids=["single_batch", "several_batches"],
)
async def test_online_write_batch_async_retries_unprocessed_items(
    n_samples, first_batches
):
    with mock_dynamodb():
        table = _FeatureView(f"unprocessed_{n_samples}")
        create_test_table(PROJECT, table.name, REGION)
        data = create_n_customer_test_samples(n=n_samples)
        config = RepoConfig(
            registry="s3://test_registry/registry.db",
            project=PROJECT,
            provider="aws",
            online_store=DynamoDBOnlineStoreConfig(region=REGION),
            offline_store=DaskOfflineStoreConfig(),
            entity_key_serialization_version=3,
        )

        store = DynamoDBOnlineStore()
        client = _PartialBatchWrite(
            store._get_dynamodb_client(REGION, None, False), stored=7
        )

        async def get_client(*args, **kwargs):
            return client

        with patch.object(store, "_get_aiodynamodb_client", get_client):
            await store.online_write_batch_async(config, table, data, None)

        entity_keys, features, *_ = zip(*data)
        rows = store.online_read(config, table, entity_keys)

    assert [row[1] for row in rows] == list(features)
    n_first = len(first_batches)
    assert client.batch_sizes[:n_first] == first_batches
    # the rows left over were sent again, in batches of at most 25
    assert client.batch_sizes[n_first:]
    assert max(client.batch_sizes) <= 25


async def test_dynamo_write_items_async_sends_only_the_unprocessed_items_again():
    calls: List[Dict[str, Any]] = []
    unprocessed = [{"t": [_put(2), _put(3)]}, {"t": [_put(3)]}, {}]

    class _Client:
        async def batch_write_item(self, RequestItems):
            calls.append(RequestItems)
            return {"UnprocessedItems": unprocessed[len(calls) - 1]}

    await dynamo_write_items_async(
        _Client(), "t", [{"id": {"N": "1"}}, {"id": {"N": "2"}}, {"id": {"N": "3"}}]
    )

    assert calls == [
        {"t": [_put(1), _put(2), _put(3)]},
        {"t": [_put(2), _put(3)]},
        {"t": [_put(3)]},
    ]


async def test_dynamo_write_items_async_raises_when_items_stay_unprocessed():
    calls = 0

    class _Client:
        async def batch_write_item(self, RequestItems):
            nonlocal calls
            calls += 1
            return {"UnprocessedItems": RequestItems}

    with pytest.raises(DynamoUnprocessedWriteItems, match="1 item\\(s\\) unprocessed"):
        await dynamo_write_items_async(_Client(), "t", [{"id": {"N": "1"}}])
    assert calls == aws_utils.MAX_BATCH_WRITE_ATTEMPTS
