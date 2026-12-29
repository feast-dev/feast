"""BatchGetItem can return part of a request and list the rest in UnprocessedKeys.

These tests make the first BatchGetItem call of every request leave some keys
unprocessed, the way DynamoDB does when a table is throttled or a response would
pass 16 MB, and check that the reads still return every entity.
"""

import math
from typing import Any, Dict, List
from unittest.mock import patch

import pytest
from moto import mock_dynamodb

from feast.infra.offline_stores.dask import DaskOfflineStoreConfig
from feast.infra.online_stores import dynamodb
from feast.infra.online_stores.dynamodb import (
    MAX_BATCH_GET_ATTEMPTS,
    DynamoDBOnlineStore,
    DynamoDBOnlineStoreConfig,
    _batch_get_item_all,
    _batch_get_item_all_async,
)
from feast.repo_config import RepoConfig
from tests.utils.dynamo_table_creator import (
    create_n_customer_test_samples,
    create_test_table,
    insert_data_test_table,
)

PROJECT = "test_aws"
REGION = "us-west-2"


class _PartialBatchGet:
    """Wraps a boto3 client or resource. On a request's first BatchGetItem call it
    sends only ``served`` keys per table and returns the rest as UnprocessedKeys."""

    def __init__(self, inner: Any, served: int):
        self._inner = inner
        self._served = served
        self.requests: List[Dict[str, Any]] = []

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    def batch_get_item(self, RequestItems: Dict[str, Any]) -> Dict[str, Any]:
        self.requests.append(RequestItems)
        sent: Dict[str, Any] = {}
        unprocessed: Dict[str, Any] = {}
        for table_name, request in RequestItems.items():
            keys = request["Keys"]
            if len(keys) > self._served:
                sent[table_name] = {**request, "Keys": keys[: self._served]}
                unprocessed[table_name] = {**request, "Keys": keys[self._served :]}
            else:
                sent[table_name] = request
        response = self._inner.batch_get_item(RequestItems=sent)
        response["UnprocessedKeys"] = unprocessed
        return response


@pytest.fixture(autouse=True)
def sleep():
    """Records the pauses between sync retries instead of waiting."""
    with patch.object(dynamodb.time, "sleep") as sleep:
        yield sleep


@pytest.fixture
def no_async_delay():
    with patch.object(dynamodb, "_batch_get_retry_delay", return_value=0):
        yield


def _repo_config(batch_size: int) -> RepoConfig:
    return RepoConfig(
        registry="s3://test_registry/registry.db",
        project=PROJECT,
        provider="aws",
        online_store=DynamoDBOnlineStoreConfig(region=REGION, batch_size=batch_size),
        offline_store=DaskOfflineStoreConfig(),
        entity_key_serialization_version=3,
    )


class _FeatureView:
    def __init__(self, name: str):
        self.name = name
        self.tags = None


@mock_dynamodb
@pytest.mark.parametrize(
    "n_samples, batch_size",
    [(40, 100), (250, 100)],
    ids=["single_batch", "parallel_batches"],
)
def test_online_read_retries_unprocessed_keys(n_samples, batch_size):
    table_name = f"unprocessed_{n_samples}"
    create_test_table(PROJECT, table_name, REGION)
    data = create_n_customer_test_samples(n=n_samples)
    insert_data_test_table(data, PROJECT, table_name, REGION)
    entity_keys, features, *_ = zip(*data)

    store = DynamoDBOnlineStore()
    config = _repo_config(batch_size)
    # One batch is read through the resource, several through the client.
    resource = _PartialBatchGet(
        store._get_dynamodb_resource(REGION, None, False), served=30
    )
    client = _PartialBatchGet(
        store._get_dynamodb_client(REGION, None, False), served=30
    )
    with (
        patch.object(store, "_get_dynamodb_resource", return_value=resource),
        patch.object(store, "_get_dynamodb_client", return_value=client),
    ):
        rows = store.online_read(
            config=config,
            table=_FeatureView(table_name),
            entity_keys=entity_keys,
        )

    assert [row[1] for row in rows] == list(features)
    # every batch needed more than one request
    requests = len(resource.requests) + len(client.requests)
    assert requests > math.ceil(n_samples / batch_size)


@pytest.mark.usefixtures("no_async_delay")
async def test_online_read_async_retries_unprocessed_keys():
    with mock_dynamodb():
        table_name = "unprocessed_async"
        create_test_table(PROJECT, table_name, REGION)
        data = create_n_customer_test_samples(n=250)
        insert_data_test_table(data, PROJECT, table_name, REGION)
        entity_keys, features, *_ = zip(*data)

        store = DynamoDBOnlineStore()
        client = _PartialBatchGet(
            store._get_dynamodb_client(REGION, None, False), served=30
        )

        class _AsyncClient:
            async def batch_get_item(self, **kwargs):
                return client.batch_get_item(**kwargs)

        async def get_client(*args, **kwargs):
            return _AsyncClient()

        with patch.object(store, "_get_aiodynamodb_client", get_client):
            rows = await store.online_read_async(
                config=_repo_config(100),
                table=_FeatureView(table_name),
                entity_keys=entity_keys,
            )

    assert [row[1] for row in rows] == list(features)
    assert len(client.requests) > 3


def test_batch_get_item_all_sends_unprocessed_keys_again(sleep):
    calls: List[Dict[str, Any]] = []
    responses = [
        {
            "Responses": {"t": [{"id": 1}]},
            "UnprocessedKeys": {"t": {"Keys": [{"id": 2}, {"id": 3}]}},
        },
        {
            "Responses": {"t": [{"id": 2}]},
            "UnprocessedKeys": {"t": {"Keys": [{"id": 3}]}},
        },
        {"Responses": {"t": [{"id": 3}]}, "UnprocessedKeys": {}},
    ]

    def batch_get_item(RequestItems):
        calls.append(RequestItems)
        return responses[len(calls) - 1]

    request = {"t": {"Keys": [{"id": 1}, {"id": 2}, {"id": 3}]}}
    result = _batch_get_item_all(batch_get_item, request)

    assert result == {"Responses": {"t": [{"id": 1}, {"id": 2}, {"id": 3}]}}
    assert calls == [
        request,
        {"t": {"Keys": [{"id": 2}, {"id": 3}]}},
        {"t": {"Keys": [{"id": 3}]}},
    ]
    assert [c.args[0] for c in sleep.call_args_list] == [0.05, 0.1]


def test_batch_get_item_all_raises_when_keys_stay_unprocessed():
    def batch_get_item(RequestItems):
        return {"Responses": {"t": []}, "UnprocessedKeys": RequestItems}

    with pytest.raises(RuntimeError, match="1 key\\(s\\) unprocessed"):
        _batch_get_item_all(batch_get_item, {"t": {"Keys": [{"id": 1}]}})


@pytest.mark.usefixtures("no_async_delay")
async def test_batch_get_item_all_async_sends_unprocessed_keys_again():
    calls: List[Dict[str, Any]] = []

    async def batch_get_item(RequestItems):
        calls.append(RequestItems)
        if len(calls) == 1:
            return {
                "Responses": {"t": [{"id": 1}]},
                "UnprocessedKeys": {"t": {"Keys": [{"id": 2}]}},
            }
        return {"Responses": {"t": [{"id": 2}]}}

    result = await _batch_get_item_all_async(
        batch_get_item, {"t": {"Keys": [{"id": 1}, {"id": 2}]}}
    )

    assert result == {"Responses": {"t": [{"id": 1}, {"id": 2}]}}
    assert len(calls) == 2


@pytest.mark.usefixtures("no_async_delay")
async def test_batch_get_item_all_async_raises_when_keys_stay_unprocessed():
    calls = 0

    async def batch_get_item(RequestItems):
        nonlocal calls
        calls += 1
        return {"Responses": {}, "UnprocessedKeys": RequestItems}

    with pytest.raises(RuntimeError, match="unprocessed"):
        await _batch_get_item_all_async(batch_get_item, {"t": {"Keys": [{"id": 1}]}})
    assert calls == MAX_BATCH_GET_ATTEMPTS
