"""Tests for retrying BatchWriteItem items DynamoDB left unprocessed.

DynamoDB can store only part of a request and list the rest in UnprocessedItems,
for example when the table is throttled. ``dynamo_write_items_async`` sends the
rest again; these tests check that it does.
"""

from typing import Any, Dict, List
from unittest.mock import patch

import pytest
from tenacity import wait_none

from feast.infra.utils import aws_utils
from feast.infra.utils.aws_utils import (
    DynamoUnprocessedWriteItems,
    dynamo_write_items_async,
)


def _put(item_id: int) -> Dict[str, Any]:
    return {"PutRequest": {"Item": {"id": {"N": str(item_id)}}}}


@pytest.fixture(autouse=True)
def no_retry_delay():
    with patch.object(aws_utils, "wait_exponential", return_value=wait_none()):
        yield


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
