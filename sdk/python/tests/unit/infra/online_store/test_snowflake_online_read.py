import re
from datetime import datetime, timedelta
from typing import Dict, List, Optional
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

pytest.importorskip("snowflake.connector")

from feast import Entity, FeatureView, Field, FileSource, RepoConfig  # noqa: E402
from feast.infra.key_encoding_utils import serialize_entity_key  # noqa: E402
from feast.infra.online_stores import snowflake  # noqa: E402
from feast.infra.online_stores.snowflake import (  # noqa: E402
    SnowflakeOnlineStore,
    SnowflakeOnlineStoreConfig,
)
from feast.protos.feast.types.EntityKey_pb2 import (  # noqa: E402
    EntityKey as EntityKeyProto,
)
from feast.protos.feast.types.Value_pb2 import Value as ValueProto  # noqa: E402
from feast.types import Int64  # noqa: E402
from feast.value_type import ValueType  # noqa: E402

EVENT_TS = datetime(2026, 1, 1, 12)
# "sum_trips" stands for a column that is stored but not declared on the view, like
# the partial aggregates of an online tile.
STORED = {1: {"trips": 10, "rating": 5, "sum_trips": 52}, 2: {"trips": 7, "rating": 3}}


@pytest.fixture
def config() -> RepoConfig:
    return RepoConfig(
        project="test",
        provider="local",
        registry="registry.db",
        online_store=SnowflakeOnlineStoreConfig(
            account="account",
            user="user",
            password="password",  # pragma: allowlist secret
            role="role",
            warehouse="warehouse",
            database="database",
        ),
        entity_key_serialization_version=3,
    )


@pytest.fixture
def view() -> FeatureView:
    return FeatureView(
        name="driver_stats",
        entities=[
            Entity(
                name="driver_id", join_keys=["driver_id"], value_type=ValueType.INT64
            )
        ],
        ttl=timedelta(days=1),
        schema=[Field(name="trips", dtype=Int64), Field(name="rating", dtype=Int64)],
        source=FileSource(path="unused.parquet", timestamp_field="ts"),
    )


def _entity_key(driver_id: int) -> EntityKeyProto:
    return EntityKeyProto(
        join_keys=["driver_id"], entity_values=[ValueProto(int64_val=driver_id)]
    )


def _stored_rows() -> pd.DataFrame:
    rows = []
    for driver_id, features in STORED.items():
        key = serialize_entity_key(
            _entity_key(driver_id), entity_key_serialization_version=3
        )
        for name, value in features.items():
            rows.append(
                {
                    "entity_feature_key": key + name.encode(),
                    "entity_key": key,
                    "feature_name": name,
                    "value": ValueProto(int64_val=value).SerializeToString(),
                    "event_ts": pd.Timestamp(EVENT_TS),
                }
            )
    return pd.DataFrame(rows)


def _execute(_conn, query: str) -> MagicMock:
    """Apply the WHERE clause of the online read to the stored rows."""
    match = re.search(r'WHERE\s+"(\w+)" IN \((.+)\)\s*$', query)
    assert match, f"No keys to look up in: {query}"
    column, keys = match.groups()
    wanted = {bytes.fromhex(key) for key in re.findall(r"TO_BINARY\('(\w+)'\)", keys)}
    rows = _stored_rows()
    cursor = MagicMock()
    # Not Series.isin, which drops the trailing zero bytes of the keys.
    cursor.fetch_pandas_all.return_value = rows[[key in wanted for key in rows[column]]]
    return cursor


def _read(
    config: RepoConfig,
    view: FeatureView,
    driver_ids: List[int],
    requested_features: Optional[List[str]],
) -> List[Optional[Dict[str, int]]]:
    with (
        patch.object(snowflake, "GetSnowflakeConnection"),
        patch.object(snowflake, "execute_snowflake_statement", side_effect=_execute),
    ):
        results = SnowflakeOnlineStore().online_read(
            config, view, [_entity_key(i) for i in driver_ids], requested_features
        )
    for event_ts, features in results:
        assert event_ts == (EVENT_TS if features else None)
    return [
        {name: value.int64_val for name, value in features.items()}
        if features
        else None
        for _, features in results
    ]


@pytest.mark.parametrize("requested_features", [None, []])
def test_online_read_without_requested_features_returns_everything_stored(
    config, view, requested_features
):
    assert _read(config, view, [2, 3, 1], requested_features) == [
        STORED[2],
        None,
        STORED[1],
    ]


def test_online_read_returns_only_requested_features(config, view):
    assert _read(config, view, [1, 3, 2], ["trips"]) == [
        {"trips": 10},
        None,
        {"trips": 7},
    ]
