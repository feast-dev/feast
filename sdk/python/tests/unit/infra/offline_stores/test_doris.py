from __future__ import annotations

from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, patch

import pandas as pd
import pyarrow as pa
import pytest

from feast import Entity, FeatureView, Field, RepoConfig, ValueType
from feast.data_source import DataSource
from feast.errors import (
    DataSourceNoNameException,
    FeastEntityDFMissingColumnsError,
    FeastExtrasDependencyImportError,
)
from feast.infra.offline_stores.contrib.doris_offline_store import doris
from feast.infra.offline_stores.contrib.doris_offline_store.doris_source import (
    DorisSource,
)
from feast.infra.offline_stores.offline_utils import get_offline_store_from_config
from feast.types import Int64


@pytest.fixture
def config() -> RepoConfig:
    return RepoConfig(
        project="test",
        registry="registry.db",
        provider="local",
        offline_store=dict(
            type="doris",
            host="localhost",
            user="a@b",
            password="x:/?#",  # pragma: allowlist secret
            database="training",
        ),
    )


def test_source_round_trip() -> None:
    source = DorisSource(
        table="training.order",
        timestamp_field="ts",
        created_timestamp_column="created",
        field_mapping={"count": "trips"},
        description="daily trips",
        tags={"team": "ml"},
        owner="owner",
    )
    assert source.get_table_query_string() == "`training`.`order`"
    assert DataSource.from_proto(source.to_proto()) == source
    query = DorisSource(name="q", query="SELECT * FROM trips;")
    assert DataSource.from_proto(query.to_proto()) == query
    assert query.get_table_query_string() == "(SELECT * FROM trips)"
    with pytest.raises(ValueError):
        DorisSource(table="t", query="select 1")
    with pytest.raises(ValueError):
        DorisSource(name="empty")
    with pytest.raises(DataSourceNoNameException):
        DorisSource(query="select 1")


def test_config_and_inference(config: RepoConfig) -> None:
    assert isinstance(
        get_offline_store_from_config(config.offline_store), doris.DorisOfflineStore
    )
    assert "x:/?#" not in repr(config.offline_store)
    source = DorisSource(table="trips")
    empty = pa.table(
        {
            "id": pa.array([], type=pa.int64()),
            "ts": pa.array([], type=pa.timestamp("us")),
        }
    )
    with patch.dict("sys.modules", connectorx=MagicMock()) as modules:
        read = modules["connectorx"].read_sql
        read.return_value = empty
        columns = source.get_table_column_names_and_types(config)
        read.assert_called_once_with(
            "mysql://a%40b:x%3A%2F%3F%23@localhost:9030/training?prefer_socket=false",  # pragma: allowlist secret
            "SELECT /*+ SET_VAR(enable_server_side_prepared_statement=false) */ "
            "* FROM `trips` AS src LIMIT 0",
            return_type="arrow",
            protocol="text",
        )
    convert = source.source_datatype_to_feast_value_type()
    assert [(k, convert(t)) for k, t in columns] == [
        ("id", ValueType.INT64),
        ("ts", ValueType.UNIX_TIMESTAMP),
    ]


def test_connectorx_is_optional(config: RepoConfig) -> None:
    with patch.dict("sys.modules", connectorx=None):
        source = DorisSource(table="trips")
        assert DataSource.from_proto(source.to_proto()) == source
        with pytest.raises(FeastExtrasDependencyImportError, match=r"feast\[doris\]"):
            source.validate(config)


def test_pull_queries(config: RepoConfig) -> None:
    source = DorisSource(table="order")
    start = datetime(2025, 1, 1, 1, tzinfo=timezone(timedelta(hours=1)))
    job = doris.DorisOfflineStore.pull_latest_from_table_or_query(
        config,
        source,
        ["id", "region"],
        ["count"],
        "ts",
        "created",
        start,
        start + timedelta(days=1),
    )
    sql = job.to_sql()
    assert "PARTITION BY `id`, `region` ORDER BY `ts` DESC, `created` DESC" in sql
    assert "2025-01-01 00:00:00.000000" in sql
    assert "2025-01-02 00:00:00.000000" in sql
    job = doris.DorisOfflineStore.pull_all_from_table_or_query(
        config, source, ["id"], ["count"], "ts", end_date=start
    )
    assert "WHERE `ts` <=" in job.to_sql()
    assert "ROW_NUMBER" not in job.to_sql()
    with patch.object(doris, "read_sql", return_value=pa.table({"count": [5]})) as read:
        assert job.to_df()["count"].tolist() == [5]
        read.assert_called_once_with(config, job.to_sql())


def test_history_preserves_entity_rows(config: RepoConfig) -> None:
    source = DorisSource(
        table="events",
        timestamp_field="ts",
        created_timestamp_column="created",
        field_mapping={"value": "trips"},
    )
    user = Entity(name="user", join_keys=["user_id"], value_type=ValueType.INT64)
    view = FeatureView(
        name="stats",
        entities=[user],
        schema=[Field(name="trips", dtype=Int64)],
        ttl=timedelta(hours=1, microseconds=1),
        source=source,
    )
    view.entity_columns = [Field(name="user_id", dtype=Int64)]
    view = view.with_join_key_map({"user_id": "customer"})
    frame = pd.DataFrame(
        {
            "customer": ["abc'\\", "abc'\\"],
            "event_timestamp": [pd.Timestamp("2025-01-01")] * 2,
            "request": [1, 2],
        }
    )
    job = doris.DorisOfflineStore.get_historical_features(
        config,
        [view],
        ["stats:trips"],
        frame,
        MagicMock(),
        "test",
        full_feature_names=True,
        filter_by_created_timestamp=True,
    )
    sql = job.to_sql()
    assert "f.`user_id` = e.`customer`" in sql
    assert "f.`value` AS `stats__trips`" in sql
    assert "f.`ts` >= MICROSECONDS_SUB(e.`event_timestamp`, 3600000001)" in sql
    assert "f.`created` <= e.`event_timestamp`" in sql
    assert "abc" not in sql and "request" not in sql
    result = pa.table({"__feast_id": [1, 0], "stats__trips": [3, 3]})
    with patch.object(doris, "read_sql", return_value=result):
        assert job.to_arrow().to_pydict() == {
            **frame.iloc[::-1].to_dict("list"),
            "stats__trips": [3, 3],
        }
    with pytest.raises(FeastEntityDFMissingColumnsError):
        doris.DorisOfflineStore.get_historical_features(
            config,
            [view],
            ["stats:trips"],
            frame.drop(columns="customer"),
            MagicMock(),
            "test",
        )
