from datetime import date, datetime, timezone
from typing import Any, Dict, Iterator, Optional
from unittest.mock import MagicMock, patch
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import pytest

from feast.infra.offline_stores.contrib.trino_offline_store.trino import (
    TrinoOfflineStore,
    TrinoOfflineStoreConfig,
    _trino_monitoring_table_name,
    _trino_pandas_upsert,
    _trino_sql_literal,
    _trino_table_with_clause,
)
from feast.infra.offline_stores.contrib.trino_offline_store.trino_source import (
    TrinoSource,
)
from feast.infra.online_stores.sqlite import SqliteOnlineStoreConfig
from feast.repo_config import RepoConfig

NEW_YORK = ZoneInfo("America/New_York")


def _repo_config(
    dataset: str = "feast", connector: Optional[Dict[str, str]] = None
) -> RepoConfig:
    return RepoConfig(
        registry="file:///tmp/registry.db",
        project="test_project",
        provider="local",
        online_store=SqliteOnlineStoreConfig(type="sqlite"),
        offline_store=TrinoOfflineStoreConfig(
            host="localhost",
            port=8080,
            catalog="memory",
            user="feast",
            connector=connector or {"type": "memory"},
            dataset=dataset,
        ),
        entity_key_serialization_version=3,
    )


@pytest.fixture
def trino_client() -> Iterator[MagicMock]:
    with patch(
        "feast.infra.offline_stores.contrib.trino_offline_store.trino._get_trino_client"
    ) as get_trino_client:
        yield get_trino_client.return_value


@pytest.mark.parametrize(
    "value, literal",
    [
        (None, "NULL"),
        (float("nan"), "NULL"),
        (True, "TRUE"),
        (np.bool_(False), "FALSE"),
        (3, "3"),
        (2.5, "2.5"),
        (
            datetime(2025, 1, 1, 10, tzinfo=NEW_YORK),
            "TIMESTAMP '2025-01-01 15:00:00.000000'",
        ),
        (
            pd.Timestamp("2025-01-01 10:00", tz="America/New_York"),
            "TIMESTAMP '2025-01-01 15:00:00.000000'",
        ),
        (np.datetime64("2025-01-01T10:00"), "TIMESTAMP '2025-01-01 10:00:00.000000'"),
        (date(2025, 1, 2), "DATE '2025-01-02'"),
        ("o'brien", "'o''brien'"),
    ],
)
def test_sql_literal(value: Any, literal: str) -> None:
    assert _trino_sql_literal(value) == literal


def test_monitoring_table_name_includes_dataset_when_set() -> None:
    assert _trino_monitoring_table_name(_repo_config(), "metrics") == (
        "memory.feast.metrics"
    )
    assert _trino_monitoring_table_name(_repo_config(dataset=""), "metrics") == (
        "memory.metrics"
    )


@pytest.mark.parametrize(
    "connector, clause",
    [
        ({"type": "memory"}, ""),
        ({"type": "hive"}, "WITH (format = 'parquet')"),
        ({"type": "iceberg", "file_format": "orc"}, "WITH (format = 'orc')"),
    ],
)
def test_table_with_clause_sets_format_for_hive_and_iceberg(
    connector: Dict[str, str], clause: str
) -> None:
    assert _trino_table_with_clause(_repo_config(connector=connector)) == clause


def test_pandas_upsert_replaces_rows_with_matching_keys() -> None:
    old = pd.DataFrame({"k": [1, 2], "v": ["a", "b"]})
    new = pd.DataFrame({"k": [2, 3], "v": ["B", "c"]})

    upserted = _trino_pandas_upsert(old, new, ["k"])

    assert upserted.to_dict("list") == {"k": [1, 2, 3], "v": ["a", "B", "c"]}


def test_pandas_upsert_into_empty_returns_new_rows() -> None:
    new = pd.DataFrame({"k": [2, 3], "v": ["B", "c"]})

    upserted = _trino_pandas_upsert(new.iloc[0:0], new, ["k"])

    assert upserted.to_dict("list") == {"k": [2, 3], "v": ["B", "c"]}


def test_pandas_upsert_without_key_columns_appends() -> None:
    old = pd.DataFrame({"k": [1], "v": ["a"]})
    new = pd.DataFrame({"k": [1], "v": ["A"]})

    upserted = _trino_pandas_upsert(old, new, ["missing"])

    assert upserted.to_dict("list") == {"k": [1, 1], "v": ["a", "A"]}


@pytest.mark.parametrize(
    "rows, expected",
    [
        ([], None),
        ([[None]], None),
        ([[datetime(2025, 1, 1, 10)]], datetime(2025, 1, 1, 10, tzinfo=timezone.utc)),
        ([[date(2025, 1, 2)]], datetime(2025, 1, 2, tzinfo=timezone.utc)),
        ([["2025-01-01 10:00:00"]], datetime(2025, 1, 1, 10, tzinfo=timezone.utc)),
    ],
)
def test_monitoring_max_timestamp_is_utc(
    trino_client: MagicMock, rows: Any, expected: Optional[datetime]
) -> None:
    trino_client.execute_query.return_value.data = rows

    max_ts = TrinoOfflineStore.get_monitoring_max_timestamp(
        config=_repo_config(),
        data_source=TrinoSource(name="src", table="memory.feast.src"),
        timestamp_field="event_timestamp",
    )

    assert max_ts == expected
