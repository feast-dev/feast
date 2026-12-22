from datetime import datetime, timezone

import pandas as pd
import pytest

from feast.infra.offline_stores.dask import DaskOfflineStore, DaskOfflineStoreConfig
from feast.infra.offline_stores.file_source import FileSource
from feast.repo_config import RepoConfig

SOURCE_COLUMNS = [
    "driver_id",
    "conv_rate",
    "acc_rate",
    "avg_daily_trips",
    "event_timestamp",
    "created",
]


@pytest.mark.parametrize(
    "pull",
    [
        DaskOfflineStore.pull_latest_from_table_or_query,
        DaskOfflineStore.pull_all_from_table_or_query,
    ],
)
def test_pull_returns_columns_in_the_requested_order(tmp_path, pull):
    """The order must not depend on string hashing, because offline_write_batch
    compares it with the column order of the batch source."""
    timestamp = datetime(2026, 1, 1, tzinfo=timezone.utc)
    path = tmp_path / "driver_stats.parquet"
    pd.DataFrame(
        [[1, 0.5, 0.25, 7, timestamp, timestamp]], columns=SOURCE_COLUMNS
    ).to_parquet(path)
    config = RepoConfig(
        project="test",
        provider="local",
        registry=str(tmp_path / "registry.db"),
        offline_store=DaskOfflineStoreConfig(type="dask"),
        entity_key_serialization_version=3,
    )

    table = pull(
        config=config,
        data_source=FileSource(path=str(path), timestamp_field="event_timestamp"),
        join_key_columns=["driver_id"],
        feature_name_columns=["conv_rate", "acc_rate", "avg_daily_trips"],
        timestamp_field="event_timestamp",
        created_timestamp_column="created",
        start_date=datetime(2025, 12, 31, tzinfo=timezone.utc),
        end_date=datetime(2026, 1, 2, tzinfo=timezone.utc),
    ).to_arrow()

    assert table.column_names == SOURCE_COLUMNS
    assert table.num_rows == 1
