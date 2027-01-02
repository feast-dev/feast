from datetime import datetime, timezone

import dask.dataframe as dd
import pandas as pd

from feast.feature_view import DUMMY_ENTITY_ID, DUMMY_ENTITY_VAL
from feast.infra.offline_stores import dask as dask_mod
from feast.infra.offline_stores.dask import (
    DaskOfflineStore,
    DaskOfflineStoreConfig,
)
from feast.infra.offline_stores.file_source import FileSource
from feast.repo_config import RepoConfig


def _config() -> RepoConfig:
    return RepoConfig(
        project="test_project",
        registry="unused",
        provider="local",
        offline_store=DaskOfflineStoreConfig(type="dask"),
    )


def _file_source(created_timestamp_column: str | None = None) -> FileSource:
    return FileSource(
        path="unused.parquet",
        timestamp_field="event_timestamp",
        created_timestamp_column=created_timestamp_column,
    )


def test_pull_latest_no_join_keys_returns_single_latest_row(monkeypatch):
    t1 = datetime(2025, 1, 1, 10, 0, tzinfo=timezone.utc)
    t2 = datetime(2025, 1, 1, 11, 0, tzinfo=timezone.utc)
    t3 = datetime(2025, 1, 1, 12, 0, tzinfo=timezone.utc)

    source_pdf = pd.DataFrame(
        {
            "event_timestamp": [t2, t3, t1],
            "global_metric": [20.0, 30.0, 10.0],
        }
    )
    ddf = dd.from_pandas(source_pdf, npartitions=2)
    monkeypatch.setattr(dask_mod, "_read_datasource", lambda ds, repo_path: ddf)

    df = DaskOfflineStore.pull_latest_from_table_or_query(
        config=_config(),
        data_source=_file_source(),
        join_key_columns=[],
        feature_name_columns=["global_metric"],
        timestamp_field="event_timestamp",
        created_timestamp_column=None,
        start_date=t1,
        end_date=t3,
    ).to_df()

    assert len(df) == 1
    assert df[DUMMY_ENTITY_ID].tolist() == [DUMMY_ENTITY_VAL]
    assert df["global_metric"].tolist() == [30.0]


def test_pull_latest_no_join_keys_tiebreaks_by_created_timestamp(monkeypatch):
    t1 = datetime(2025, 1, 1, 10, 0, tzinfo=timezone.utc)
    t2 = datetime(2025, 1, 1, 12, 0, tzinfo=timezone.utc)
    c1 = datetime(2025, 1, 1, 12, 5, tzinfo=timezone.utc)
    c2 = datetime(2025, 1, 1, 12, 10, tzinfo=timezone.utc)

    source_pdf = pd.DataFrame(
        {
            "event_timestamp": [t2, t1, t2],
            "created_ts": [c2, c1, c1],
            "global_metric": [99.0, 10.0, 50.0],
        }
    )
    ddf = dd.from_pandas(source_pdf, npartitions=2)
    monkeypatch.setattr(dask_mod, "_read_datasource", lambda ds, repo_path: ddf)

    df = DaskOfflineStore.pull_latest_from_table_or_query(
        config=_config(),
        data_source=_file_source(created_timestamp_column="created_ts"),
        join_key_columns=[],
        feature_name_columns=["global_metric"],
        timestamp_field="event_timestamp",
        created_timestamp_column="created_ts",
        start_date=t1,
        end_date=t2,
    ).to_df()

    assert len(df) == 1
    assert df[DUMMY_ENTITY_ID].tolist() == [DUMMY_ENTITY_VAL]
    assert df["global_metric"].tolist() == [99.0]


def test_pull_latest_no_join_keys_empty_window(monkeypatch):
    t1 = datetime(2025, 1, 1, 10, 0, tzinfo=timezone.utc)
    start = datetime(2025, 1, 2, 0, 0, tzinfo=timezone.utc)
    end = datetime(2025, 1, 3, 0, 0, tzinfo=timezone.utc)

    source_pdf = pd.DataFrame(
        {
            "event_timestamp": [t1],
            "global_metric": [10.0],
        }
    )
    ddf = dd.from_pandas(source_pdf, npartitions=1)
    monkeypatch.setattr(dask_mod, "_read_datasource", lambda ds, repo_path: ddf)

    df = DaskOfflineStore.pull_latest_from_table_or_query(
        config=_config(),
        data_source=_file_source(),
        join_key_columns=[],
        feature_name_columns=["global_metric"],
        timestamp_field="event_timestamp",
        created_timestamp_column=None,
        start_date=start,
        end_date=end,
    ).to_df()

    assert len(df) == 0
    assert DUMMY_ENTITY_ID in df.columns
