"""DuckDB monitoring must not depend on the time zone of the machine."""

from datetime import datetime, timedelta, timezone

import duckdb
import pandas as pd
import pytest

from feast.infra.offline_stores.duckdb import (
    DuckDBOfflineStore,
    DuckDBOfflineStoreConfig,
)
from feast.infra.offline_stores.file_source import FileSource
from feast.repo_config import RepoConfig

NEWEST = datetime(2026, 1, 2, tzinfo=timezone.utc)


@pytest.fixture(params=["UTC", "America/Toronto", "Asia/Kolkata"])
def machine_time_zone(request, monkeypatch):
    connect = duckdb.connect

    def _connect(*args, **kwargs):
        conn = connect(*args, **kwargs)
        conn.execute(f"SET TimeZone = '{request.param}'")
        return conn

    monkeypatch.setattr(duckdb, "connect", _connect)
    return request.param


def _config(tmp_path) -> RepoConfig:
    return RepoConfig(
        project="duckdb_test",
        registry=str(tmp_path / "registry.db"),
        provider="local",
        offline_store=DuckDBOfflineStoreConfig(),
        entity_key_serialization_version=3,
        repo_path=tmp_path,
    )


def _hourly_source(tmp_path, with_zone: bool) -> FileSource:
    """48 hourly rows up to NEWEST; both features are null in the newest five."""
    hours = range(48)
    timestamps = pd.Series([NEWEST - timedelta(hours=h) for h in hours])
    if not with_zone:
        timestamps = timestamps.dt.tz_localize(None)
    path = tmp_path / "driver_stats.parquet"
    pd.DataFrame(
        {
            "conv_rate": [None if h < 5 else 0.5 for h in hours],
            "city": [None if h < 5 else "Toronto" for h in hours],
            "event_timestamp": timestamps,
        }
    ).to_parquet(path)
    return FileSource(path=str(path), timestamp_field="event_timestamp")


@pytest.mark.parametrize("with_zone", [True, False])
def test_window_covers_the_same_rows_in_every_time_zone(
    tmp_path, machine_time_zone, with_zone
):
    metrics = DuckDBOfflineStore.compute_monitoring_metrics(
        config=_config(tmp_path),
        data_source=_hourly_source(tmp_path, with_zone),
        feature_columns=[("conv_rate", "numeric"), ("city", "categorical")],
        timestamp_field="event_timestamp",
        start_date=NEWEST - timedelta(days=1),
        end_date=NEWEST,
    )

    counts = {m["feature_name"]: (m["row_count"], m["null_count"]) for m in metrics}
    assert counts == {"conv_rate": (25, 5), "city": (25, 5)}


@pytest.mark.parametrize("with_zone", [True, False])
def test_newest_timestamp_is_in_utc(tmp_path, machine_time_zone, with_zone):
    newest = DuckDBOfflineStore.get_monitoring_max_timestamp(
        config=_config(tmp_path),
        data_source=_hourly_source(tmp_path, with_zone),
        timestamp_field="event_timestamp",
    )

    assert newest == NEWEST
    # The monitoring service stores the date of this value as the metric date.
    assert newest.date() == NEWEST.date()
