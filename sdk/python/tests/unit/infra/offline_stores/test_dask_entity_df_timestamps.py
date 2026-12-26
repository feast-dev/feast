from datetime import date, datetime, timedelta, timezone
from io import StringIO
from pathlib import Path

import pandas as pd
import pytest

from feast import Entity, FeatureStore, FeatureView, Field, FileSource, RepoConfig
from feast.types import Int64, ValueType


@pytest.fixture
def store(tmp_path: Path) -> FeatureStore:
    source = tmp_path / "stats.parquet"
    pd.DataFrame(
        {
            "driver_id": [1001, 1002],
            "event_timestamp": [
                datetime(2024, 4, 12, 9, tzinfo=timezone.utc),
                datetime(2024, 4, 12, 9, tzinfo=timezone.utc),
            ],
            "trips_today": [7, 3],
        }
    ).to_parquet(source)

    store = FeatureStore(
        config=RepoConfig(
            project="entity_df_timestamps",
            registry=str(tmp_path / "registry.db"),
            provider="local",
            offline_store={"type": "file"},
            online_store={"type": "sqlite", "path": str(tmp_path / "online.db")},
        )
    )
    driver = Entity(name="driver", join_keys=["driver_id"], value_type=ValueType.INT64)
    store.apply(
        [
            driver,
            FeatureView(
                name="driver_hourly_stats",
                entities=[driver],
                ttl=timedelta(days=1),
                schema=[Field(name="trips_today", dtype=Int64)],
                source=FileSource(path=str(source), timestamp_field="event_timestamp"),
            ),
        ]
    )
    return store


def _trips(store: FeatureStore, entity_df: pd.DataFrame) -> dict:
    df = store.get_historical_features(
        entity_df=entity_df, features=["driver_hourly_stats:trips_today"]
    ).to_df()
    return dict(zip(df["driver_id"], df["trips_today"]))


def test_timestamps_read_from_csv(store):
    # pd.read_csv leaves the timestamps as strings, like in the point-in-time joins docs
    entity_df = pd.read_csv(
        StringIO(
            "event_timestamp,driver_id\n"
            "2024-04-12 10:00:00,1001\n"
            "2024-04-12 10:00:00,1002\n"
        )
    )
    assert entity_df["event_timestamp"].dtype == object

    assert _trips(store, entity_df) == {1001: 7, 1002: 3}


def test_timestamps_in_different_time_zones(store):
    ist = timezone(timedelta(hours=5, minutes=30))
    entity_df = pd.DataFrame(
        {
            "driver_id": [1001, 1002],
            "event_timestamp": [
                datetime(2024, 4, 12, 10, tzinfo=timezone.utc),
                datetime(2024, 4, 12, 15, 30, tzinfo=ist),  # 10:00 UTC
            ],
        }
    )
    assert entity_df["event_timestamp"].dtype == object

    assert _trips(store, entity_df) == {1001: 7, 1002: 3}


def test_date_timestamps(store):
    entity_df = pd.DataFrame(
        {"driver_id": [1001, 1002], "event_timestamp": [date(2024, 4, 13)] * 2}
    )

    assert _trips(store, entity_df) == {1001: 7, 1002: 3}


def test_naive_timestamps_are_utc(store):
    entity_df = pd.DataFrame(
        {
            "driver_id": [1001, 1002],
            # 08:59 UTC is before the feature row, 10:00 UTC is after it
            "event_timestamp": [
                datetime(2024, 4, 12, 8, 59),
                datetime(2024, 4, 12, 10),
            ],
        }
    )

    trips = _trips(store, entity_df)
    assert pd.isna(trips[1001])
    assert trips[1002] == 3
