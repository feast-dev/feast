"""Point-in-time joins over a FileSource made of several Parquet files.

Dask reads each file as one partition. An entity row with no usable source row
has a null event timestamp after the join, and must lose to every real match,
whichever partition it lands in.
"""

from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import List, Optional

import pandas as pd
import pytest

from feast import Entity, FeatureStore, FeatureView, Field, FileSource, RepoConfig
from feast.types import Int64
from feast.value_type import ValueType

START = datetime(2025, 1, 1, tzinfo=timezone.utc)
DAYS = 7


def _daily_rows() -> pd.DataFrame:
    """Drivers 1 to 20, one row a day, value = driver * 100 + day."""
    return pd.DataFrame(
        [
            {
                "driver_id": driver,
                "event_timestamp": START + timedelta(days=day),
                "created_ts": START + timedelta(days=day + 1),
                "value": driver * 100 + day,
            }
            for day in range(1, DAYS + 1)
            for driver in range(1, 21)
        ]
    )


def _retrieve(
    tmp_path: Path,
    rows: pd.DataFrame,
    files: int,
    entity_df: pd.DataFrame,
    filter_by_created_timestamp: bool = False,
) -> List[Optional[int]]:
    source_dir = tmp_path / "stats"
    source_dir.mkdir()
    size = len(rows) // files
    for i in range(files):
        rows.iloc[i * size : (i + 1) * size].to_parquet(
            source_dir / f"part-{i}.parquet", index=False
        )
    driver = Entity(name="driver", join_keys=["driver_id"], value_type=ValueType.INT64)
    view = FeatureView(
        name="stats",
        entities=[driver],
        schema=[Field(name="value", dtype=Int64)],
        source=FileSource(
            path=str(source_dir),
            timestamp_field="event_timestamp",
            created_timestamp_column="created_ts",
        ),
        ttl=timedelta(0),
    )
    store = FeatureStore(
        config=RepoConfig(
            project="multi_file",
            registry=str(tmp_path / "registry.db"),
            provider="local",
            offline_store={"type": "file"},
            online_store={"type": "sqlite", "path": str(tmp_path / "online.db")},
        )
    )
    store.apply([driver, view])
    result = store.get_historical_features(
        entity_df=entity_df,
        features=["stats:value"],
        filter_by_created_timestamp=filter_by_created_timestamp,
    ).to_df()
    assert len(result) == len(entity_df)
    values = result.set_index("driver_id")["value"]
    return [
        None if pd.isna(values[driver_id]) else int(values[driver_id])
        for driver_id in entity_df["driver_id"]
    ]


@pytest.mark.parametrize("files", [1, DAYS])
def test_unknown_entity_keeps_its_row(tmp_path: Path, files: int) -> None:
    entity_df = pd.DataFrame(
        {
            "driver_id": [1, 2, 3, 999],
            "event_timestamp": [START + timedelta(days=30)] * 4,
        }
    )

    values = _retrieve(tmp_path, _daily_rows(), files, entity_df)

    assert values == [107, 207, 307, None]


@pytest.mark.parametrize("files", [1, DAYS])
def test_rows_created_too_late_do_not_hide_earlier_rows(
    tmp_path: Path, files: int
) -> None:
    # Each row is created one day after its event, so the latest row that was
    # visible at the request time is the one from the day before.
    entity_df = pd.DataFrame(
        {
            "driver_id": [1, 2, 3],
            "event_timestamp": [START + timedelta(days=day) for day in (2, 4, 7)],
        }
    )

    values = _retrieve(
        tmp_path, _daily_rows(), files, entity_df, filter_by_created_timestamp=True
    )

    assert values == [101, 203, 306]


@pytest.mark.parametrize("files", [1, DAYS])
def test_source_row_without_event_timestamp_loses_to_dated_rows(
    tmp_path: Path, files: int
) -> None:
    rows = _daily_rows()
    undated = (rows["driver_id"] == 1) & (rows["value"] == 103)
    rows.loc[undated, "event_timestamp"] = pd.NaT
    rows.loc[undated, "value"] = -5
    entity_df = pd.DataFrame(
        {
            "driver_id": [1, 2, 3],
            "event_timestamp": [START + timedelta(days=day) for day in (2, 4, 7)],
        }
    )

    values = _retrieve(tmp_path, rows, files, entity_df)

    assert values == [102, 204, 307]
