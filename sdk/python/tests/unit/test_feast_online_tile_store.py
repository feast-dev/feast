"""The generic FeastOnlineTileStore must serve offline-consistent windows
through the real Feast online-store interface.

It is exercised against SqliteOnlineStore, but it only ever calls
``online_write_batch`` / ``online_read`` -- the methods every online store
implements -- so passing here is evidence the adapter works for any backend
without per-store code.
"""

from datetime import datetime, timedelta, timezone
from tempfile import mkstemp

import numpy as np
import pandas as pd
import pytest

from feast import FeatureView, FileSource
from feast.aggregation import Aggregation
from feast.aggregation.tiling import (
    FeastOnlineTileStore,
    apply_sawtooth_window_tiling,
    convert_cumulative_to_windowed,
    read_online_window,
    write_online_tiles,
)
from feast.data_format import ParquetFormat
from feast.field import Field
from feast.infra.online_stores.sqlite import (
    SqliteOnlineStore,
    SqliteOnlineStoreConfig,
)
from feast.repo_config import RepoConfig
from feast.types import Float32

WINDOW = timedelta(hours=1)
HOP = timedelta(minutes=15)
TS = "event_timestamp"
KEYS = ["driver_id"]


def _events() -> pd.DataFrame:
    base = datetime(2025, 3, 1, 0, 0, tzinfo=timezone.utc)
    by_driver = {
        1: [
            (0, 10.0),
            (5, 20.0),
            (20, 5.0),
            (40, 8.0),
            (70, 30.0),
            (95, 2.0),
            (130, 50.0),
        ],
        2: [(3, 1.0), (10, 100.0), (50, 7.0), (65, 9.0), (120, 4.0)],
    }
    rows = [
        {"driver_id": driver, "amount": value, TS: base + timedelta(minutes=minute)}
        for driver, points in by_driver.items()
        for minute, value in points
    ]
    return pd.DataFrame(rows)


def _epoch_ms(ts) -> int:
    ts = pd.Timestamp(ts)
    epoch = pd.Timestamp(0, tz=ts.tz) if ts.tz is not None else pd.Timestamp(0)
    return int((ts - epoch) // pd.Timedelta(milliseconds=1))


def _equal(a: float, b: float) -> bool:
    if np.isnan(a) and np.isnan(b):
        return True
    return a == pytest.approx(b, rel=1e-9, abs=1e-9)


def _offline(df, aggs):
    cumulative = apply_sawtooth_window_tiling(df, aggs, KEYS, TS, WINDOW, HOP)
    return convert_cumulative_to_windowed(cumulative, KEYS, TS, WINDOW, aggs)


@pytest.fixture
def tile_store():
    _, registry_path = mkstemp()
    _, online_path = mkstemp()
    config = RepoConfig(
        registry=registry_path,
        project="default",
        provider="local",
        online_store=SqliteOnlineStoreConfig(path=online_path),
        entity_key_serialization_version=3,
    )
    feature_view = FeatureView(
        name="driver_hourly_tiles",
        entities=[],
        schema=[Field(name="placeholder", dtype=Float32)],
        source=FileSource(
            file_format=ParquetFormat(),
            path="file://feast/*",
            timestamp_field="event_timestamp",
        ),
        ttl=timedelta(days=2),
    )
    online_store = SqliteOnlineStore()
    online_store.update(config, [], [feature_view], [], [], partial=False)
    return FeastOnlineTileStore(online_store, config, feature_view, hop_size=HOP)


@pytest.mark.parametrize("function", ["sum", "count", "max", "min", "avg"])
def test_generic_store_matches_offline_tiling(tile_store, function: str) -> None:
    aggs = [Aggregation(column="amount", function=function, time_window=WINDOW)]
    feature = aggs[0].resolved_name(WINDOW)
    df = _events()
    offline = _offline(df, aggs)

    write_online_tiles(tile_store, "unused", df, aggs, KEYS, TS, WINDOW, HOP)

    served = 0
    for _, offline_row in offline.iterrows():
        as_of_ms = _epoch_ms(offline_row[TS])
        entity = {"driver_id": int(offline_row["driver_id"])}
        result = read_online_window(
            tile_store, "unused", aggs, KEYS, TS, WINDOW, [entity], as_of_ms
        )
        if result.empty:
            continue
        assert len(result) == 1
        assert _equal(float(result.iloc[0][feature]), float(offline_row[feature]))
        served += 1
    assert served > 0


def test_generic_store_serves_multiple_entities(tile_store) -> None:
    aggs = [
        Aggregation(column="amount", function="sum", time_window=WINDOW),
        Aggregation(column="amount", function="avg", time_window=WINDOW),
    ]
    df = _events()
    offline = _offline(df, aggs)

    write_online_tiles(tile_store, "unused", df, aggs, KEYS, TS, WINDOW, HOP)
    as_of_ms = int(max(_epoch_ms(ts) for ts in offline[TS]))

    result = read_online_window(
        tile_store,
        "unused",
        aggs,
        KEYS,
        TS,
        WINDOW,
        [{"driver_id": 1}, {"driver_id": 2}],
        as_of_ms,
    )
    assert set(result["driver_id"]) == {1, 2}

    for feature in ("sum_amount_3600s", "avg_amount_3600s"):
        for driver in (1, 2):
            expected = offline[
                (offline["driver_id"] == driver)
                & (offline[TS] == pd.to_datetime(as_of_ms, unit="ms"))
            ][feature].iloc[0]
            got = result[result["driver_id"] == driver][feature].iloc[0]
            assert _equal(float(got), float(expected))


def test_generic_store_upsert_is_idempotent(tile_store) -> None:
    aggs = [Aggregation(column="amount", function="sum", time_window=WINDOW)]
    df = _events()
    as_of_ms = _epoch_ms(datetime(2025, 3, 1, 2, 15, tzinfo=timezone.utc))

    write_online_tiles(tile_store, "unused", df, aggs, KEYS, TS, WINDOW, HOP)
    first = read_online_window(
        tile_store, "unused", aggs, KEYS, TS, WINDOW, [{"driver_id": 1}], as_of_ms
    )
    write_online_tiles(tile_store, "unused", df, aggs, KEYS, TS, WINDOW, HOP)
    second = read_online_window(
        tile_store, "unused", aggs, KEYS, TS, WINDOW, [{"driver_id": 1}], as_of_ms
    )

    assert _equal(
        float(first.iloc[0]["sum_amount_3600s"]),
        float(second.iloc[0]["sum_amount_3600s"]),
    )


def test_generic_store_unknown_entity_returns_empty(tile_store) -> None:
    aggs = [Aggregation(column="amount", function="sum", time_window=WINDOW)]
    df = _events()
    write_online_tiles(tile_store, "unused", df, aggs, KEYS, TS, WINDOW, HOP)
    as_of_ms = _epoch_ms(datetime(2025, 3, 1, 2, 15, tzinfo=timezone.utc))

    assert read_online_window(
        tile_store, "unused", aggs, KEYS, TS, WINDOW, [{"driver_id": 999}], as_of_ms
    ).empty


def test_generic_store_streaming_rewrite_of_a_hop_updates_value(tile_store) -> None:
    # A late event lands in a hop that was already written; re-materializing
    # that hop from the full event set overwrites the row (no double count).
    aggs = [Aggregation(column="amount", function="sum", time_window=WINDOW)]
    base = datetime(2025, 3, 1, 0, 0, tzinfo=timezone.utc)
    as_of_ms = _epoch_ms(base + timedelta(minutes=15))

    early = pd.DataFrame([{"driver_id": 1, "amount": 10.0, TS: base}])
    write_online_tiles(tile_store, "unused", early, aggs, KEYS, TS, WINDOW, HOP)
    before = read_online_window(
        tile_store, "unused", aggs, KEYS, TS, WINDOW, [{"driver_id": 1}], as_of_ms
    )
    assert _equal(float(before.iloc[0]["sum_amount_3600s"]), 10.0)

    # Same hop (minute 0-15), now with a second event; rebuild from both.
    full = pd.DataFrame(
        [
            {"driver_id": 1, "amount": 10.0, TS: base},
            {"driver_id": 1, "amount": 7.0, TS: base + timedelta(minutes=3)},
        ]
    )
    write_online_tiles(tile_store, "unused", full, aggs, KEYS, TS, WINDOW, HOP)
    after = read_online_window(
        tile_store, "unused", aggs, KEYS, TS, WINDOW, [{"driver_id": 1}], as_of_ms
    )
    assert _equal(float(after.iloc[0]["sum_amount_3600s"]), 17.0)
