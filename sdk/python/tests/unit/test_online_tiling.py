"""Online tile merge must reproduce the offline/batch tiling result.

The equality asserted here is the *window-consistency* property: a windowed
aggregation served online by merging per-hop tiles
(:func:`merge_tiles_for_window`) matches, cell for cell, what the offline
pipeline computes via cumulative tiles + subtraction
(:func:`apply_sawtooth_window_tiling` + :func:`convert_cumulative_to_windowed`)
for the same ``(entity, as_of)``.
"""

from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd
import pytest

from feast.aggregation import Aggregation
from feast.aggregation.tiling import (
    apply_sawtooth_window_tiling,
    build_online_tiles,
    convert_cumulative_to_windowed,
    merge_tiles_for_window,
)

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


def _epoch_ms(ts: pd.Timestamp) -> int:
    ts = pd.Timestamp(ts)
    epoch = pd.Timestamp(0, tz=ts.tz) if ts.tz is not None else pd.Timestamp(0)
    return int((ts - epoch) // pd.Timedelta(milliseconds=1))


def _equal(a: float, b: float) -> bool:
    if np.isnan(a) and np.isnan(b):
        return True
    return a == pytest.approx(b, rel=1e-9, abs=1e-9)


@pytest.mark.parametrize("function", ["sum", "count", "max", "min", "avg"])
def test_online_merge_matches_offline_tiling(function: str) -> None:
    aggs = [Aggregation(column="amount", function=function, time_window=WINDOW)]
    feature = aggs[0].resolved_name(WINDOW)
    df = _events()

    cumulative = apply_sawtooth_window_tiling(df, aggs, KEYS, TS, WINDOW, HOP)
    offline = convert_cumulative_to_windowed(cumulative, KEYS, TS, WINDOW, aggs)
    online_tiles = build_online_tiles(df, aggs, KEYS, TS, WINDOW, HOP)

    assert not offline.empty
    compared = 0
    for _, offline_row in offline.iterrows():
        as_of_ms = _epoch_ms(offline_row[TS])
        merged = merge_tiles_for_window(online_tiles, aggs, KEYS, TS, WINDOW, as_of_ms)
        match = merged[merged["driver_id"] == offline_row["driver_id"]]
        assert len(match) == 1, (offline_row["driver_id"], as_of_ms)
        online_val = float(match.iloc[0][feature])
        offline_val = float(offline_row[feature])
        assert _equal(online_val, offline_val), (
            function,
            offline_row["driver_id"],
            as_of_ms,
            online_val,
            offline_val,
        )
        compared += 1
    assert compared > 0


@pytest.mark.parametrize(
    "function, reduce",
    [
        ("sum", lambda s: float(s.sum())),
        ("count", lambda s: float(s.count())),
        ("max", lambda s: float(s.max())),
        ("min", lambda s: float(s.min())),
        ("avg", lambda s: float(s.mean())),
    ],
)
def test_online_merge_full_window_equals_direct_aggregation(function, reduce) -> None:
    # A window covering all data makes the sawtooth window exact, so the merged
    # value must equal a plain groupby aggregation over every event.
    window = timedelta(days=365)
    aggs = [Aggregation(column="amount", function=function, time_window=window)]
    feature = aggs[0].resolved_name(window)
    df = _events()

    online_tiles = build_online_tiles(df, aggs, KEYS, TS, window, HOP)
    as_of_ms = int(online_tiles["_tile_end"].max())
    merged = merge_tiles_for_window(online_tiles, aggs, KEYS, TS, window, as_of_ms)

    expected = df.groupby("driver_id")["amount"].apply(reduce)
    assert set(merged["driver_id"]) == set(expected.index)
    for _, row in merged.iterrows():
        assert _equal(float(row[feature]), float(expected[row["driver_id"]]))


def test_empty_input_returns_empty() -> None:
    aggs = [Aggregation(column="amount", function="sum", time_window=WINDOW)]
    empty = pd.DataFrame({"driver_id": [], "amount": [], TS: []})
    tiles = build_online_tiles(empty, aggs, KEYS, TS, WINDOW, HOP)
    assert tiles.empty
    merged = merge_tiles_for_window(tiles, aggs, KEYS, TS, WINDOW, 0)
    assert merged.empty
