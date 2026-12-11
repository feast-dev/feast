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
    combine_tiles,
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


def test_combine_tiles_merges_same_hop_across_writes() -> None:
    # Two writes land events in the SAME hop; combine_tiles must merge their IRs
    # so the window value equals an aggregate over the union of both events.
    aggs = [
        Aggregation(column="amount", function="sum", time_window=WINDOW),
        Aggregation(column="amount", function="max", time_window=WINDOW),
        Aggregation(column="amount", function="min", time_window=WINDOW),
        Aggregation(column="amount", function="avg", time_window=WINDOW),
    ]
    ts = datetime(2025, 3, 1, 0, 7, tzinfo=timezone.utc)
    first = pd.DataFrame([{"driver_id": 1, "amount": 10.0, TS: ts}])
    second = pd.DataFrame([{"driver_id": 1, "amount": 7.0, TS: ts}])

    stored = build_online_tiles(first, aggs, KEYS, TS, WINDOW, HOP)
    incoming = build_online_tiles(second, aggs, KEYS, TS, WINDOW, HOP)
    combined = combine_tiles(stored, incoming, aggs, KEYS, WINDOW)

    # Same single hop, not two rows.
    assert len(combined) == 1

    as_of_ms = int(combined["_tile_end"].max())
    merged = merge_tiles_for_window(combined, aggs, KEYS, TS, WINDOW, as_of_ms)
    row = merged.iloc[0]
    assert float(row[aggs[0].resolved_name(WINDOW)]) == pytest.approx(17.0)  # sum
    assert float(row[aggs[1].resolved_name(WINDOW)]) == pytest.approx(10.0)  # max
    assert float(row[aggs[2].resolved_name(WINDOW)]) == pytest.approx(7.0)  # min
    assert float(row[aggs[3].resolved_name(WINDOW)]) == pytest.approx(8.5)  # avg


def test_combine_tiles_no_existing_is_identity() -> None:
    aggs = [Aggregation(column="amount", function="sum", time_window=WINDOW)]
    ts = datetime(2025, 3, 1, 0, 7, tzinfo=timezone.utc)
    incoming = build_online_tiles(
        pd.DataFrame([{"driver_id": 1, "amount": 10.0, TS: ts}]),
        aggs,
        KEYS,
        TS,
        WINDOW,
        HOP,
    )
    combined = combine_tiles(pd.DataFrame(), incoming, aggs, KEYS, WINDOW)
    pd.testing.assert_frame_equal(combined, incoming)


def test_combine_tiles_all_null_incoming_preserves_stored_extremes() -> None:
    # A valid tile is stored, then a batch whose aggregated column is entirely
    # null lands in the SAME hop. Its max/min IRs are NaN; the combine must
    # treat a missing incoming IR as the identity and keep the stored extreme,
    # not let max(NaN, 10)/min(NaN, 10) wipe it.
    aggs = [
        Aggregation(column="amount", function="max", time_window=WINDOW),
        Aggregation(column="amount", function="min", time_window=WINDOW),
    ]
    ts = datetime(2025, 3, 1, 0, 7, tzinfo=timezone.utc)
    stored = build_online_tiles(
        pd.DataFrame([{"driver_id": 1, "amount": 10.0, TS: ts}]),
        aggs,
        KEYS,
        TS,
        WINDOW,
        HOP,
    )
    incoming = build_online_tiles(
        pd.DataFrame([{"driver_id": 1, "amount": np.nan, TS: ts}]),
        aggs,
        KEYS,
        TS,
        WINDOW,
        HOP,
    )
    # Precondition: the all-null batch really does carry NaN max/min IRs.
    max_ir = f"_tail_{aggs[0].resolved_name(WINDOW)}"
    min_ir = f"_tail_{aggs[1].resolved_name(WINDOW)}"
    assert np.isnan(float(incoming.iloc[0][max_ir]))
    assert np.isnan(float(incoming.iloc[0][min_ir]))

    combined = combine_tiles(stored, incoming, aggs, KEYS, WINDOW)
    assert len(combined) == 1
    as_of_ms = int(combined["_tile_end"].max())
    merged = merge_tiles_for_window(combined, aggs, KEYS, TS, WINDOW, as_of_ms)
    row = merged.iloc[0]
    assert float(row[aggs[0].resolved_name(WINDOW)]) == pytest.approx(10.0)  # max kept
    assert float(row[aggs[1].resolved_name(WINDOW)]) == pytest.approx(10.0)  # min kept
