"""Unit tests for the shared ``tile_and_window`` pandas pipeline.

``tile_and_window`` is the single implementation of windowed tiled aggregation
that the Spark, Ray and Flink compute engines call on their pandas partitions.
These tests pin its behavior directly (no engine required): that it equals the
manual cumulative-tile -> windowed -> dedup sequence, joins multiple windows into
one row per entity, re-attaches the created timestamp, returns a stable schema on
empty input, and -- via ``hop_range`` -- decays an entity that has been inactive
longer than the window instead of keeping a stale value.
"""

from datetime import datetime, timedelta, timezone
from typing import List

import pandas as pd
import pytest

from feast.aggregation import Aggregation
from feast.aggregation.tiling.orchestrator import (
    apply_sawtooth_window_tiling,
    compute_hop_range,
    tile_and_window,
)
from feast.aggregation.tiling.tile_subtraction import (
    convert_cumulative_to_windowed,
    deduplicate_keep_latest,
)

WINDOW = timedelta(hours=1)
WINDOW_2H = timedelta(hours=2)
HOP = timedelta(minutes=15)
TS = "event_timestamp"
KEYS = ["driver_id"]
BASE = datetime(2025, 3, 1, 0, 0, tzinfo=timezone.utc)


def _events() -> pd.DataFrame:
    by_driver = {
        1: [(0, 10.0), (5, 20.0), (20, 5.0), (40, 8.0), (70, 30.0), (130, 50.0)],
        2: [(3, 1.0), (10, 100.0), (50, 7.0), (65, 9.0), (120, 4.0)],
    }
    rows = [
        {"driver_id": driver, "amount": value, TS: BASE + timedelta(minutes=minute)}
        for driver, points in by_driver.items()
        for minute, value in points
    ]
    return pd.DataFrame(rows)


def _manual_single_window(
    df: pd.DataFrame, aggs: List[Aggregation], window: timedelta
) -> pd.DataFrame:
    """The hand-written tile -> window -> dedup sequence the engines used to inline."""
    hop_range = compute_hop_range(df[TS], HOP)
    tiles = apply_sawtooth_window_tiling(
        df=df.copy(),
        aggregations=aggs,
        group_by_keys=KEYS,
        timestamp_col=TS,
        window_size=window,
        hop_size=HOP,
        hop_range=hop_range,
    )
    windowed = convert_cumulative_to_windowed(
        tiles_df=tiles,
        entity_keys=KEYS,
        timestamp_col=TS,
        window_size=window,
        aggregations=aggs,
    )
    return deduplicate_keep_latest(windowed, KEYS, TS)


def _sort(df: pd.DataFrame) -> pd.DataFrame:
    return df.sort_values(KEYS).reset_index(drop=True)


def test_matches_manual_pipeline() -> None:
    df = _events()
    aggs = [Aggregation(column="amount", function="sum", time_window=WINDOW)]
    hop_range = compute_hop_range(df[TS], HOP)

    result = tile_and_window(
        df.copy(),
        aggregations=aggs,
        group_by_keys=KEYS,
        timestamp_col=TS,
        hop_size=HOP,
        hop_range=hop_range,
    )
    expected = _manual_single_window(df, aggs, WINDOW)

    feature = aggs[0].resolved_name(WINDOW)
    assert set(result.columns) == set(expected.columns)
    pd.testing.assert_frame_equal(
        _sort(result)[[*KEYS, TS, feature]],
        _sort(expected)[[*KEYS, TS, feature]],
        check_dtype=False,
    )


def test_joins_multiple_windows_into_one_row_per_entity() -> None:
    df = _events()
    aggs = [
        Aggregation(column="amount", function="sum", time_window=WINDOW),
        Aggregation(column="amount", function="sum", time_window=WINDOW_2H),
    ]
    hop_range = compute_hop_range(df[TS], HOP)

    result = tile_and_window(
        df.copy(),
        aggregations=aggs,
        group_by_keys=KEYS,
        timestamp_col=TS,
        hop_size=HOP,
        hop_range=hop_range,
    )

    f1 = aggs[0].resolved_name(WINDOW)
    f2 = aggs[1].resolved_name(WINDOW_2H)
    # One row per entity, carrying both windows' feature columns.
    assert result.groupby(KEYS).size().eq(1).all()
    assert f1 in result.columns and f2 in result.columns

    # Each window column matches that window computed on its own.
    for window, feature in ((WINDOW, f1), (WINDOW_2H, f2)):
        one = _manual_single_window(
            df,
            [Aggregation(column="amount", function="sum", time_window=window)],
            window,
        )
        merged = _sort(result).merge(
            _sort(one)[[*KEYS, feature]], on=KEYS, suffixes=("", "_exp")
        )
        pd.testing.assert_series_equal(
            merged[feature].reset_index(drop=True),
            merged[f"{feature}_exp"].reset_index(drop=True),
            check_names=False,
            check_dtype=False,
        )


def test_reattaches_latest_created_timestamp() -> None:
    df = _events()
    df["created"] = df[TS] + timedelta(seconds=1)
    aggs = [Aggregation(column="amount", function="sum", time_window=WINDOW)]
    hop_range = compute_hop_range(df[TS], HOP)

    result = tile_and_window(
        df.copy(),
        aggregations=aggs,
        group_by_keys=KEYS,
        timestamp_col=TS,
        hop_size=HOP,
        hop_range=hop_range,
        created_timestamp_col="created",
    )

    assert "created" in result.columns
    expected_created = df.groupby(KEYS)["created"].max().to_dict()
    for _, row in result.iterrows():
        assert row["created"] == expected_created[row["driver_id"]]


def test_empty_input_returns_expected_schema() -> None:
    aggs = [Aggregation(column="amount", function="sum", time_window=WINDOW)]
    result = tile_and_window(
        pd.DataFrame(columns=[*KEYS, TS, "amount", "created"]),
        aggregations=aggs,
        group_by_keys=KEYS,
        timestamp_col=TS,
        hop_size=HOP,
        created_timestamp_col="created",
    )
    assert result.empty
    assert list(result.columns) == [
        *KEYS,
        TS,
        aggs[0].resolved_name(WINDOW),
        "created",
    ]


def test_hop_range_decays_inactive_entity() -> None:
    """With the global hop range, an entity idle longer than the window decays to 0.

    Entity 2's last event is well before entity 1's, and older than the window at
    the global cutoff. Passing the whole-frame ``hop_range`` makes entity 2's grid
    run to the same final hop, so its sum decays to 0 rather than keeping a stale
    in-window value from its own last event.
    """
    rows = [
        {"driver_id": 1, "amount": 5.0, TS: BASE + timedelta(minutes=m)}
        for m in (0, 30, 300)  # active late (t=300min)
    ]
    rows += [
        {"driver_id": 2, "amount": 7.0, TS: BASE + timedelta(minutes=m)}
        for m in (0, 10)  # idle since t=10min
    ]
    df = pd.DataFrame(rows)
    aggs = [Aggregation(column="amount", function="sum", time_window=WINDOW)]
    hop_range = compute_hop_range(df[TS], HOP)

    result = tile_and_window(
        df,
        aggregations=aggs,
        group_by_keys=KEYS,
        timestamp_col=TS,
        hop_size=HOP,
        hop_range=hop_range,
    )

    feature = aggs[0].resolved_name(WINDOW)
    by_entity = _sort(result).set_index("driver_id")[feature].to_dict()
    # Every entity reports at the one global cutoff.
    assert result[TS].nunique() == 1
    # Entity 2 has decayed out of its window -> 0; entity 1 keeps its live value.
    assert by_entity[2] == 0.0
    assert by_entity[1] == 5.0


@pytest.mark.parametrize(
    "dtype, values, std, var",
    [
        ("int32", [100000, 110000, 120000], 10000.0, 1e8),
        ("Int32", [100000, None, 120000], 14142.1356, 2e8),
        ("int8", [100, 110, 120], 10.0, 100.0),
        ("int64", [3_100_000_000, 4_100_000_000, 5_100_000_000], 1e9, 1e18),
        # Casting only the squares of float32 values would make this non-zero.
        ("float32", [1234.56] * 500, 0.0, 0.0),
    ],
)
def test_std_and_var_do_not_overflow(dtype, values, std, var) -> None:
    df = pd.DataFrame(
        {"driver_id": 1, "amount": pd.Series(values, dtype=dtype), TS: BASE}
    )
    aggs = [
        Aggregation(column="amount", function="std", time_window=WINDOW),
        Aggregation(column="amount", function="var", time_window=WINDOW),
    ]

    result = tile_and_window(
        df,
        aggregations=aggs,
        group_by_keys=KEYS,
        timestamp_col=TS,
        hop_size=HOP,
    )

    assert len(result) == 1
    assert result[aggs[0].resolved_name(WINDOW)].iloc[0] == pytest.approx(std)
    assert result[aggs[1].resolved_name(WINDOW)].iloc[0] == pytest.approx(var)


def test_nullable_int64_std_and_var_across_hops() -> None:
    # Each hop's sum of squares fits in int64, but their total does not.
    df = pd.DataFrame(
        {
            "driver_id": 1,
            "amount": pd.Series(
                [2_000_000_000, 2_100_000_000, 1_900_000_000, 2_000_000_000],
                dtype="Int64",
            ),
            TS: [BASE, BASE, BASE + HOP, BASE + HOP],
        }
    )
    aggs = [
        Aggregation(column="amount", function="std", time_window=WINDOW),
        Aggregation(column="amount", function="var", time_window=WINDOW),
    ]

    result = tile_and_window(
        df,
        aggregations=aggs,
        group_by_keys=KEYS,
        timestamp_col=TS,
        hop_size=HOP,
    )

    assert len(result) == 1
    std = result[aggs[0].resolved_name(WINDOW)].iloc[0]
    var = result[aggs[1].resolved_name(WINDOW)].iloc[0]
    assert (std, var) == pytest.approx((81649658.0928, 20000000000000000 / 3))
