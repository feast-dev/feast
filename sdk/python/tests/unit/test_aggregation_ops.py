from datetime import timedelta

import pandas as pd
import pytest

from feast.aggregation import Aggregation, aggregation_specs_to_agg_ops
from feast.aggregation.tiling.base import get_ir_metadata_for_aggregation


class DummyAggregation:
    def __init__(self, *, function: str, column: str, time_window=None, name: str = ""):
        self.function = function
        self.column = column
        self.time_window = time_window
        self.name = name


def test_aggregation_specs_to_agg_ops_success():
    agg_specs = [
        DummyAggregation(function="sum", column="trips"),
        DummyAggregation(function="mean", column="fare"),
    ]

    agg_ops = aggregation_specs_to_agg_ops(
        agg_specs,
        time_window_unsupported_error_message="Time window aggregation is not supported.",
    )

    assert agg_ops == {
        "sum_trips": ("sum", "trips"),
        "mean_fare": ("mean", "fare"),
    }


@pytest.mark.parametrize(
    "error_message",
    [
        "Time window aggregation is not supported in online serving.",
        "Time window aggregation is not supported in the local compute engine.",
    ],
)
def test_aggregation_specs_to_agg_ops_time_window_unsupported(error_message: str):
    agg_specs = [DummyAggregation(function="sum", column="trips", time_window=1)]

    with pytest.raises(ValueError, match=error_message):
        aggregation_specs_to_agg_ops(
            agg_specs,
            time_window_unsupported_error_message=error_message,
        )


def test_aggregation_specs_to_agg_ops_custom_name():
    agg_specs = [
        DummyAggregation(
            function="sum",
            column="seconds_watched",
            name="sum_seconds_watched_per_ad_1d",
        ),
    ]

    agg_ops = aggregation_specs_to_agg_ops(
        agg_specs,
        time_window_unsupported_error_message="Time window aggregation is not supported.",
    )

    assert agg_ops == {
        "sum_seconds_watched_per_ad_1d": ("sum", "seconds_watched"),
    }


def test_aggregation_specs_to_agg_ops_mixed_names():
    agg_specs = [
        DummyAggregation(function="sum", column="trips", name="total_trips"),
        DummyAggregation(function="mean", column="fare"),
    ]

    agg_ops = aggregation_specs_to_agg_ops(
        agg_specs,
        time_window_unsupported_error_message="Time window aggregation is not supported.",
    )

    assert agg_ops == {
        "total_trips": ("sum", "trips"),
        "mean_fare": ("mean", "fare"),
    }


def test_aggregation_round_trip_with_name():
    agg = Aggregation(
        column="seconds_watched",
        function="sum",
        time_window=timedelta(days=1),
        name="sum_seconds_watched_per_ad_1d",
    )
    proto = agg.to_proto()
    assert proto.name == "sum_seconds_watched_per_ad_1d"

    restored = Aggregation.from_proto(proto)
    assert restored.name == "sum_seconds_watched_per_ad_1d"
    assert restored == agg


def test_count_distinct_agg_ops():
    """aggregation_specs_to_agg_ops maps count_distinct to the nunique pandas function."""
    agg_specs = [DummyAggregation(function="count_distinct", column="item_id")]

    agg_ops = aggregation_specs_to_agg_ops(
        agg_specs,
        time_window_unsupported_error_message="no windows",
    )

    assert agg_ops == {"count_distinct_item_id": ("nunique", "item_id")}


def test_count_distinct_result():
    """count_distinct via nunique returns the number of unique values per group."""
    from feast.infra.compute_engines.backends.pandas_backend import PandasBackend

    agg_specs = [DummyAggregation(function="count_distinct", column="item_id")]
    agg_ops = aggregation_specs_to_agg_ops(
        agg_specs,
        time_window_unsupported_error_message="no windows",
    )

    df = pd.DataFrame({"user": ["A", "A", "B"], "item_id": [1, 2, 1]})
    result = PandasBackend().groupby_agg(df, ["user"], agg_ops)
    result = result.set_index("user")

    assert result.loc["A", "count_distinct_item_id"] == 2
    assert result.loc["B", "count_distinct_item_id"] == 1


def test_count_distinct_tiling_raises():
    """get_ir_metadata_for_aggregation raises ValueError for count_distinct."""
    agg = Aggregation(column="item_id", function="count_distinct")
    with pytest.raises(ValueError, match="count_distinct does not support tiling"):
        get_ir_metadata_for_aggregation(agg, "count_distinct_item_id")


@pytest.mark.parametrize(
    "function, expected_fn",
    [
        ("avg", lambda s: s.mean()),
        ("std", lambda s: s.std()),
        ("var", lambda s: s.var()),
    ],
)
def test_tiled_holistic_aggregation_matches_pandas(function, expected_fn):
    """Tiled avg/std/var over a sliding window match the pandas result."""
    from feast.aggregation.tiling.orchestrator import apply_sawtooth_window_tiling
    from feast.aggregation.tiling.tile_subtraction import (
        convert_cumulative_to_windowed,
    )

    start = pd.Timestamp("2024-01-01")
    values = [1.0, 2.0, 3.0, 10.0, 4.0, 7.0, 5.0, 8.0]
    df = pd.DataFrame(
        {
            "driver_id": [1] * len(values),
            "event_timestamp": [
                start + timedelta(minutes=5 * i) for i in range(len(values))
            ],
            "trips": values,
        }
    )
    window = timedelta(minutes=20)
    agg = Aggregation(column="trips", function=function, time_window=window)

    tiles = apply_sawtooth_window_tiling(
        df=df.copy(),
        aggregations=[agg],
        group_by_keys=["driver_id"],
        timestamp_col="event_timestamp",
        window_size=window,
        hop_size=timedelta(minutes=5),
    )
    result = convert_cumulative_to_windowed(
        tiles_df=tiles,
        entity_keys=["driver_id"],
        timestamp_col="event_timestamp",
        window_size=window,
        aggregations=[agg],
    )

    feature_name = agg.resolved_name(window)
    for _, row in result.iterrows():
        tile_end = row["event_timestamp"]
        in_window = df[
            (df["event_timestamp"] >= tile_end - window)
            & (df["event_timestamp"] < tile_end)
        ]["trips"]
        assert row[feature_name] == pytest.approx(expected_fn(in_window), nan_ok=True)


@pytest.mark.parametrize("function", ["max", "min"])
def test_tiled_max_min_aggregation_matches_pandas(function):
    """Tiled max/min only consider the hops inside the sliding window."""
    from feast.aggregation.tiling.orchestrator import apply_sawtooth_window_tiling
    from feast.aggregation.tiling.tile_subtraction import (
        convert_cumulative_to_windowed,
    )

    start = pd.Timestamp("2024-01-01")
    # No events between minutes 20 and 35, so two hops are empty.
    minutes = [0, 5, 10, 15, 20, 35, 40, 45]
    values = [-1.0, -2.0, 30.0, -10.0, 4.0, -7.0, 5.0, -8.0]
    df = pd.DataFrame(
        {
            "driver_id": [1] * len(values),
            "event_timestamp": [start + timedelta(minutes=m) for m in minutes],
            "trips": values,
        }
    )
    window = timedelta(minutes=20)
    agg = Aggregation(column="trips", function=function, time_window=window)

    tiles = apply_sawtooth_window_tiling(
        df=df.copy(),
        aggregations=[agg],
        group_by_keys=["driver_id"],
        timestamp_col="event_timestamp",
        window_size=window,
        hop_size=timedelta(minutes=5),
    )
    result = convert_cumulative_to_windowed(
        tiles_df=tiles,
        entity_keys=["driver_id"],
        timestamp_col="event_timestamp",
        window_size=window,
        aggregations=[agg],
    )

    feature_name = agg.resolved_name(window)
    assert len(result) == 10
    for _, row in result.iterrows():
        tile_end = row["event_timestamp"]
        in_window = df[
            (df["event_timestamp"] >= tile_end - window)
            & (df["event_timestamp"] < tile_end)
        ]["trips"]
        assert row[feature_name] == getattr(in_window, function)()


@pytest.mark.parametrize("function", ["sum", "count", "avg", "std", "var", "max"])
def test_tiled_aggregation_with_window_not_a_multiple_of_hop(function):
    """A window that is not a multiple of the hop size still drops older hops."""
    from feast.aggregation.tiling.orchestrator import apply_sawtooth_window_tiling
    from feast.aggregation.tiling.tile_subtraction import (
        convert_cumulative_to_windowed,
    )

    start = pd.Timestamp("2024-01-01")
    values = [1.0, 2.0, 3.0, 10.0, 4.0, 7.0, 5.0, 8.0]
    df = pd.DataFrame(
        {
            "driver_id": [1] * len(values) + [2] * len(values),
            "event_timestamp": [
                start + timedelta(minutes=10 * i) for i in range(len(values))
            ]
            * 2,
            "trips": values + [v * 3 for v in reversed(values)],
        }
    )
    window = timedelta(minutes=25)
    hop = timedelta(minutes=10)
    agg = Aggregation(column="trips", function=function, time_window=window)

    tiles = apply_sawtooth_window_tiling(
        df=df.copy(),
        aggregations=[agg],
        group_by_keys=["driver_id"],
        timestamp_col="event_timestamp",
        window_size=window,
        hop_size=hop,
    )
    result = convert_cumulative_to_windowed(
        tiles_df=tiles,
        entity_keys=["driver_id"],
        timestamp_col="event_timestamp",
        window_size=window,
        aggregations=[agg],
    )

    feature_name = agg.resolved_name(window)
    pandas_function = "mean" if function == "avg" else function
    for _, row in result.iterrows():
        tile_end = row["event_timestamp"]
        # The driver's events in the hops whose end is in (tile_end - window, tile_end].
        events = df[df["driver_id"] == row["driver_id"]]
        hop_end = events["event_timestamp"] + hop
        in_window = events[(hop_end > tile_end - window) & (hop_end <= tile_end)]
        expected = getattr(in_window["trips"], pandas_function)()
        assert row[feature_name] == pytest.approx(expected, nan_ok=True), (
            row["driver_id"],
            tile_end,
        )


@pytest.mark.parametrize("dtype", ["datetime64[us]", "datetime64[ms, UTC]"])
def test_tiled_aggregation_does_not_depend_on_timestamp_resolution(dtype):
    """Timestamps stored in a non-nanosecond unit give the same tiles."""
    from feast.aggregation.tiling.orchestrator import apply_sawtooth_window_tiling
    from feast.aggregation.tiling.tile_subtraction import (
        convert_cumulative_to_windowed,
    )

    start = pd.Timestamp("2024-01-01")
    minutes = [0, 5, 10, 30, 35]
    df = pd.DataFrame(
        {
            "driver_id": [1] * len(minutes),
            "event_timestamp": [start + timedelta(minutes=m) for m in minutes],
            "trips": [1.0, 2.0, 3.0, 4.0, 5.0],
        }
    )
    window = timedelta(minutes=20)
    agg = Aggregation(column="trips", function="sum", time_window=window)

    def windowed(frame):
        tiles = apply_sawtooth_window_tiling(
            df=frame,
            aggregations=[agg],
            group_by_keys=["driver_id"],
            timestamp_col="event_timestamp",
            window_size=window,
            hop_size=timedelta(minutes=5),
        )
        return convert_cumulative_to_windowed(
            tiles_df=tiles,
            entity_keys=["driver_id"],
            timestamp_col="event_timestamp",
            window_size=window,
            aggregations=[agg],
        )

    expected = windowed(df.copy())
    ts = df["event_timestamp"]
    if "UTC" in dtype:
        ts = ts.dt.tz_localize("UTC")
    result = windowed(df.assign(event_timestamp=ts.astype(dtype)))

    feature_name = agg.resolved_name(window)
    assert len(expected) == 8
    assert result["event_timestamp"].tolist() == expected["event_timestamp"].tolist()
    assert result[feature_name].tolist() == expected[feature_name].tolist()


def test_tiled_aggregation_keeps_the_latest_tile_of_each_entity():
    """A null in the latest tile is not replaced by the value of an older tile."""
    from feast.aggregation.tiling.orchestrator import apply_sawtooth_window_tiling
    from feast.aggregation.tiling.tile_subtraction import (
        convert_cumulative_to_windowed,
        deduplicate_keep_latest,
    )

    start = pd.Timestamp("2024-01-01")
    # Driver 1 has no events in the window that ends with the latest tile.
    df = pd.DataFrame(
        {
            "driver_id": [1, 1, 2, 2],
            "event_timestamp": [start + timedelta(minutes=m) for m in [1, 2, 61, 62]],
            "trips": [100.0, 50.0, 7.0, 9.0],
        }
    )
    window = timedelta(minutes=10)
    aggregations = [
        Aggregation(
            column="trips", function=function, time_window=window, name=function
        )
        for function in ["count", "max", "min", "std"]
    ]

    tiles = apply_sawtooth_window_tiling(
        df=df,
        aggregations=aggregations,
        group_by_keys=["driver_id"],
        timestamp_col="event_timestamp",
        window_size=window,
        hop_size=timedelta(minutes=5),
    )
    windowed = convert_cumulative_to_windowed(
        tiles_df=tiles,
        entity_keys=["driver_id"],
        timestamp_col="event_timestamp",
        window_size=window,
        aggregations=aggregations,
    )
    result = deduplicate_keep_latest(windowed, ["driver_id"], "event_timestamp")

    assert result["driver_id"].tolist() == [1, 2]
    assert (result["event_timestamp"] == start + timedelta(minutes=65)).all()
    assert result["count"].tolist() == [0, 2]
    nan = float("nan")
    assert result["max"].tolist() == pytest.approx([nan, 9.0], nan_ok=True)
    assert result["min"].tolist() == pytest.approx([nan, 7.0], nan_ok=True)
    assert result["std"].tolist() == pytest.approx([nan, 2**0.5], nan_ok=True)


def test_compute_hop_range():
    from feast.aggregation.tiling.orchestrator import compute_hop_range

    start = pd.Timestamp("2024-01-01")
    start_ms = int(start.value // 1_000_000)
    timestamps = pd.Series(
        [start + timedelta(minutes=27), start + timedelta(minutes=3)]
    )

    assert compute_hop_range(timestamps, timedelta(minutes=10)) == (
        start_ms,
        start_ms + 20 * 60 * 1000,
    )
    assert compute_hop_range(pd.Series([pd.NaT]), timedelta(minutes=10)) is None


def test_hop_range_tiles_entities_separately_like_one_pass():
    """With the shared hop range, tiling each entity alone gives the tiles of one pass."""
    from feast.aggregation.tiling.orchestrator import (
        apply_sawtooth_window_tiling,
        compute_hop_range,
    )

    start = pd.Timestamp("2024-01-01")
    df = pd.DataFrame(
        {
            # driver 2 stops early, so a grid of its own would end sooner
            "driver_id": [1, 1, 1, 2, 2],
            "event_timestamp": [
                start + timedelta(minutes=m) for m in (0, 25, 55, 5, 10)
            ],
            "trips": [1.0, 2.0, 3.0, 4.0, 5.0],
        }
    )
    aggs = [
        Aggregation(column="trips", function=f, time_window=timedelta(minutes=20))
        for f in ("sum", "avg", "max")
    ]
    hop_size = timedelta(minutes=5)

    def tiles(frame, hop_range=None):
        return apply_sawtooth_window_tiling(
            df=frame.copy(),
            aggregations=aggs,
            group_by_keys=["driver_id"],
            timestamp_col="event_timestamp",
            window_size=timedelta(minutes=20),
            hop_size=hop_size,
            hop_range=hop_range,
        )

    one_pass = tiles(df)
    hop_range = compute_hop_range(df["event_timestamp"], hop_size)
    for driver_id, entity_df in df.groupby("driver_id"):
        expected = one_pass[one_pass["driver_id"] == driver_id].reset_index(drop=True)
        pd.testing.assert_frame_equal(tiles(entity_df, hop_range), expected)

    # Without the shared range, driver 2's tiles end at its own last hop.
    assert tiles(df[df["driver_id"] == 2])["_hop_interval"].max() < (
        one_pass["_hop_interval"].max()
    )


def test_hop_range_is_aligned_and_widened_to_cover_the_input():
    from feast.aggregation.tiling.orchestrator import apply_sawtooth_window_tiling

    start = pd.Timestamp("2024-01-01")
    start_ms = int(start.value // 1_000_000)
    df = pd.DataFrame(
        {
            "driver_id": [1, 1],
            "event_timestamp": [start, start + timedelta(minutes=30)],
            "trips": [1.0, 2.0],
        }
    )
    agg = Aggregation(column="trips", function="sum", time_window=timedelta(hours=1))

    def tiles(hop_range):
        return apply_sawtooth_window_tiling(
            df=df.copy(),
            aggregations=[agg],
            group_by_keys=["driver_id"],
            timestamp_col="event_timestamp",
            window_size=timedelta(hours=1),
            hop_size=timedelta(minutes=5),
            hop_range=hop_range,
        )

    with pytest.raises(ValueError, match="not aligned"):
        tiles((start_ms + 1, start_ms + 30 * 60 * 1000))
    # A range narrower than the input still gives a grid that covers it.
    hops = tiles((start_ms, start_ms + 10 * 60 * 1000))["_hop_interval"]
    assert (hops.min(), hops.max()) == (start_ms, start_ms + 30 * 60 * 1000)
