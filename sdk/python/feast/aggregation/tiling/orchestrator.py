"""
Tiling orchestrator.

This module provides the core tiling logic using pure pandas operations.
Engines (Spark, Ray, etc.) just need to convert to/from pandas.
"""

from datetime import timedelta
from typing import Any, Callable, Dict, List, Optional, Set, Tuple, Union

import pandas as pd

from feast.aggregation import Aggregation
from feast.aggregation.tiling.base import (
    compute_holistic_value_from_irs,
    float64_input_column,
    get_ir_metadata_for_aggregation,
)
from feast.aggregation.tiling.tile_subtraction import (
    convert_cumulative_to_windowed,
    deduplicate_keep_latest,
)


def _hop_intervals_ms(timestamps: pd.Series, hop_size_ms: int) -> pd.Series:
    """Start of the hop each timestamp falls in, in milliseconds since the epoch."""
    # Measure from the epoch instead of reading the raw integers, which are only
    # nanoseconds for datetime64[ns] (Arrow-backed frames are often datetime64[us]).
    timestamps = pd.to_datetime(timestamps)
    epoch = pd.Timestamp(0, tz=timestamps.dt.tz)
    timestamp_ms = (timestamps - epoch) // pd.Timedelta(milliseconds=1)
    return (timestamp_ms // hop_size_ms) * hop_size_ms


def compute_hop_range(
    timestamps: pd.Series, hop_size: timedelta
) -> Optional[Tuple[int, int]]:
    """
    First and last hop covered by ``timestamps``, for ``apply_sawtooth_window_tiling``.

    Engines that tile partitions of the data separately pass the range of the
    whole input as ``hop_range``, so every partition uses the same hop grid.

    Returns:
        ``(first_hop_ms, last_hop_ms)``, or None if there are no timestamps.
    """
    hops = _hop_intervals_ms(timestamps, int(hop_size.total_seconds() * 1000))
    hops = hops.dropna()
    if hops.empty:
        return None
    return int(hops.min()), int(hops.max())


def apply_sawtooth_window_tiling(
    df: pd.DataFrame,
    aggregations: List[Aggregation],
    group_by_keys: List[str],
    timestamp_col: str,
    window_size: timedelta,
    hop_size: timedelta,
    hop_range: Optional[Tuple[int, int]] = None,
) -> pd.DataFrame:
    """
    Generate cumulative tiles.

    This function creates cumulative "tail" aggregations that can be efficiently
    merged to compute sliding window aggregations. For sawtooth windows, tiles
    at time T contain the aggregation from the start of the window to T.

    Args:
        df: Pandas DataFrame with input data
        aggregations: List of aggregation specifications
        group_by_keys: Entity column names for grouping
        timestamp_col: Timestamp column name
        window_size: Size of the time window
        hop_size: Size of hop intervals for tiling
        hop_range: ``(first_hop_ms, last_hop_ms)`` to build the hop grid over,
            from ``compute_hop_range``. The grid always covers ``df`` as well.
            Pass the range of the whole input when tiling it in parts, so that
            each entity's tiles run to the same last hop as in one pass.

    Returns:
        Pandas DataFrame with cumulative tiles
    """
    if df.empty:
        return df

    # Step 1: Add hop interval column (inclusive lower boundaries, in ms)
    hop_size_ms = int(hop_size.total_seconds() * 1000)
    df["_hop_interval"] = _hop_intervals_ms(df[timestamp_col], hop_size_ms)

    # Step 2: Group by entity keys + hop interval and aggregate
    agg_dict: Dict[str, Tuple[str, Union[str, Callable[[Any], Any]]]] = {}
    ir_metadata_dict = {}
    # max/min cannot be undone by subtraction, so these columns keep per-hop
    # values instead of cumulative ones (reduced over the window later).
    per_hop_columns: Set[str] = set()

    for agg in aggregations:
        feature_name = agg.resolved_name(window_size)
        _, metadata = get_ir_metadata_for_aggregation(agg, feature_name)
        ir_metadata_dict[feature_name] = metadata

        # Build pandas aggregation dict based on IR metadata
        if metadata.type == "algebraic":
            # Algebraic aggregations: just aggregate directly
            if agg.function == "sum":
                agg_dict[f"_tail_{feature_name}"] = (agg.column, "sum")
            elif agg.function == "count":
                agg_dict[f"_tail_{feature_name}"] = (agg.column, "count")
            elif agg.function == "max":
                agg_dict[f"_tail_{feature_name}"] = (agg.column, "max")
                per_hop_columns.add(f"_tail_{feature_name}")
            elif agg.function == "min":
                agg_dict[f"_tail_{feature_name}"] = (agg.column, "min")
                per_hop_columns.add(f"_tail_{feature_name}")

        elif metadata.type in ("holistic", "avg", "std", "var"):
            # Holistic aggregations: compute IRs
            if metadata.ir_columns:
                ir_column_names = metadata.ir_columns

                # For avg: compute sum and count
                if len(ir_column_names) >= 2:
                    agg_dict[ir_column_names[0]] = (agg.column, "sum")  # sum
                    agg_dict[ir_column_names[1]] = (agg.column, "count")  # count

                    # For std/var: also compute sum of squares
                    if len(ir_column_names) >= 3:
                        agg_dict[ir_column_names[2]] = (
                            float64_input_column(df, agg.column),
                            lambda x: (x**2).sum(),
                        )  # sum_sq

    # Perform aggregation within each hop
    grouped = df.groupby(group_by_keys + ["_hop_interval"], as_index=False)
    hop_aggregated = grouped.agg(**agg_dict) if agg_dict else grouped.first()

    # Step 3: Compute cumulative sums (convert hop aggregations to cumulative tiles)
    result = hop_aggregated.copy()

    # Sort by entity keys and hop interval
    result = result.sort_values(by=group_by_keys + ["_hop_interval"]).reset_index(
        drop=True
    )

    # For each IR column, compute cumulative sum within each entity group
    ir_columns = [
        col for col in result.columns if col not in group_by_keys + ["_hop_interval"]
    ]

    if ir_columns and not result.empty:
        # Generate a complete grid of hop intervals for forward-filling
        # This ensures we have tiles even where no data exists
        min_hop = result["_hop_interval"].min()
        max_hop = result["_hop_interval"].max()
        if hop_range is not None:
            if hop_range[0] % hop_size_ms or hop_range[1] % hop_size_ms:
                raise ValueError(
                    f"hop_range {hop_range} is not aligned to the hop size of "
                    f"{hop_size_ms} ms; compute it with compute_hop_range."
                )
            min_hop = min(min_hop, hop_range[0])
            max_hop = max(max_hop, hop_range[1])
        all_hops = range(int(min_hop), int(max_hop) + hop_size_ms, hop_size_ms)

        # Create cumulative tiles for each entity
        cumulative_results = []
        for entity_values, group_df in result.groupby(group_by_keys):
            # Create complete hop grid for this entity
            entity_dict = dict(
                zip(
                    group_by_keys,
                    entity_values
                    if isinstance(entity_values, tuple)
                    else (entity_values,),
                )
            )
            complete_grid = pd.DataFrame(
                {**entity_dict, "_hop_interval": list(all_hops)}
            )

            # Left join actual data
            merged = complete_grid.merge(
                group_df, on=group_by_keys + ["_hop_interval"], how="left"
            )

            # Fill NaN with 0 and compute cumulative sum for IR columns
            # (empty hops stay NaN for per-hop max/min columns)
            for col in ir_columns:
                if col in merged.columns and col not in per_hop_columns:
                    merged[col] = merged[col].fillna(0).cumsum()

            cumulative_results.append(merged)

        result = pd.concat(cumulative_results, ignore_index=True)

    # Step 4: Add tile metadata
    result["_tile_start"] = result["_hop_interval"]
    result["_tile_end"] = result["_hop_interval"] + hop_size_ms

    # Step 5: Compute final feature values from IRs (for algebraic aggs, just rename)
    for agg in aggregations:
        feature_name = agg.resolved_name(window_size)
        metadata = ir_metadata_dict[feature_name]

        if metadata.type == "algebraic":
            # For algebraic, final value = IR value
            ir_col = f"_tail_{feature_name}"
            if ir_col in result.columns:
                result[feature_name] = result[ir_col]

        elif metadata.type in ("holistic", "avg", "std", "var"):
            # For holistic, compute final value from IRs
            if metadata.ir_columns:
                # Use IR column names directly (they have _tail_ prefix)
                ir_column_names = metadata.ir_columns

                if len(ir_column_names) >= 2:
                    sum_col = ir_column_names[0]
                    count_col = ir_column_names[1]

                    sum_sq_col = (
                        ir_column_names[2] if len(ir_column_names) >= 3 else None
                    )

                    if sum_col in result.columns and count_col in result.columns:
                        result[feature_name] = compute_holistic_value_from_irs(
                            agg,
                            result[sum_col],
                            result[count_col],
                            result[sum_sq_col] if sum_sq_col else None,
                        )

    return result


def tile_and_window(
    df: pd.DataFrame,
    *,
    aggregations: List[Aggregation],
    group_by_keys: List[str],
    timestamp_col: str,
    hop_size: Optional[timedelta] = None,
    hop_range: Optional[Tuple[int, int]] = None,
    created_timestamp_col: Optional[str] = None,
) -> pd.DataFrame:
    """Run the shared cumulative-tile -> windowed -> dedup pipeline on a pandas frame.

    This is the single pandas implementation of windowed tiled aggregation shared
    by the Spark, Ray and Flink compute engines, so all three stay consistent
    with each other and with online serving by construction. For every distinct
    ``time_window`` it generates cumulative tiles
    (``apply_sawtooth_window_tiling``), subtracts them into windowed values
    (``convert_cumulative_to_windowed``), outer-joins the windows on entity keys
    plus the tile-end timestamp, and keeps each entity's latest row
    (``deduplicate_keep_latest``).

    ``df`` may hold a single entity group (Spark ``applyInPandas`` / Ray
    ``map_groups``) or the whole input (Flink); tiling is per-entity independent,
    so both are correct. ``hop_range`` is the ``(first_hop_ms, last_hop_ms)`` of
    the whole input: pass it when ``df`` is one partition of many, so every
    entity's hop grid runs to the same final hop as a single whole-frame pass
    would; omit it (None) for a whole-frame call, which derives its own range.
    Without it an entity inactive longer than the window would stop tiling at its
    own last event and dedup would keep that stale window instead of the current
    (decayed) value.

    Aggregations whose ``time_window`` is None are ignored; callers that require a
    window on every aggregation validate that before calling. When no window
    produces rows, an empty frame with the expected columns is returned so the
    output schema stays stable across groups.
    """
    effective_hop = hop_size or timedelta(minutes=5)

    window_to_aggs: Dict[timedelta, List[Aggregation]] = {}
    for agg in aggregations:
        if agg.time_window is not None:
            window_to_aggs.setdefault(agg.time_window, []).append(agg)

    feature_columns = [
        agg.resolved_name(window_size)
        for window_size, window_aggs in window_to_aggs.items()
        for agg in window_aggs
    ]
    output_columns = [*group_by_keys, timestamp_col, *feature_columns]
    if created_timestamp_col:
        output_columns.append(created_timestamp_col)

    def _empty() -> pd.DataFrame:
        return pd.DataFrame(columns=output_columns)

    if df.empty:
        return _empty()

    windowed_pdfs: List[pd.DataFrame] = []
    for window_size, window_aggs in window_to_aggs.items():
        tiles_pdf = apply_sawtooth_window_tiling(
            df=df,
            aggregations=window_aggs,
            group_by_keys=group_by_keys,
            timestamp_col=timestamp_col,
            window_size=window_size,
            hop_size=effective_hop,
            hop_range=hop_range,
        )
        if tiles_pdf.empty:
            continue

        windowed_pdf = convert_cumulative_to_windowed(
            tiles_df=tiles_pdf,
            entity_keys=group_by_keys,
            timestamp_col=timestamp_col,
            window_size=window_size,
            aggregations=window_aggs,
        )
        if not windowed_pdf.empty:
            windowed_pdfs.append(windowed_pdf)

    if not windowed_pdfs:
        return _empty()

    # Different windows share the hop grid; outer-merge on entity keys + timestamp.
    final_pdf = windowed_pdfs[0]
    join_keys = [*group_by_keys, timestamp_col]
    for other_pdf in windowed_pdfs[1:]:
        final_pdf = pd.merge(
            final_pdf, other_pdf, on=join_keys, how="outer", suffixes=("", "_dup")
        )
        final_pdf = final_pdf.loc[:, ~final_pdf.columns.str.endswith("_dup")]

    if timestamp_col in final_pdf.columns and not final_pdf.empty:
        final_pdf = deduplicate_keep_latest(final_pdf, group_by_keys, timestamp_col)

    # Tiling drops the created timestamp; add back the latest per group.
    if (
        created_timestamp_col
        and created_timestamp_col in df.columns
        and not final_pdf.empty
    ):
        latest_created = (
            df.groupby(group_by_keys)[created_timestamp_col].max().reset_index()
        )
        final_pdf = final_pdf.merge(latest_created, on=group_by_keys, how="left")

    return final_pdf
