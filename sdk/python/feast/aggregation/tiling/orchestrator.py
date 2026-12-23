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
    get_ir_metadata_for_aggregation,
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
                            agg.column,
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
