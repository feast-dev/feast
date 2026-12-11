"""
Online tile build and request-time merge for window-consistent aggregations.

The batch tiling path (:mod:`feast.aggregation.tiling.orchestrator` plus
:mod:`feast.aggregation.tiling.tile_subtraction`) computes windowed
aggregations offline by building *cumulative* hop tiles and subtracting the
tail that falls outside the window. This module is the **online** counterpart:

1. :func:`build_online_tiles` produces *per-hop* tiles -- one row per
   ``(entity, hop)`` holding that hop's intermediate representations (IRs).
   This is the unit a streaming writer would upsert to an online tile store.
2. :func:`merge_tiles_for_window` reads the tiles whose hop falls inside a
   window at request time and merges their IRs into the final windowed value.

A sawtooth windowed aggregation equals the sum of the per-hop IRs for the hops
inside the window, which is exactly ``cumulative(as_of) - cumulative(window
start)``. So the value produced here is identical, cell for cell, to the
offline cumulative-subtraction result for the same ``(entity, as_of)``. That
equality is the window-consistency property: the value served online from
merged tiles matches what the offline pipeline would recompute -- the same
skew the online/offline consistency check measures, removed by construction.

These are pure-pandas, engine- and store-agnostic primitives, mirroring the
rest of this package; wiring a streaming writer and an online tile store onto
them is left to the serving/compute layers.
"""

from datetime import timedelta
from typing import Any, Dict, List

import pandas as pd

from feast.aggregation import Aggregation
from feast.aggregation.tiling.base import (
    compute_holistic_value_from_irs,
    get_ir_metadata_for_aggregation,
)

#: Inclusive lower / exclusive upper hop boundaries, in epoch milliseconds.
TILE_START = "_tile_start"
TILE_END = "_tile_end"


def _hop_interval_ms(timestamps: pd.Series, hop_size_ms: int) -> pd.Series:
    """Floor each timestamp to its hop boundary, in epoch milliseconds.

    Measured from the epoch rather than from the raw integer view, which is
    nanoseconds only for ``datetime64[ns]`` (Arrow-backed frames are often
    ``datetime64[us]``) -- matching the batch orchestrator.
    """
    ts = pd.to_datetime(timestamps)
    epoch = pd.Timestamp(0, tz=ts.dt.tz)
    ms = (ts - epoch) // pd.Timedelta(milliseconds=1)
    return (ms // hop_size_ms) * hop_size_ms


def build_online_tiles(
    df: pd.DataFrame,
    aggregations: List[Aggregation],
    group_by_keys: List[str],
    timestamp_col: str,
    window_size: timedelta,
    hop_size: timedelta,
) -> pd.DataFrame:
    """Build per-``(entity, hop)`` IR tiles -- the unit a writer upserts online.

    Unlike the batch orchestrator these tiles are **not** cumulative: each row
    holds that hop's own IRs. Merging the hops inside a window (see
    :func:`merge_tiles_for_window`) reproduces the offline windowed value.

    Returns a frame with ``group_by_keys``, ``_tile_start``/``_tile_end`` (epoch
    ms) and one IR column per aggregation component (``_tail_<name>`` for
    algebraic aggregations; ``sum``/``count``/``sum_sq`` IR columns for holistic
    ones, named as :func:`get_ir_metadata_for_aggregation` dictates).
    """
    if df.empty:
        return df.copy()

    hop_size_ms = int(hop_size.total_seconds() * 1000)
    work = df.copy()
    work["_hop_interval"] = _hop_interval_ms(work[timestamp_col], hop_size_ms)

    agg_dict: Dict[str, Any] = {}
    for agg in aggregations:
        feature_name = agg.resolved_name(window_size)
        _, metadata = get_ir_metadata_for_aggregation(agg, feature_name)
        function = agg.function.lower()

        if metadata.type == "algebraic":
            tail = f"_tail_{feature_name}"
            if function == "sum":
                agg_dict[tail] = (agg.column, "sum")
            elif function == "count":
                agg_dict[tail] = (agg.column, "count")
            elif function == "max":
                agg_dict[tail] = (agg.column, "max")
            elif function == "min":
                agg_dict[tail] = (agg.column, "min")
        else:
            ir_columns = metadata.ir_columns or []
            if not ir_columns:
                continue
            agg_dict[ir_columns[0]] = (agg.column, "sum")
            agg_dict[ir_columns[1]] = (agg.column, "count")
            if len(ir_columns) >= 3:
                agg_dict[ir_columns[2]] = (agg.column, lambda x: (x**2).sum())

    grouped = work.groupby(group_by_keys + ["_hop_interval"], as_index=False)
    tiles = grouped.agg(**agg_dict) if agg_dict else grouped.first()

    tiles[TILE_START] = tiles["_hop_interval"]
    tiles[TILE_END] = tiles["_hop_interval"] + hop_size_ms
    return tiles.drop(columns=["_hop_interval"])


def merge_tiles_for_window(
    tiles: pd.DataFrame,
    aggregations: List[Aggregation],
    group_by_keys: List[str],
    timestamp_col: str,
    window_size: timedelta,
    as_of_ms: int,
) -> pd.DataFrame:
    """Merge the tiles inside ``(as_of - window, as_of]`` into windowed values.

    ``as_of_ms`` is the request time in epoch milliseconds. One row is returned
    per entity that has any tile at or before ``as_of`` (an entity that exists
    online); its feature values aggregate the hops whose ``_tile_end`` lies in
    ``(as_of - window_size, as_of]`` -- the same hop selection the offline
    cumulative subtraction resolves to, so the result matches the offline path.
    """
    if tiles.empty:
        return tiles.copy()

    window_size_ms = int(window_size.total_seconds() * 1000)
    window_start = as_of_ms - window_size_ms

    in_window = tiles[(tiles[TILE_END] > window_start) & (tiles[TILE_END] <= as_of_ms)]
    selected_by_entity = (
        {key: group for key, group in in_window.groupby(group_by_keys)}
        if not in_window.empty
        else {}
    )

    results: List[Dict[str, Any]] = []
    for entity_values, entity_tiles in tiles.groupby(group_by_keys):
        # Only serve entities that already have a tile at or before as_of.
        if not (entity_tiles[TILE_END] <= as_of_ms).any():
            continue

        window_tiles = selected_by_entity.get(entity_values)
        if window_tiles is None:
            window_tiles = tiles.iloc[0:0]
        has_rows = not window_tiles.empty

        row: Dict[str, Any] = {}
        key_values = (
            entity_values if isinstance(entity_values, tuple) else (entity_values,)
        )
        for key, value in zip(group_by_keys, key_values):
            row[key] = value

        for agg in aggregations:
            feature_name = agg.resolved_name(window_size)
            function = agg.function.lower()
            _, metadata = get_ir_metadata_for_aggregation(agg, feature_name)

            if metadata.type == "algebraic":
                tail = f"_tail_{feature_name}"
                if function in ("sum", "count"):
                    row[feature_name] = (
                        float(window_tiles[tail].sum()) if has_rows else 0.0
                    )
                elif function == "max":
                    row[feature_name] = (
                        float(window_tiles[tail].max()) if has_rows else float("nan")
                    )
                elif function == "min":
                    row[feature_name] = (
                        float(window_tiles[tail].min()) if has_rows else float("nan")
                    )
            else:
                ir_columns = metadata.ir_columns or []
                if not ir_columns:
                    continue
                merged_sum = (
                    float(window_tiles[ir_columns[0]].sum()) if has_rows else 0.0
                )
                merged_count = (
                    float(window_tiles[ir_columns[1]].sum()) if has_rows else 0.0
                )
                merged_sum_sq = None
                if len(ir_columns) >= 3:
                    merged_sum_sq = (
                        float(window_tiles[ir_columns[2]].sum()) if has_rows else 0.0
                    )
                row[feature_name] = float(
                    compute_holistic_value_from_irs(
                        agg, merged_sum, merged_count, merged_sum_sq
                    )
                )

        row[timestamp_col] = pd.to_datetime(as_of_ms, unit="ms")
        results.append(row)

    return pd.DataFrame(results)
