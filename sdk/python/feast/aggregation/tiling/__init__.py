"""
Tiling for efficient time-windowed aggregations.

This module provides tiling algorithms and interfaces
that can be implemented by any compute engine (Spark, Ray, etc.).

Architecture:
1. Engine nodes: Convert to pandas, either the whole input (e.g., Ray's
   dataset.to_pandas()) or one entity at a time on the workers (Spark's
   groupBy().applyInPandas(), with the input's compute_hop_range() passed as
   hop_range so every entity shares one hop grid)
2. orchestrator.py: Generate cumulative tiles
3. tile_subtraction.py: Convert cumulative tiles to windowed aggregations
4. Engine nodes: Convert back to engine format (e.g., from_pandas(), or the
   schema given to applyInPandas)
"""

from feast.aggregation.tiling.base import IRMetadata, get_ir_metadata_for_aggregation
from feast.aggregation.tiling.online import (
    build_online_tiles,
    combine_tiles,
    merge_tiles_for_window,
)
from feast.aggregation.tiling.orchestrator import (
    apply_sawtooth_window_tiling,
    compute_hop_range,
    tile_and_window,
)
from feast.aggregation.tiling.producer import produce_tiles_for_feature_view
from feast.aggregation.tiling.tile_store import (
    FeastOnlineTileStore,
    OnlineTileStore,
    read_online_window,
    read_online_window_async,
    write_online_tiles,
)
from feast.aggregation.tiling.tile_subtraction import (
    convert_cumulative_to_windowed,
    deduplicate_keep_latest,
)

__all__ = [
    "IRMetadata",
    "get_ir_metadata_for_aggregation",
    "apply_sawtooth_window_tiling",
    "compute_hop_range",
    "tile_and_window",
    "convert_cumulative_to_windowed",
    "deduplicate_keep_latest",
    "build_online_tiles",
    "combine_tiles",
    "merge_tiles_for_window",
    "OnlineTileStore",
    "FeastOnlineTileStore",
    "write_online_tiles",
    "read_online_window",
    "read_online_window_async",
    "produce_tiles_for_feature_view",
]
