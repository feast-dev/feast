import json
import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Set, Tuple, Union

import dill
import pandas as pd
import pyarrow as pa
import ray
from ray.data import Dataset

from feast import BatchFeatureView, FeatureView, StreamFeatureView
from feast.aggregation import Aggregation
from feast.data_source import DataSource
from feast.feature_view_utils import get_transformation_function, has_transformation
from feast.infra.common.serde import SerializedArtifacts
from feast.infra.compute_engines.dag.context import ExecutionContext
from feast.infra.compute_engines.dag.model import DAGFormat
from feast.infra.compute_engines.dag.node import DAGNode
from feast.infra.compute_engines.dag.value import DAGValue
from feast.infra.compute_engines.ray.config import RayComputeEngineConfig
from feast.infra.compute_engines.ray.utils import (
    _is_empty_batch,
    safe_batch_processor,
    write_to_online_store,
)
from feast.infra.compute_engines.utils import (
    ENTITY_TS_ALIAS,
    create_offline_store_retrieval_job,
)
from feast.infra.ray_initializer import get_ray_wrapper
from feast.infra.ray_shared_utils import (
    apply_field_mapping,
    broadcast_join,
    distributed_windowed_join,
)

logger = logging.getLogger(__name__)


class RayReadNode(DAGNode):
    """
    Ray node for reading data from offline stores.
    """

    def __init__(
        self,
        name: str,
        source: DataSource,
        column_info,
        config: RayComputeEngineConfig,
        start_time: Optional[datetime] = None,
        end_time: Optional[datetime] = None,
        allow_pull_latest: bool = True,
    ):
        super().__init__(name)
        self.source = source
        self.column_info = column_info
        self.config = config
        self.start_time = start_time
        self.end_time = end_time
        self.allow_pull_latest = allow_pull_latest

    def execute(self, context: ExecutionContext) -> DAGValue:
        """Execute the read operation to load data from the offline store."""
        try:
            retrieval_job = create_offline_store_retrieval_job(
                data_source=self.source,
                column_info=self.column_info,
                context=context,
                start_time=self.start_time,
                end_time=self.end_time,
                allow_pull_latest=self.allow_pull_latest,
            )

            if hasattr(retrieval_job, "to_ray_dataset"):
                ray_dataset = retrieval_job.to_ray_dataset()
            else:
                try:
                    arrow_table = retrieval_job.to_arrow()
                    ray_wrapper = get_ray_wrapper()
                    ray_dataset = ray_wrapper.from_arrow(arrow_table)
                except Exception:
                    df = retrieval_job.to_df()
                    ray_wrapper = get_ray_wrapper()
                    ray_dataset = ray_wrapper.from_pandas(df)

            field_mapping = getattr(self.source, "field_mapping", None)
            if field_mapping:
                ray_dataset = apply_field_mapping(ray_dataset, field_mapping)

            return DAGValue(
                data=ray_dataset,
                format=DAGFormat.RAY,
                metadata={
                    "source": "offline_store",
                    "source_type": type(self.source).__name__,
                    "start_time": self.start_time,
                    "end_time": self.end_time,
                },
            )

        except Exception as e:
            logger.error(f"Ray read node failed: {e}")
            raise


class RayJoinNode(DAGNode):
    """
    Ray node for joining entity dataframes with feature data.
    """

    def __init__(
        self,
        name: str,
        column_info,
        config: RayComputeEngineConfig,
        is_historical_retrieval: bool = False,
    ):
        super().__init__(name)
        self.column_info = column_info
        self.config = config
        self.is_historical_retrieval = is_historical_retrieval

    def execute(self, context: ExecutionContext) -> DAGValue:
        """Execute the join operation."""
        input_value = self.get_single_input_value(context)
        input_value.assert_format(DAGFormat.RAY)
        feature_dataset: Dataset = input_value.data

        # If this is not a historical retrieval, just return the feature data
        if not self.is_historical_retrieval or context.entity_df is None:
            return DAGValue(
                data=feature_dataset,
                format=DAGFormat.RAY,
                metadata={"joined": False},
            )

        entity_df = context.entity_df
        if isinstance(entity_df, pd.DataFrame):
            ray_wrapper = get_ray_wrapper()
            entity_dataset = ray_wrapper.from_pandas(entity_df)
        else:
            entity_dataset = entity_df

        join_keys = self.column_info.join_keys
        timestamp_col = self.column_info.timestamp_column
        requested_feats = getattr(self.column_info, "feature_cols", [])

        # Check if the feature dataset contains aggregated features (from aggregation node)
        # If so, we don't need point-in-time join logic - just simple join on entity keys
        is_aggregated = (
            input_value.metadata.get("aggregated", False)
            if input_value.metadata
            else False
        )

        feature_size = feature_dataset.size_bytes()

        if is_aggregated:
            # For aggregated features, do simple join on entity keys
            feature_df = feature_dataset.to_pandas()
            feature_ref = ray.put(feature_df)

            @safe_batch_processor
            def join_with_aggregated_features(batch: pd.DataFrame) -> pd.DataFrame:
                features = ray.get(feature_ref)
                if join_keys:
                    result = pd.merge(
                        batch,
                        features,
                        on=join_keys,
                        how="left",
                        suffixes=("", "_feature"),
                    )
                else:
                    result = batch.copy()
                return result

            joined_dataset = entity_dataset.map_batches(
                join_with_aggregated_features,
                batch_format="pandas",
                concurrency=self.config.max_workers or 12,
            )
        else:
            if feature_size <= self.config.broadcast_join_threshold_mb * 1024 * 1024:
                # Use broadcast join for small feature datasets
                joined_dataset = broadcast_join(
                    entity_dataset,
                    feature_dataset.to_pandas(),
                    join_keys,
                    timestamp_col,
                    requested_feats,
                )
            else:
                # Use distributed join for large datasets
                joined_dataset = distributed_windowed_join(
                    entity_dataset,
                    feature_dataset,
                    join_keys,
                    timestamp_col,
                    requested_feats,
                )

        return DAGValue(
            data=joined_dataset,
            format=DAGFormat.RAY,
            metadata={
                "joined": True,
                "join_keys": join_keys,
                "join_strategy": "broadcast"
                if feature_size <= self.config.broadcast_join_threshold_mb * 1024 * 1024
                else "distributed",
            },
        )


class RayFilterNode(DAGNode):
    """
    Ray node for filtering data based on TTL and custom conditions.
    """

    def __init__(
        self,
        name: str,
        column_info,
        config: RayComputeEngineConfig,
        ttl: Optional[timedelta] = None,
        filter_condition: Optional[str] = None,
    ):
        super().__init__(name)
        self.column_info = column_info
        self.config = config
        self.ttl = ttl
        self.filter_condition = filter_condition

    def execute(self, context: ExecutionContext) -> DAGValue:
        """Execute the filter operation."""
        input_value = self.get_single_input_value(context)
        input_value.assert_format(DAGFormat.RAY)
        dataset: Dataset = input_value.data

        @safe_batch_processor
        def apply_filters(batch: pd.DataFrame) -> pd.DataFrame:
            """Apply TTL and custom filters to the batch."""

            filtered_batch = batch.copy()

            # Apply TTL filter if specified
            if self.ttl:
                timestamp_col = self.column_info.timestamp_column
                if timestamp_col in filtered_batch.columns:
                    # Convert to datetime if not already
                    if not pd.api.types.is_datetime64_any_dtype(
                        filtered_batch[timestamp_col]
                    ):
                        filtered_batch[timestamp_col] = pd.to_datetime(
                            filtered_batch[timestamp_col]
                        )

                    # For historical retrieval, use entity timestamp for TTL calculation
                    if ENTITY_TS_ALIAS in filtered_batch.columns:
                        # Use entity timestamp for TTL calculation (historical retrieval)
                        if not pd.api.types.is_datetime64_any_dtype(
                            filtered_batch[ENTITY_TS_ALIAS]
                        ):
                            filtered_batch[ENTITY_TS_ALIAS] = pd.to_datetime(
                                filtered_batch[ENTITY_TS_ALIAS]
                            )

                        # Apply TTL filter with both upper and lower bounds:
                        # 1. feature.ts <= entity.event_timestamp (upper bound)
                        # 2. feature.ts >= entity.event_timestamp - ttl (lower bound)
                        upper_bound = filtered_batch[ENTITY_TS_ALIAS]
                        lower_bound = filtered_batch[ENTITY_TS_ALIAS] - self.ttl

                        filtered_batch = filtered_batch[
                            (filtered_batch[timestamp_col] <= upper_bound)
                            & (filtered_batch[timestamp_col] >= lower_bound)
                        ]
                    else:
                        # Use current time for TTL calculation (real-time retrieval)
                        # Check if timestamp column is timezone-aware
                        if isinstance(
                            filtered_batch[timestamp_col].dtype, pd.DatetimeTZDtype
                        ):
                            # Use timezone-aware current time
                            current_time = datetime.now(timezone.utc)
                        else:
                            # Use naive datetime
                            current_time = datetime.now()

                        ttl_threshold = current_time - self.ttl

                        # Apply TTL filter
                        filtered_batch = filtered_batch[
                            filtered_batch[timestamp_col] >= ttl_threshold
                        ]

            # Apply custom filter condition if specified
            if self.filter_condition:
                try:
                    filtered_batch = filtered_batch.query(self.filter_condition)
                except Exception as e:
                    logger.warning(f"Custom filter failed: {e}")

            return filtered_batch

        filtered_dataset = dataset.map_batches(apply_filters, batch_format="pandas")

        return DAGValue(
            data=filtered_dataset,
            format=DAGFormat.RAY,
            metadata={
                "filtered": True,
                "ttl": self.ttl,
                "filter_condition": self.filter_condition,
            },
        )


def _tile_and_window_entity_group(
    group_df: pd.DataFrame,
    *,
    aggregations: List[Aggregation],
    group_by_keys: List[str],
    timestamp_col: str,
    created_timestamp_col: Optional[str],
    hop_size: Optional[timedelta],
    hop_range: Optional[Tuple[int, int]] = None,
) -> pd.DataFrame:
    """Compute windowed tiled aggregations for a single entity group.

    Runs the full cumulative-tile -> windowed -> dedup pipeline on one entity
    group's rows. Tiling is per-entity independent, so this is applied in
    parallel across entities via ``groupby(...).map_groups(...)`` instead of
    pulling the entire dataset to the driver. Returns an empty frame with the
    expected columns when a group yields no windowed rows, so the output schema
    stays consistent across groups.

    ``hop_range`` is the ``(first_hop_ms, last_hop_ms)`` of the whole dataset. It
    is passed so every entity's hop grid runs to the same final hop as a single
    whole-frame pass would. Without it, an entity that has been inactive longer
    than the window would stop tiling at its own last event, and dedup would keep
    that stale window instead of the current (decayed) value.
    """
    from feast.aggregation.tiling.orchestrator import apply_sawtooth_window_tiling
    from feast.aggregation.tiling.tile_subtraction import (
        convert_cumulative_to_windowed,
        deduplicate_keep_latest,
    )

    effective_hop = hop_size or timedelta(minutes=5)

    feature_columns = [agg.resolved_name(agg.time_window) for agg in aggregations]
    output_columns = [*group_by_keys, timestamp_col, *feature_columns]
    if created_timestamp_col:
        output_columns.append(created_timestamp_col)

    def _empty() -> pd.DataFrame:
        return pd.DataFrame(columns=output_columns)

    if group_df.empty:
        return _empty()

    # Group aggregations by time window (all windows share the same hop grid).
    window_to_aggs: Dict[timedelta, List[Aggregation]] = {}
    for agg in aggregations:
        if agg.time_window is not None:
            window_to_aggs.setdefault(agg.time_window, []).append(agg)

    windowed_pdfs = []
    for window_size, window_aggs in window_to_aggs.items():
        tiles_pdf = apply_sawtooth_window_tiling(
            df=group_df,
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

    if len(windowed_pdfs) == 1:
        final_pdf = windowed_pdfs[0]
    else:
        # Different windows share the hop grid; outer-merge on entity + timestamp.
        final_pdf = windowed_pdfs[0]
        join_keys = group_by_keys + [timestamp_col]
        for pdf in windowed_pdfs[1:]:
            final_pdf = pd.merge(
                final_pdf, pdf, on=join_keys, how="outer", suffixes=("", "_dup")
            )
            final_pdf = final_pdf.loc[:, ~final_pdf.columns.str.endswith("_dup")]

    if timestamp_col in final_pdf.columns and not final_pdf.empty:
        final_pdf = deduplicate_keep_latest(final_pdf, group_by_keys, timestamp_col)

    # Tiling drops the created timestamp; add back the latest per group.
    if (
        created_timestamp_col
        and created_timestamp_col in group_df.columns
        and not final_pdf.empty
    ):
        latest_created = (
            group_df.groupby(group_by_keys)[created_timestamp_col].max().reset_index()
        )
        final_pdf = final_pdf.merge(latest_created, on=group_by_keys, how="left")

    return final_pdf


class RayAggregationNode(DAGNode):
    """
    Ray node for performing aggregations on feature data.
    """

    def __init__(
        self,
        name: str,
        aggregations: List[Aggregation],
        group_by_keys: List[str],
        timestamp_col: str,
        config: RayComputeEngineConfig,
        enable_tiling: bool = False,
        hop_size: Optional[timedelta] = None,
        created_timestamp_col: Optional[str] = None,
    ):
        super().__init__(name)
        self.aggregations = aggregations
        self.group_by_keys = group_by_keys
        self.timestamp_col = timestamp_col
        self.created_timestamp_col = created_timestamp_col
        self.config = config
        self.enable_tiling = enable_tiling
        self.hop_size = hop_size

    def execute(self, context: ExecutionContext) -> DAGValue:
        """Execute the aggregation operation."""
        input_value = self.get_single_input_value(context)
        input_value.assert_format(DAGFormat.RAY)
        dataset: Dataset = input_value.data

        # Check if tiling should be used
        has_time_windows = any(agg.time_window for agg in self.aggregations)
        if self.enable_tiling and has_time_windows:
            return self._execute_tiled_aggregation(dataset)
        else:
            return self._execute_standard_aggregation(dataset)

    def _execute_tiled_aggregation(self, dataset: Dataset) -> DAGValue:
        """Execute tiled aggregation, distributed per entity group.

        The cumulative-tile -> windowed -> dedup pipeline is per-entity
        independent, so it runs in parallel across entities via
        ``groupby(group_by_keys).map_groups(...)`` rather than converting the
        entire dataset to pandas on the driver (the previous bottleneck). With
        no entity keys there is nothing to distribute on, so a single pandas
        pass over the dataset is used instead.
        """
        for agg in self.aggregations:
            if agg.time_window is None:
                raise ValueError(
                    f"Tiling is enabled but aggregation on column '{agg.column}' has no time_window set. "
                    f"Either set time_window for all aggregations or disable tiling by setting enable_tiling=False."
                )

        if self.group_by_keys:
            # Every entity group must tile over the same hop grid as a single
            # whole-frame pass; otherwise an entity inactive longer than the
            # window stops tiling at its own last event and dedup keeps a stale
            # window. Compute the global hop range once, distributed, and share
            # it across groups.
            hop_range = self._compute_global_hop_range(dataset)
            aggregated_dataset = dataset.groupby(self.group_by_keys).map_groups(
                # Remaining args are supplied at runtime via fn_kwargs below.
                _tile_and_window_entity_group,  # type: ignore[arg-type]
                batch_format="pandas",
                fn_kwargs={
                    "aggregations": self.aggregations,
                    "group_by_keys": self.group_by_keys,
                    "timestamp_col": self.timestamp_col,
                    "created_timestamp_col": self.created_timestamp_col,
                    "hop_size": self.hop_size,
                    "hop_range": hop_range,
                },
            )
        else:
            ray_wrapper = get_ray_wrapper()
            final_pdf = _tile_and_window_entity_group(
                dataset.to_pandas(),
                aggregations=self.aggregations,
                group_by_keys=self.group_by_keys,
                timestamp_col=self.timestamp_col,
                created_timestamp_col=self.created_timestamp_col,
                hop_size=self.hop_size,
            )
            aggregated_dataset = ray_wrapper.from_pandas(final_pdf)

        return DAGValue(
            data=aggregated_dataset,
            format=DAGFormat.RAY,
            metadata={
                "aggregated": True,
                "aggregations": len(self.aggregations),
                "group_by_keys": self.group_by_keys,
                "tiled": True,
            },
        )

    def _compute_global_hop_range(self, dataset: Dataset) -> Optional[Tuple[int, int]]:
        """Global ``(first_hop_ms, last_hop_ms)`` across the whole dataset.

        Computed once via Ray's distributed min/max so every entity group tiles
        over the same hop grid, matching a single whole-frame pass. The hop size
        must match the one ``_tile_and_window_entity_group`` uses. Returns None
        when the dataset has no usable timestamps, leaving each group to fall
        back to its own range.

        The range is taken only over rows with valid grouping keys, matching
        whole-frame tiling, whose pandas ``groupby`` drops null-key rows before
        deriving the final hop. Otherwise a later null-key event would advance
        every valid entity's cutoff and expire values the whole-frame path keeps.
        """
        from feast.aggregation.tiling.orchestrator import compute_hop_range

        effective_hop = self.hop_size or timedelta(minutes=5)
        timestamp_col = self.timestamp_col
        group_by_keys = self.group_by_keys

        def _valid_key_timestamps(batch: pd.DataFrame) -> pd.DataFrame:
            if group_by_keys:
                mask = batch[group_by_keys].notna().all(axis=1)
                batch = batch.loc[mask]
            return batch[[timestamp_col]]

        try:
            eligible = dataset.map_batches(_valid_key_timestamps, batch_format="pandas")
            min_ts = eligible.min(timestamp_col)
            max_ts = eligible.max(timestamp_col)
        except Exception as e:
            logger.warning(
                f"Could not compute global hop range for tiling, falling back to "
                f"per-entity ranges: {e}"
            )
            return None
        if min_ts is None or max_ts is None:
            return None
        return compute_hop_range(pd.Series([min_ts, max_ts]), effective_hop)

    def _execute_standard_aggregation(self, dataset: Dataset) -> DAGValue:
        """Execute standard aggregation without tiling."""
        # Convert aggregations to Ray's groupby format
        agg_dict = {}
        for agg in self.aggregations:
            feature_name = agg.resolved_name(agg.time_window)

            if agg.function == "count":
                agg_dict[feature_name] = (agg.column, "count")
            elif agg.function == "sum":
                agg_dict[feature_name] = (agg.column, "sum")
            elif agg.function == "mean" or agg.function == "avg":
                agg_dict[feature_name] = (agg.column, "mean")
            elif agg.function == "min":
                agg_dict[feature_name] = (agg.column, "min")
            elif agg.function == "max":
                agg_dict[feature_name] = (agg.column, "max")
            elif agg.function == "std":
                agg_dict[feature_name] = (agg.column, "std")
            elif agg.function == "var":
                agg_dict[feature_name] = (agg.column, "var")
            elif agg.function == "count_distinct":
                agg_dict[feature_name] = (agg.column, "nunique")
            else:
                raise ValueError(f"Unknown aggregation function: {agg.function}.")

        # Apply aggregations using pandas fallback (Ray's native groupby has compatibility issues)
        if self.group_by_keys and agg_dict:
            # Use pandas-based aggregation for entire dataset
            aggregated_dataset = self._fallback_pandas_aggregation(dataset, agg_dict)
        else:
            # No group keys or aggregations, return original dataset
            aggregated_dataset = dataset

        return DAGValue(
            data=aggregated_dataset,
            format=DAGFormat.RAY,
            metadata={
                "aggregated": True,
                "aggregations": len(self.aggregations),
                "group_by_keys": self.group_by_keys,
            },
        )

    def _fallback_pandas_aggregation(self, dataset: Dataset, agg_dict: dict) -> Dataset:
        """Fallback to pandas-based aggregation for the entire dataset."""
        # Convert entire dataset to pandas for aggregation
        df = dataset.to_pandas()

        if df.empty:
            return dataset

        # Group by the specified keys
        if self.group_by_keys:
            grouped = df.groupby(self.group_by_keys)
        else:
            # If no group keys, apply aggregations to entire dataset
            grouped = df.groupby(lambda x: 0)  # Dummy grouping

        # Apply each aggregation
        agg_results = []
        for feature_name, (column, function) in agg_dict.items():
            if column in df.columns:
                if function == "count":
                    result = grouped[column].count()
                elif function == "sum":
                    result = grouped[column].sum()
                elif function == "mean":
                    result = grouped[column].mean()
                elif function == "min":
                    result = grouped[column].min()
                elif function == "max":
                    result = grouped[column].max()
                elif function == "std":
                    result = grouped[column].std()
                elif function == "var":
                    result = grouped[column].var()
                elif function == "nunique":
                    result = grouped[column].nunique()
                else:
                    raise ValueError(f"Unknown aggregation function: {function}.")

                result.name = feature_name
                agg_results.append(result)

        # Combine aggregation results
        if agg_results:
            # Keep the latest timestamps per group; the online write needs them.
            for ts_col in (self.timestamp_col, self.created_timestamp_col):
                if ts_col and ts_col in df.columns:
                    agg_results.append(grouped[ts_col].max())
            result_df = pd.concat(agg_results, axis=1)

            # Reset index to make group keys regular columns
            if self.group_by_keys:
                result_df = result_df.reset_index()

            # Convert back to Ray Dataset
            ray_wrapper = get_ray_wrapper()
            return ray_wrapper.from_pandas(result_df)
        else:
            return dataset


class RayDedupNode(DAGNode):
    """
    Ray node for deduplicating records.

    Two dedup strategies are provided:

    * **Materialization** (``is_materialization=True``): per-block
      ``drop_duplicates``.  This is streaming-friendly because it never needs
      to see all blocks at once.  Any cross-block duplicates are resolved by
      the online store, which does an UPSERT and therefore naturally keeps the
      last-written value.  This avoids the ``groupby().map_groups()`` full
      shuffle that would otherwise block until every single block was produced.
      Sequence-mode views keep ``keep`` rows per entity in each block; the
      online store trims each entity to its max_length after appending.

    * **Historical retrieval** (``is_materialization=False``): global
      ``groupby().map_groups()``.  Correctness is required here because the
      entity-timestamp join must return exactly one feature row per
      (entity, query-timestamp) pair.
    """

    def __init__(
        self,
        name: str,
        column_info,
        config: RayComputeEngineConfig,
        is_materialization: bool = False,
        keep: int = 1,
    ):
        super().__init__(name)
        self.column_info = column_info
        self.config = config
        self.is_materialization = is_materialization
        self.keep = keep

    def execute(self, context: ExecutionContext) -> DAGValue:
        """Execute the deduplication operation."""
        input_value = self.get_single_input_value(context)
        input_value.assert_format(DAGFormat.RAY)
        dataset: Dataset = input_value.data

        join_keys = self.column_info.join_keys
        timestamp_col = self.column_info.timestamp_column

        if join_keys:
            if self.is_materialization:
                # Per-block dedup: streaming-safe, no full shuffle required.
                # Cross-block duplicates are handled by the online-store UPSERT.
                #
                # IMPORTANT: do NOT call dataset.schema() here.  For streaming
                # datasets backed by slow map_batches actors, .schema() triggers
                # eager block execution to
                # infer the output type.  Those blocks are consumed and LOST —
                # they never reach the write stage.  We therefore defer the
                # column-existence check to inside _dedup_block, which runs in
                # a worker per block without interfering with streaming.
                _join_keys = list(join_keys)
                _ts_col = timestamp_col
                _keep = self.keep

                def _dedup_block(block: pd.DataFrame) -> pd.DataFrame:
                    available = [k for k in _join_keys if k in block.columns]
                    if not available:
                        return block
                    has_ts = bool(_ts_col) and _ts_col in block.columns
                    if has_ts:
                        block = block.sort_values(_ts_col, ascending=False)
                    if _keep == 1:
                        return block.drop_duplicates(subset=available)
                    if not has_ts:
                        return block.groupby(available, sort=False, dropna=False).head(
                            _keep
                        )
                    # Dense-rank by event timestamp so duplicate rows of the
                    # same event share a rank instead of each consuming a slot.
                    rank = block.groupby(available, sort=False, dropna=False)[
                        _ts_col
                    ].rank(method="dense", ascending=False)
                    return block[rank.to_numpy() <= _keep]

                dataset = dataset.map_batches(_dedup_block, batch_format="pandas")
            else:
                # Global dedup via groupby: required for historical retrieval
                # where the entity–timestamp join must return exactly one row
                # per (entity, query-timestamp) pair.
                # NOTE: groupby().map_groups() is a full shuffle and blocks
                # until ALL upstream blocks are produced.  Use only when
                # correctness across partition boundaries is mandatory.
                available_join_keys = [
                    k for k in join_keys if k in dataset.schema().names
                ]
                available_ts_col = (
                    timestamp_col if timestamp_col in dataset.schema().names else None
                )

                if available_join_keys:

                    def _keep_latest_in_group(group: pd.DataFrame) -> pd.DataFrame:
                        if available_ts_col and available_ts_col in group.columns:
                            group = group.sort_values(available_ts_col, ascending=False)
                        return group.head(1)

                    dataset = dataset.groupby(available_join_keys).map_groups(
                        _keep_latest_in_group, batch_format="pandas"
                    )

        deduped_dataset = dataset

        return DAGValue(
            data=deduped_dataset,
            format=DAGFormat.RAY,
            metadata={"deduped": True},
        )


class RayTransformationNode(DAGNode):
    """
    Ray node for applying feature transformations.
    """

    def __init__(
        self,
        name: str,
        transformation,
        config: RayComputeEngineConfig,
    ):
        super().__init__(name)
        self.transformation = transformation
        self.transformation_name = getattr(transformation, "name", "unknown")
        self.config = config

    def execute(self, context: ExecutionContext) -> DAGValue:
        """Execute the transformation operation."""
        input_value = self.get_single_input_value(context)
        input_value.assert_format(DAGFormat.RAY)
        dataset: Dataset = input_value.data

        # Check transformation mode
        from feast.transformation.mode import TransformationMode

        transformation_mode = getattr(
            self.transformation, "mode", TransformationMode.PYTHON
        )
        is_ray_native = transformation_mode in (TransformationMode.RAY, "ray")
        if is_ray_native:
            transformation_func = None
            if hasattr(self.transformation, "udf") and callable(
                self.transformation.udf
            ):
                transformation_func = self.transformation.udf
            elif callable(self.transformation):
                transformation_func = self.transformation

            if transformation_func:
                transformed_dataset = transformation_func(dataset)
            else:
                logger.warning(
                    "No transformation function available in RAY mode, returning original dataset"
                )
                transformed_dataset = dataset
        else:
            transformation_serialized = None
            if hasattr(self.transformation, "udf") and callable(
                self.transformation.udf
            ):
                transformation_serialized = dill.dumps(self.transformation.udf)
            elif callable(self.transformation):
                transformation_serialized = dill.dumps(self.transformation)

            # Not wrapped in safe_batch_processor: a failed UDF must fail the job.
            def apply_transformation_with_serialized_udf(
                batch: pd.DataFrame,
            ) -> pd.DataFrame:
                """Apply the transformation using pre-serialized UDF."""
                if _is_empty_batch(batch):
                    return batch

                if transformation_serialized:
                    transformation_func = dill.loads(transformation_serialized)
                    transformed_batch = transformation_func(batch)
                else:
                    logger.warning(
                        "No serialized transformation available, returning original batch"
                    )
                    transformed_batch = batch

                return transformed_batch

            num_gpus = getattr(self.config, "num_gpus", None) or None
            task_options: Dict[str, Any] = dict(
                getattr(self.config, "worker_task_options", None) or {}
            )
            if num_gpus:
                task_options["num_gpus"] = num_gpus
            batch_format = (
                getattr(self.config, "gpu_batch_format", "pandas")
                if num_gpus
                else "pandas"
            )
            # Only the scheduling-relevant subset flows into map_batches
            _MAP_BATCHES_RESOURCE_KEYS = {
                "num_gpus",
                "num_cpus",
                "accelerator_type",
                "resources",
            }
            map_kwargs: Dict[str, Any] = {
                "batch_format": batch_format,
                "concurrency": self.config.max_workers or 12,
                **{
                    k: v
                    for k, v in task_options.items()
                    if k in _MAP_BATCHES_RESOURCE_KEYS
                },
            }
            transformed_dataset = dataset.map_batches(
                apply_transformation_with_serialized_udf,
                **map_kwargs,
            )

        return DAGValue(
            data=transformed_dataset,
            format=DAGFormat.RAY,
            metadata={
                "transformed": True,
                "transformation": self.transformation_name,
            },
        )


class RayDerivedReadNode(DAGNode):
    """
    Ray node for reading derived feature views after parent dependencies are materialized.
    This node ensures that parent feature views are fully materialized before reading from their sink_source.
    """

    def __init__(
        self,
        name: str,
        feature_view: FeatureView,
        parent_dependencies: List[DAGNode],
        config: RayComputeEngineConfig,
        column_info,
        is_materialization: bool = True,
    ):
        super().__init__(name)
        self.feature_view = feature_view
        self.config = config
        self.column_info = column_info
        self.is_materialization = is_materialization

        # Add parent dependencies to ensure they execute first
        for parent in parent_dependencies:
            self.add_input(parent)

    def execute(self, context: ExecutionContext) -> DAGValue:
        """Execute the derived read operation after parents are materialized."""
        parent_values = self.get_input_values(context)

        if not parent_values:
            raise ValueError(
                f"No parent data available for derived view {self.feature_view.name}"
            )

        parent_value = parent_values[0]
        parent_value.assert_format(DAGFormat.RAY)

        if has_transformation(self.feature_view):
            transformation_func = get_transformation_function(self.feature_view)
            if callable(transformation_func):

                def apply_transformation(batch: pd.DataFrame) -> pd.DataFrame:
                    return transformation_func(batch)

                transformed_dataset = parent_value.data.map_batches(
                    apply_transformation,
                    batch_format="pandas",
                    concurrency=self.config.max_workers or 12,
                )
                return DAGValue(
                    data=transformed_dataset,
                    format=DAGFormat.RAY,
                    metadata={
                        "source": "derived_from_parent",
                        "source_description": f"Transformed data from parent for {self.feature_view.name}",
                    },
                )

        return DAGValue(
            data=parent_value.data,
            format=DAGFormat.RAY,
            metadata={
                "source": "derived_from_parent",
                "source_description": f"Data from parent for {self.feature_view.name}",
            },
        )


class RayWriteNode(DAGNode):
    """
    Ray node for writing results to online/offline stores and sink_source paths.
    This node handles writing intermediate results for derived feature views.
    """

    def __init__(
        self,
        name: str,
        feature_view: Union[BatchFeatureView, StreamFeatureView, FeatureView],
        inputs=None,
        config: Optional[RayComputeEngineConfig] = None,
    ):
        super().__init__(name, inputs=inputs)
        self.feature_view = feature_view
        self.config = config

    def execute(self, context: ExecutionContext) -> DAGValue:
        """Execute the write operation."""
        input_value = self.get_single_input_value(context)
        input_value.assert_format(DAGFormat.RAY)
        dataset: Dataset = input_value.data

        serialized_artifacts = SerializedArtifacts.serialize(
            feature_view=self.feature_view, repo_config=context.repo_config
        )

        # Not wrapped in safe_batch_processor: a failed write must fail the job.
        def write_batch_with_serialized_artifacts(batch: pd.DataFrame) -> pd.DataFrame:
            """Write each batch using pre-serialized artifacts."""
            if _is_empty_batch(batch):
                return batch

            (
                feature_view,
                online_store,
                offline_store,
                repo_config,
            ) = serialized_artifacts.unserialize()

            arrow_table = pa.Table.from_pandas(batch)

            # Write to online store if enabled
            write_to_online_store(
                arrow_table=arrow_table,
                feature_view=feature_view,
                online_store=online_store,
                repo_config=repo_config,
            )

            # Write to offline store if enabled
            if getattr(feature_view, "offline", False):
                offline_store.offline_write_batch(
                    config=repo_config,
                    feature_view=feature_view,
                    table=arrow_table,
                    progress=lambda x: None,
                )

            return batch

        # Resolve write concurrency from config.
        # write_concurrency takes precedence; falls back to max_workers, then 1.
        if self.config is not None and self.config.write_concurrency is not None:
            _write_concurrency = self.config.write_concurrency
        elif self.config is not None and self.config.max_workers is not None:
            _write_concurrency = self.config.max_workers
        else:
            _write_concurrency = 1

        written_dataset = dataset.map_batches(
            write_batch_with_serialized_artifacts,
            batch_format="pandas",
            concurrency=_write_concurrency,
        )
        written_dataset = written_dataset.materialize()

        return DAGValue(
            data=written_dataset,
            format=DAGFormat.RAY,
            metadata={
                "written": True,
                "feature_view": self.feature_view.name,
                "online": getattr(self.feature_view, "online", False),
                "offline": getattr(self.feature_view, "offline", False),
                "batch_source_path": getattr(
                    getattr(self.feature_view, "batch_source", None), "path", "unknown"
                ),
            },
        )


class RayValidationNode(DAGNode):
    """
    Ray node for validating feature data against the declared schema.

    Checks that all expected columns are present and logs warnings for
    type mismatches.  Validation runs once on the first batch to avoid
    per-batch overhead; the full dataset is passed through unchanged.
    """

    def __init__(
        self,
        name: str,
        expected_columns: Dict[str, Optional[pa.DataType]],
        json_columns: Optional[Set[str]] = None,
        inputs: Optional[List[DAGNode]] = None,
    ):
        super().__init__(name, inputs=inputs)
        self.expected_columns = expected_columns
        self.json_columns = json_columns or set()

    def execute(self, context: ExecutionContext) -> DAGValue:
        input_value = self.get_single_input_value(context)
        dataset = input_value.data

        if not self.expected_columns:
            context.node_outputs[self.name] = input_value
            return input_value

        expected_names = set(self.expected_columns.keys())

        schema = dataset.schema()
        actual_columns = set(schema.names)

        missing = expected_names - actual_columns
        if missing:
            raise ValueError(
                f"[Validation: {self.name}] Missing expected columns: {missing}. "
                f"Actual columns: {sorted(actual_columns)}"
            )

        for col_name, expected_type in self.expected_columns.items():
            if expected_type is None:
                continue
            actual_field = schema.field(col_name)
            actual_type = actual_field.type
            if actual_type != expected_type:
                # Map type compatibility
                if pa.types.is_map(expected_type) and (
                    pa.types.is_map(actual_type)
                    or pa.types.is_struct(actual_type)
                    or pa.types.is_list(actual_type)
                ):
                    continue

                # JSON type compatibility (large_string / string)
                if pa.types.is_large_string(expected_type) and (
                    pa.types.is_string(actual_type)
                    or pa.types.is_large_string(actual_type)
                ):
                    continue

                # Struct type compatibility
                if pa.types.is_struct(expected_type) and (
                    pa.types.is_struct(actual_type)
                    or pa.types.is_map(actual_type)
                    or pa.types.is_list(actual_type)
                ):
                    continue

                logger.warning(
                    "[Validation: %s] Column '%s' type mismatch: expected %s, got %s",
                    self.name,
                    col_name,
                    expected_type,
                    actual_type,
                )

        # Validate JSON well-formedness for declared Json columns
        if self.json_columns:
            try:
                first_batch = dataset.take_batch(1000)
            except Exception:
                logger.debug(
                    "[Validation: %s] Could not sample batch for JSON validation.",
                    self.name,
                )
                first_batch = None

            if first_batch is not None:
                for col_name in self.json_columns:
                    if col_name not in first_batch:
                        continue

                    values = first_batch[col_name]
                    invalid_count = 0
                    first_error = None
                    first_error_row = None

                    for i, value in enumerate(values):
                        if value is None:
                            continue
                        if not isinstance(value, str):
                            continue
                        try:
                            json.loads(value)
                        except (json.JSONDecodeError, TypeError) as e:
                            invalid_count += 1
                            if first_error is None:
                                first_error = str(e)
                                first_error_row = i

                    if invalid_count > 0:
                        raise ValueError(
                            f"[Validation: {self.name}] Column '{col_name}' declared "
                            f"as Json contains {invalid_count} invalid JSON value(s) "
                            f"in sampled batch. First error at row {first_error_row}: "
                            f"{first_error}"
                        )

        logger.debug("[Validation: %s] Schema validation passed.", self.name)
        context.node_outputs[self.name] = input_value
        return input_value
