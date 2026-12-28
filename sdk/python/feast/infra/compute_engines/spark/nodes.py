import json
import logging
from collections import defaultdict
from datetime import datetime, timedelta
from typing import Callable, Dict, Iterator, List, Optional, Set, Tuple, Union, cast

import pandas as pd
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    BinaryType,
    BooleanType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    MapType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
from pyspark.sql.types import (
    DataType as SparkDataType,
)

from feast import BatchFeatureView, StreamFeatureView
from feast.aggregation import Aggregation, resolve_shared_time_window
from feast.aggregation.tiling.orchestrator import tile_and_window
from feast.data_source import DataSource
from feast.infra.common.serde import SerializedArtifacts
from feast.infra.compute_engines.dag.context import ColumnInfo, ExecutionContext
from feast.infra.compute_engines.dag.model import DAGFormat
from feast.infra.compute_engines.dag.node import DAGNode
from feast.infra.compute_engines.dag.value import DAGValue
from feast.infra.compute_engines.spark.utils import map_in_arrow
from feast.infra.compute_engines.utils import (
    ENTITY_TS_ALIAS,
    create_offline_store_retrieval_job,
    infer_entity_timestamp_column,
)
from feast.infra.offline_stores.contrib.spark_offline_store.spark import (
    SparkRetrievalJob,
    _get_entity_schema,
)
from feast.infra.offline_stores.contrib.spark_offline_store.spark_source import (
    SparkSource,
)
from feast.transformation.udf_rehydrate import resolve_udf

logger = logging.getLogger(__name__)


def from_feast_to_spark_type(feast_type) -> Optional[SparkDataType]:
    """Convert a Feast type to a PySpark DataType.

    Returns None if the Feast type cannot be mapped.
    """
    from feast.types import (
        Array,
        PrimitiveFeastType,
        Set,
        Struct,
    )

    if isinstance(feast_type, Struct):
        from pyspark.sql.types import StructField

        spark_fields = []
        for name, ftype in feast_type.fields.items():
            spark_type = from_feast_to_spark_type(ftype)
            if spark_type is None:
                return None
            spark_fields.append(StructField(name, spark_type, nullable=True))
        return StructType(spark_fields)

    if isinstance(feast_type, PrimitiveFeastType):
        mapping = {
            PrimitiveFeastType.BYTES: BinaryType(),
            PrimitiveFeastType.PDF_BYTES: BinaryType(),
            PrimitiveFeastType.IMAGE_BYTES: BinaryType(),
            PrimitiveFeastType.STRING: StringType(),
            PrimitiveFeastType.UUID: StringType(),
            PrimitiveFeastType.TIME_UUID: StringType(),
            PrimitiveFeastType.INT32: IntegerType(),
            PrimitiveFeastType.INT64: LongType(),
            PrimitiveFeastType.FLOAT64: DoubleType(),
            PrimitiveFeastType.FLOAT32: FloatType(),
            PrimitiveFeastType.BOOL: BooleanType(),
            PrimitiveFeastType.UNIX_TIMESTAMP: TimestampType(),
            PrimitiveFeastType.ZONED_TIMESTAMP: TimestampType(),
            PrimitiveFeastType.MAP: MapType(StringType(), StringType()),
            PrimitiveFeastType.JSON: StringType(),
        }
        return mapping.get(feast_type)

    if isinstance(feast_type, Array):
        base_type = feast_type.base_type
        if isinstance(base_type, Struct):
            inner = from_feast_to_spark_type(base_type)
            return ArrayType(inner) if inner else None
        if isinstance(base_type, PrimitiveFeastType):
            if base_type == PrimitiveFeastType.MAP:
                return ArrayType(MapType(StringType(), StringType()))
            inner = from_feast_to_spark_type(base_type)
            return ArrayType(inner) if inner else None

    if isinstance(feast_type, Set):
        inner = from_feast_to_spark_type(feast_type.base_type)
        return ArrayType(inner) if inner else None

    return None


def _spark_types_compatible(expected: SparkDataType, actual: SparkDataType) -> bool:
    """Check if two Spark types are compatible for validation purposes.

    Exact match is always compatible. Beyond that, we allow common
    representations that arise from different data source encodings.
    """
    if expected == actual:
        return True

    # Map ↔ Struct: data sources may encode maps as structs or vice versa
    if isinstance(expected, MapType) and isinstance(actual, (MapType, StructType)):
        return True
    if isinstance(expected, StructType) and isinstance(actual, (StructType, MapType)):
        return True

    # Json (StringType) is always compatible with StringType
    if isinstance(expected, StringType) and isinstance(actual, StringType):
        return True

    # Integer widening: IntegerType ↔ LongType
    if isinstance(expected, (IntegerType, LongType)) and isinstance(
        actual, (IntegerType, LongType)
    ):
        return True

    # Float widening: FloatType ↔ DoubleType
    if isinstance(expected, (FloatType, DoubleType)) and isinstance(
        actual, (FloatType, DoubleType)
    ):
        return True

    # Array compatibility: compare element types
    if isinstance(expected, ArrayType) and isinstance(actual, ArrayType):
        return _spark_types_compatible(expected.elementType, actual.elementType)

    return False


# Rename entity_df event_timestamp_col to match feature_df
def rename_entity_ts_column(
    spark_session: SparkSession, entity_df: DataFrame
) -> DataFrame:
    # check if entity_ts_alias already exists
    if ENTITY_TS_ALIAS in entity_df.columns:
        return entity_df

    entity_schema = _get_entity_schema(
        spark_session=spark_session,
        entity_df=entity_df,
    )
    event_timestamp_col = infer_entity_timestamp_column(entity_schema)
    if not isinstance(entity_df, DataFrame):
        entity_df = spark_session.createDataFrame(entity_df)
    entity_df = entity_df.withColumnRenamed(event_timestamp_col, ENTITY_TS_ALIAS)
    return entity_df


class SparkReadNode(DAGNode):
    def __init__(
        self,
        name: str,
        source: DataSource,
        column_info: ColumnInfo,
        spark_session: SparkSession,
        start_time: Optional[datetime] = None,
        end_time: Optional[datetime] = None,
        allow_pull_latest: bool = True,
    ):
        super().__init__(name)
        self.source = source
        self.column_info = column_info
        self.spark_session = spark_session
        self.start_time = start_time
        self.end_time = end_time
        self.allow_pull_latest = allow_pull_latest

    def execute(self, context: ExecutionContext) -> DAGValue:
        retrieval_job = create_offline_store_retrieval_job(
            data_source=self.source,
            column_info=self.column_info,
            context=context,
            start_time=self.start_time,
            end_time=self.end_time,
            allow_pull_latest=self.allow_pull_latest,
        )
        if isinstance(retrieval_job, SparkRetrievalJob):
            spark_df = cast(SparkRetrievalJob, retrieval_job).to_spark_df()
        else:
            arrow_table = retrieval_job.to_arrow()
            spark_df = self.spark_session.createDataFrame(arrow_table)

        return DAGValue(
            data=spark_df,
            format=DAGFormat.SPARK,
            metadata={
                "source": "feature_view_batch_source",
                "timestamp_field": self.column_info.timestamp_column,
                "created_timestamp_column": self.column_info.created_timestamp_column,
                "start_date": self.start_time,
                "end_date": self.end_time,
            },
        )


def _tiled_output_schema(
    input_schema: StructType,
    entity_keys: List[str],
    timestamp_col: str,
    aggregations: List[Aggregation],
    hop_size: timedelta,
) -> StructType:
    """
    Spark schema of ``tile_and_window``'s output.

    The tiling names its columns after the aggregations, so run it on one
    placeholder row to learn the names. Entity keys keep their input types, the
    timestamp is a tile end (``TimestampType``, as ``createDataFrame`` gave the
    driver path) and every tile and feature value is a float.
    """
    input_types = {field.name: field.dataType for field in input_schema.fields}
    probe = pd.DataFrame(
        {
            **{agg.column: [0.0] for agg in aggregations},
            **{key: [0] for key in entity_keys},
            timestamp_col: [pd.Timestamp(0)],
        }
    )
    columns = tile_and_window(
        probe,
        aggregations=aggregations,
        group_by_keys=entity_keys,
        timestamp_col=timestamp_col,
        hop_size=hop_size,
        hop_range=None,
    ).columns

    fields = []
    for column in columns:
        if column in entity_keys:
            data_type = input_types[column]
        elif column == timestamp_col:
            data_type = TimestampType()
        else:
            data_type = DoubleType()
        fields.append(StructField(column, data_type, nullable=True))
    return StructType(fields)


class SparkAggregationNode(DAGNode):
    def __init__(
        self,
        name: str,
        aggregations: List[Aggregation],
        group_by_keys: List[str],
        timestamp_col: str,
        spark_session: SparkSession,
        inputs=None,
        enable_tiling: bool = False,
        hop_size: Optional[timedelta] = None,
    ):
        super().__init__(name, inputs=inputs)
        self.aggregations = aggregations
        self.group_by_keys = group_by_keys
        self.timestamp_col = timestamp_col
        self.spark_session = spark_session
        self.enable_tiling = enable_tiling
        self.hop_size = hop_size

    def execute(self, context: ExecutionContext) -> DAGValue:
        input_value = self.get_single_input_value(context)
        input_value.assert_format(DAGFormat.SPARK)
        input_df: DataFrame = input_value.data

        # Check if tiling is enabled and we have time-windowed aggregations
        has_time_windows = any(agg.time_window for agg in self.aggregations)

        if self.enable_tiling and has_time_windows:
            return self._execute_tiled_aggregation(input_df)
        else:
            return self._execute_standard_aggregation(input_df)

    def _execute_tiled_aggregation(self, input_df: DataFrame) -> DAGValue:
        """
        Execute aggregation using tiling.

        The pandas tiling runs on the executors, one entity at a time
        (``groupBy(...).applyInPandas``), so the input never has to fit on the
        driver. Every entity is tiled over the hop range of the whole input,
        which gives the same result as tiling all entities in one pass.
        """
        from feast.aggregation.tiling.orchestrator import compute_hop_range

        entity_keys = list(self.group_by_keys)
        timestamp_col = self.timestamp_col
        hop_size = self.hop_size or timedelta(minutes=5)
        # Local so the applyInPandas closure does not capture self (and its
        # unpicklable SparkContext).
        aggregations = self.aggregations

        # Every aggregation must have a time window; group them by window only to
        # report the window sizes in metadata (the shared helper regroups them).
        aggs_by_window: Dict[timedelta, List[Aggregation]] = defaultdict(list)
        for agg in aggregations:
            if agg.time_window is None:
                raise ValueError(
                    f"Tiling is enabled but aggregation on column '{agg.column}' has no time_window set. "
                    f"Either set time_window for all aggregations or disable tiling by setting enable_tiling=False."
                )
            aggs_by_window[agg.time_window].append(agg)

        # Tiling reads only the keys, the timestamp and the aggregated columns,
        # and skips rows with a null key or timestamp, as pandas groupby does.
        input_df = input_df.select(
            *dict.fromkeys(
                entity_keys + [timestamp_col] + [agg.column for agg in aggregations]
            )
        ).dropna(subset=entity_keys + [timestamp_col])
        schema = _tiled_output_schema(
            input_df.schema, entity_keys, timestamp_col, aggregations, hop_size
        )

        # Find the hop range with the same pandas code that builds the tiles, so
        # both read the timestamps the same way (session time zone, which repeats
        # an hour when clocks go back; string parsing). Only one row is collected.
        def batch_hop_range(batches: Iterator[pd.DataFrame]) -> Iterator[pd.DataFrame]:
            for pdf in batches:
                batch_range = compute_hop_range(pdf[timestamp_col], hop_size)
                if batch_range is not None:
                    yield pd.DataFrame({"lo": [batch_range[0]], "hi": [batch_range[1]]})

        bounds = (
            input_df.select(timestamp_col)
            .mapInPandas(batch_hop_range, schema="lo long, hi long")
            .agg(F.min("lo"), F.max("hi"))
            .first()
        )
        hop_range = (
            None if bounds is None or bounds[0] is None else (bounds[0], bounds[1])
        )

        if hop_range is None:
            final_df = self.spark_session.createDataFrame([], schema)
        else:

            def tile_entity(key: Tuple, pdf: pd.DataFrame) -> pd.DataFrame:
                out = tile_and_window(
                    pdf,
                    aggregations=aggregations,
                    group_by_keys=entity_keys,
                    timestamp_col=timestamp_col,
                    hop_size=hop_size,
                    hop_range=hop_range,
                ).reindex(columns=schema.names)
                # The tiling reads rows with iterrows, which turns integer keys
                # into floats. Put back the group's exact key values.
                for col, value in zip(entity_keys, key):
                    out[col] = value
                return out

            final_df = input_df.groupBy(*entity_keys).applyInPandas(
                tile_entity, schema=schema
            )

        return DAGValue(
            data=final_df,
            format=DAGFormat.SPARK,
            metadata={
                "aggregated": True,
                "tiled": True,
                "window_sizes": [
                    int(tw.total_seconds()) for tw in aggs_by_window.keys()
                ],
            },
        )

    def _execute_standard_aggregation(self, input_df: DataFrame) -> DAGValue:
        """Execute standard Spark aggregation (existing logic)."""
        agg_exprs = []
        for agg in self.aggregations:
            if agg.function == "count_distinct":
                func_expr = F.countDistinct(agg.column)
            else:
                func_expr = getattr(F, agg.function)(agg.column)
            expr = func_expr.alias(agg.resolved_name(agg.time_window))
            agg_exprs.append(expr)

        if any(agg.time_window for agg in self.aggregations):
            # 🕒 Use Spark's `window` function
            time_window = resolve_shared_time_window(
                self.aggregations, engine="Spark", supports_tiling=True
            )
            assert time_window is not None
            window_duration_str = f"{int(time_window.total_seconds())} seconds"

            grouped = input_df.groupBy(
                *self.group_by_keys,
                F.window(F.col(self.timestamp_col), window_duration_str),
            ).agg(*agg_exprs)
        else:
            # Simple aggregation
            grouped = input_df.groupBy(
                *self.group_by_keys,
            ).agg(*agg_exprs)

        return DAGValue(
            data=grouped, format=DAGFormat.SPARK, metadata={"aggregated": True}
        )


class SparkJoinNode(DAGNode):
    def __init__(
        self,
        name: str,
        column_info: ColumnInfo,
        spark_session: SparkSession,
        inputs: Optional[List[DAGNode]] = None,
        how: str = "inner",
    ):
        super().__init__(name, inputs=inputs or [])
        self.column_info = column_info
        self.spark_session = spark_session
        self.how = how

    def execute(self, context: ExecutionContext) -> DAGValue:
        input_values = self.get_input_values(context)
        for val in input_values:
            val.assert_format(DAGFormat.SPARK)

        # Join all input DataFrames on join_keys
        joined_df = None
        for i, dag_value in enumerate(input_values):
            df = dag_value.data

            # Use original FeatureView name if available
            fv_name = self.inputs[i].name.split(":")[0]
            prefix = fv_name + "__"

            # Skip renaming join keys to preserve join compatibility
            renamed_cols = [
                F.col(c).alias(f"{prefix}{c}")
                if c not in self.column_info.join_keys
                else F.col(c)
                for c in df.columns
            ]
            df = df.select(*renamed_cols)
            if joined_df is None:
                joined_df = df
            else:
                joined_df = joined_df.join(
                    df, on=self.column_info.join_keys, how=self.how
                )

        # If entity_df is provided, join it in last
        entity_df = context.entity_df
        if entity_df is not None:
            entity_df = rename_entity_ts_column(
                spark_session=self.spark_session,
                entity_df=entity_df,
            )
            if joined_df is None:
                raise RuntimeError("No input features available to join with entity_df")

            joined_df = entity_df.join(
                joined_df, on=self.column_info.join_keys, how="left"
            )

        return DAGValue(
            data=joined_df,
            format=DAGFormat.SPARK,
            metadata={"joined_on": self.column_info.join_keys, "join_type": self.how},
        )


class SparkFilterNode(DAGNode):
    def __init__(
        self,
        name: str,
        column_info: ColumnInfo,
        spark_session: SparkSession,
        ttl: Optional[timedelta] = None,
        filter_condition: Optional[str] = None,
        inputs=None,
    ):
        super().__init__(name, inputs=inputs)
        self.column_info = column_info
        self.spark_session = spark_session
        self.ttl = ttl
        self.filter_condition = filter_condition

    def execute(self, context: ExecutionContext) -> DAGValue:
        input_value = self.get_single_input_value(context)
        input_value.assert_format(DAGFormat.SPARK)
        input_df: DataFrame = input_value.data

        # Get timestamp fields from feature view
        timestamp_column = self.column_info.timestamp_column

        # Optional filter: feature.ts <= entity.event_timestamp
        filtered_df = input_df
        if ENTITY_TS_ALIAS in input_df.columns:
            filtered_df = filtered_df.filter(
                F.col(timestamp_column) <= F.col(ENTITY_TS_ALIAS)
            )

            # Optional TTL filter: feature.ts >= entity.event_timestamp - ttl
            if self.ttl:
                ttl_seconds = int(self.ttl.total_seconds())
                lower_bound = F.col(ENTITY_TS_ALIAS) - F.expr(
                    f"INTERVAL {ttl_seconds} seconds"
                )
                filtered_df = filtered_df.filter(F.col(timestamp_column) >= lower_bound)

        # Optional custom filter condition
        if self.filter_condition:
            filtered_df = filtered_df.filter(self.filter_condition)

        return DAGValue(
            data=filtered_df,
            format=DAGFormat.SPARK,
            metadata={"filter_applied": True},
        )


class SparkDedupNode(DAGNode):
    def __init__(
        self,
        name: str,
        column_info: ColumnInfo,
        spark_session: SparkSession,
        inputs=None,
        keep: int = 1,
    ):
        super().__init__(name, inputs=inputs)
        self.column_info = column_info
        self.spark_session = spark_session
        self.keep = keep

    def execute(self, context: ExecutionContext) -> DAGValue:
        input_value = self.get_single_input_value(context)
        input_value.assert_format(DAGFormat.SPARK)
        input_df: DataFrame = input_value.data

        # Dedup based on join keys and event timestamp column, keeping the
        # newest `keep` events per entity
        partition_cols = self.column_info.join_keys
        deduped_df = input_df
        if partition_cols:
            if self.keep == 1:
                # Dedup with row_number: exactly one row per entity.
                ordering = [F.col(self.column_info.timestamp_column).desc()]
                if self.column_info.created_timestamp_column:
                    ordering.append(
                        F.col(self.column_info.created_timestamp_column).desc()
                    )
                rank = F.row_number()
            else:
                # Dedup with dense_rank over the event timestamp alone, so
                # duplicate rows of the same event share a rank instead of each
                # consuming a slot of `keep`.
                ordering = [F.col(self.column_info.timestamp_column).desc()]
                rank = F.dense_rank()

            window = Window.partitionBy(*partition_cols).orderBy(*ordering)
            deduped_df = (
                input_df.withColumn("row_num", rank.over(window))
                .filter(F.col("row_num") <= self.keep)
                .drop("row_num")
            )

        return DAGValue(
            data=deduped_df,
            format=DAGFormat.SPARK,
            metadata={"deduped": True},
        )


class SparkTileSeedNode(DAGNode):
    """Seed per-hop IR tiles into the online tile store, distributed by entity.

    Groups the raw (filtered) rows by join key and, on each executor, rebuilds
    the online store from :class:`SerializedArtifacts` and seeds the ``batch``
    namespace (overwrite, so re-materialize is idempotent). Passes the input
    rows through unchanged so any offline aggregation downstream still runs.
    """

    def __init__(
        self,
        name: str,
        feature_view: Union[BatchFeatureView, StreamFeatureView],
        group_by_keys: List[str],
        timestamp_col: str,
        batch_end_ms: Optional[int] = None,
        inputs=None,
    ):
        super().__init__(name, inputs=inputs)
        self.feature_view = feature_view
        self.group_by_keys = group_by_keys
        self.timestamp_col = timestamp_col
        self.batch_end_ms = batch_end_ms

    def execute(self, context: ExecutionContext) -> DAGValue:
        input_df: DataFrame = self.get_single_input_value(context).data
        # Bind to locals so the applyInPandas closure does not capture self
        # (and its unpicklable SparkContext).
        serialized_artifacts = SerializedArtifacts.serialize(
            feature_view=self.feature_view, repo_config=context.repo_config
        )
        entity_keys = list(self.group_by_keys)
        timestamp_col = self.timestamp_col
        batch_end_ms = self.batch_end_ms
        ack_schema = StructType([StructField("seeded", LongType(), True)])

        def seed_group(key: Tuple, pdf: pd.DataFrame) -> pd.DataFrame:
            from feast.aggregation.tiling.producer import (
                seed_batch_tiles_for_feature_view,
            )

            fv, online_store, _, repo_config = serialized_artifacts.unserialize()
            seed_batch_tiles_for_feature_view(
                online_store,
                repo_config,
                fv,
                pdf,
                group_by_keys=entity_keys,
                timestamp_col=timestamp_col,
                batch_end_ms=batch_end_ms,
            )
            return pd.DataFrame({"seeded": [len(pdf)]})

        # Trigger the seeding action; the tiles are written as a side effect.
        input_df.groupBy(*entity_keys).applyInPandas(
            seed_group, schema=ack_schema
        ).count()

        return DAGValue(
            data=input_df,
            format=DAGFormat.SPARK,
            metadata={"seeded_tiles": True},
        )


class SparkWriteNode(DAGNode):
    def __init__(
        self,
        name: str,
        feature_view: Union[BatchFeatureView, StreamFeatureView],
        inputs=None,
    ):
        super().__init__(name, inputs=inputs)
        self.feature_view = feature_view

    def execute(self, context: ExecutionContext) -> DAGValue:
        from feast.aggregation.tiling.metadata import view_seeds_online_tiles

        spark_df: DataFrame = self.get_single_input_value(context).data
        serialized_artifacts = SerializedArtifacts.serialize(
            feature_view=self.feature_view, repo_config=context.repo_config
        )

        # A tiled online view already seeded IR tiles (SparkTileSeedNode), so
        # skip the ordinary online write of finalized windows.
        write_online = self.feature_view.online and not view_seeds_online_tiles(
            self.feature_view
        )

        # ✅ 1. Write to online store if online enabled
        if write_online:
            spark_df.mapInArrow(
                lambda x: map_in_arrow(x, serialized_artifacts, mode="online"),
                spark_df.schema,
            ).count()

        # ✅ 2. Write to offline store if offline enabled
        if self.feature_view.offline:
            if not isinstance(self.feature_view.batch_source, SparkSource):
                spark_df.mapInArrow(
                    lambda x: map_in_arrow(x, serialized_artifacts, mode="offline"),
                    spark_df.schema,
                ).count()
            # Directly write spark df to spark offline store without using mapInArrow
            else:
                dest_path = self.feature_view.batch_source.path
                file_format = self.feature_view.batch_source.file_format
                if not dest_path or not file_format:
                    raise ValueError(
                        "Destination path and file format must be specified for SparkSource."
                    )
                spark_df.write.format(file_format).mode("append").save(dest_path)

        return DAGValue(
            data=spark_df,
            format=DAGFormat.SPARK,
            metadata={
                "feature_view": self.feature_view.name,
                "write_to_online": write_online,
                "write_to_offline": self.feature_view.offline,
            },
        )


class SparkTransformationNode(DAGNode):
    def __init__(
        self,
        name: str,
        udf: Callable,
        inputs: List[DAGNode],
        udf_string: str = "",
    ):
        super().__init__(name, inputs)
        self.udf = udf
        self.udf_string = udf_string or ""
        self._resolved_udf: Optional[Callable] = None

    def _resolve_udf(self) -> Callable:
        """Prefer source reconstruction over dill callables.

        Dill-deserialized functions that call DataFrame.withColumn / __getitem__
        can segfault (exit 139) on Spark 4.0.1. Re-executing ``udf_string``
        yields a healthy callable. Result is cached for the lifetime of the node.
        """
        if self._resolved_udf is None:
            self._resolved_udf = resolve_udf(
                udf_string=self.udf_string,
                fallback_udf=self.udf,
                preferred_name=self.name,
            )
        return self._resolved_udf

    def execute(self, context: ExecutionContext) -> DAGValue:
        input_values = self.get_input_values(context)
        for val in input_values:
            val.assert_format(DAGFormat.SPARK)

        input_dfs: List[DataFrame] = [val.data for val in input_values]

        transformed_df = self._resolve_udf()(*input_dfs)

        return DAGValue(
            data=transformed_df, format=DAGFormat.SPARK, metadata={"transformed": True}
        )


class SparkValidationNode(DAGNode):
    """
    Spark node for validating feature data against the declared schema.

    Checks that all expected columns are present in the Spark DataFrame,
    validates column types using native Spark types, and checks JSON
    well-formedness for Json columns.
    """

    def __init__(
        self,
        name: str,
        expected_columns: Dict[str, Optional[SparkDataType]],
        json_columns: Optional[Set[str]] = None,
        inputs: Optional[List[DAGNode]] = None,
    ):
        super().__init__(name, inputs=inputs)
        self.expected_columns = expected_columns
        self.json_columns = json_columns or set()

    def execute(self, context: ExecutionContext) -> DAGValue:
        input_value = self.get_single_input_value(context)
        input_value.assert_format(DAGFormat.SPARK)
        spark_df: DataFrame = input_value.data

        if not self.expected_columns:
            context.node_outputs[self.name] = input_value
            return input_value

        self._validate_schema(spark_df)

        logger.debug("[Validation: %s] Schema validation passed.", self.name)
        context.node_outputs[self.name] = input_value
        return input_value

    def _validate_schema(self, spark_df: DataFrame):
        """Validate the Spark DataFrame against the expected schema.

        Checks for missing columns, type mismatches using native Spark types,
        and JSON well-formedness for declared Json columns.
        """
        actual_columns = set(spark_df.columns)
        expected_names = set(self.expected_columns.keys())

        missing = expected_names - actual_columns
        if missing:
            raise ValueError(
                f"[Validation: {self.name}] Missing expected columns: {missing}. "
                f"Actual columns: {sorted(actual_columns)}"
            )

        # Type validation using native Spark types
        schema = spark_df.schema
        for col_name, expected_type in self.expected_columns.items():
            if expected_type is None:
                continue
            try:
                actual_field = schema[col_name]
            except (KeyError, IndexError):
                continue
            actual_type = actual_field.dataType
            if not _spark_types_compatible(expected_type, actual_type):
                logger.warning(
                    "[Validation: %s] Column '%s' type mismatch: expected %s, got %s",
                    self.name,
                    col_name,
                    expected_type.simpleString(),
                    actual_type.simpleString(),
                )

        # Validate JSON well-formedness for declared Json columns
        if self.json_columns:
            sample_rows = spark_df.limit(1000).collect()
            for col_name in self.json_columns:
                if col_name not in actual_columns:
                    continue

                invalid_count = 0
                first_error = None
                first_error_row = None

                for i, row in enumerate(sample_rows):
                    value = row[col_name]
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
                        f"[Validation: {self.name}] Column '{col_name}' declared as "
                        f"Json contains {invalid_count} invalid JSON value(s) in "
                        f"sampled rows. First error at row {first_error_row}: "
                        f"{first_error}"
                    )
