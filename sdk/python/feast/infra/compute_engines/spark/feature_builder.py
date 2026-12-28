import logging
from typing import Union

from pyspark.sql import SparkSession

from feast.infra.common.materialization_job import MaterializationTask
from feast.infra.common.retrieval_task import HistoricalRetrievalTask
from feast.infra.compute_engines.feature_builder import FeatureBuilder
from feast.infra.compute_engines.spark.nodes import (
    SparkAggregationNode,
    SparkDedupNode,
    SparkFilterNode,
    SparkJoinNode,
    SparkReadNode,
    SparkTileSeedNode,
    SparkTransformationNode,
    SparkValidationNode,
    SparkWriteNode,
    from_feast_to_spark_type,
)
from feast.infra.registry.base_registry import BaseRegistry
from feast.types import PrimitiveFeastType

logger = logging.getLogger(__name__)


class SparkFeatureBuilder(FeatureBuilder):
    supports_online_tile_seeding = True

    def __init__(
        self,
        registry: BaseRegistry,
        spark_session: SparkSession,
        task: Union[MaterializationTask, HistoricalRetrievalTask],
    ):
        super().__init__(registry, task.feature_view, task)
        self.spark_session = spark_session

    def build_source_node(self, view):
        start_time = self._tiling_source_start(view, self.task.start_time)
        end_time = self.task.end_time
        source = view.batch_source
        column_info = self.get_column_info(view)
        node = SparkReadNode(
            f"{view.name}:source",
            source,
            column_info,
            self.spark_session,
            start_time,
            end_time,
            allow_pull_latest=self._can_pull_latest(view),
        )
        self.nodes.append(node)
        return node

    def build_aggregation_node(self, view, input_node):
        agg_specs = view.aggregations
        group_by_keys = view.entities
        timestamp_col = view.batch_source.timestamp_field

        # Check if tiling is enabled for this view
        enable_tiling = getattr(view, "enable_tiling", False)
        hop_size = getattr(view, "tiling_hop_size", None)

        node = SparkAggregationNode(
            f"{view.name}:agg",
            agg_specs,
            group_by_keys,
            timestamp_col,
            self.spark_session,
            inputs=[input_node],
            enable_tiling=enable_tiling,
            hop_size=hop_size,
        )
        self.nodes.append(node)
        return node

    def build_join_node(self, view, input_nodes):
        column_info = self.get_column_info(view)
        node = SparkJoinNode(
            name=f"{view.name}:join",
            column_info=column_info,
            spark_session=self.spark_session,
            inputs=input_nodes,
            how="left",  # You can make this configurable later
        )
        self.nodes.append(node)
        return node

    def build_filter_node(self, view, input_node):
        filter_expr = getattr(view, "filter", None)
        ttl = getattr(view, "ttl", None)
        column_info = self.get_column_info(view)
        node = SparkFilterNode(
            f"{view.name}:filter",
            column_info,
            self.spark_session,
            ttl,
            filter_expr,
            inputs=[input_node],
        )
        self.nodes.append(node)
        return node

    def build_dedup_node(self, view, input_node):
        column_info = self.get_column_info(view)
        node = SparkDedupNode(
            f"{view.name}:dedup",
            column_info,
            self.spark_session,
            inputs=[input_node],
            keep=self._dedup_keep(view),
        )
        self.nodes.append(node)
        return node

    def build_transformation_node(self, view, input_nodes):
        udf_name = view.feature_transformation.name
        udf = view.feature_transformation.udf
        udf_string = getattr(view.feature_transformation, "udf_string", "") or ""
        node = SparkTransformationNode(
            udf_name, udf, inputs=input_nodes, udf_string=udf_string
        )
        self.nodes.append(node)
        return node

    def build_tile_seed_node(self, view, input_node):
        end_time = self.task.end_time
        node = SparkTileSeedNode(
            f"{view.name}:seed_tiles",
            view,
            group_by_keys=view.entities,
            timestamp_col=view.batch_source.timestamp_field,
            batch_end_ms=int(end_time.timestamp() * 1000)
            if end_time is not None
            else None,
            inputs=[input_node],
        )
        self.nodes.append(node)
        return node

    def build_output_nodes(self, view, input_node):
        node = SparkWriteNode(
            f"{view.name}:output", self.dag_root.view, inputs=[input_node]
        )
        self.nodes.append(node)
        return node

    def build_validation_node(self, view, input_node):
        expected_columns = {}
        json_columns: set = set()
        if hasattr(view, "features"):
            for feature in view.features:
                spark_type = from_feast_to_spark_type(feature.dtype)
                if spark_type is None:
                    logger.debug(
                        "Could not resolve Spark type for feature '%s' "
                        "(dtype=%s), skipping type check for this column.",
                        feature.name,
                        feature.dtype,
                    )
                expected_columns[feature.name] = spark_type
                if (
                    isinstance(feature.dtype, PrimitiveFeastType)
                    and feature.dtype.name == "JSON"
                ):
                    json_columns.add(feature.name)

        node = SparkValidationNode(
            f"{view.name}:validate",
            expected_columns=expected_columns,
            json_columns=json_columns,
            inputs=[input_node],
        )
        self.nodes.append(node)
        return node
