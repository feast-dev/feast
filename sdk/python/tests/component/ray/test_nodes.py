import os
from datetime import datetime, timedelta
from unittest.mock import patch

import pandas as pd
import pytest
import ray

from feast import Entity, FeatureView, Field, FileSource, RepoConfig
from feast.aggregation import Aggregation
from feast.aggregation.tiling.orchestrator import tile_and_window
from feast.infra.compute_engines.dag.context import ColumnInfo
from feast.infra.compute_engines.dag.model import DAGFormat
from feast.infra.compute_engines.dag.node import DAGNode
from feast.infra.compute_engines.dag.value import DAGValue
from feast.infra.compute_engines.ray.config import RayComputeEngineConfig
from feast.infra.compute_engines.ray.nodes import (
    RayAggregationNode,
    RayDedupNode,
    RayFilterNode,
    RayJoinNode,
    RayReadNode,
    RayTransformationNode,
    RayWriteNode,
)
from feast.infra.online_stores.sqlite import SqliteOnlineStoreConfig
from feast.infra.ray_initializer import (
    RayConfigManager,
    RayExecutionMode,
    ensure_ray_initialized,
    get_ray_wrapper,
)
from feast.types import Float32


class DummyInputNode(DAGNode):
    def __init__(self, name, output):
        super().__init__(name)
        self._output = output

    def execute(self, context):
        return self._output


class DummyFeatureView:
    name = "dummy"
    online = False
    offline = False


class DummySource:
    pass


class DummyRetrievalJob:
    def __init__(self, ray_dataset):
        self._ray_dataset = ray_dataset

    def to_ray_dataset(self):
        return self._ray_dataset


@pytest.fixture(scope="session")
def ray_session():
    """Initialize Ray session for testing."""
    if not ray.is_initialized():
        ray.init(num_cpus=2, ignore_reinit_error=True, include_dashboard=False)
    yield ray
    ray.shutdown()


@pytest.fixture
def ray_config():
    """Create Ray compute engine configuration for testing."""
    return RayComputeEngineConfig(
        type="ray.engine",
        max_workers=2,
        enable_optimization=True,
        broadcast_join_threshold_mb=50,
        target_partition_size_mb=32,
    )


@pytest.fixture
def mock_context():
    class DummyOfflineStore:
        def offline_write_batch(self, *args, **kwargs):
            pass

    class DummyContext:
        def __init__(self):
            self.registry = None
            self.store = None
            self.project = "test_project"
            self.entity_data = None
            self.config = None
            self.node_outputs = {}
            self.offline_store = DummyOfflineStore()

    return DummyContext()


@pytest.fixture
def sample_data():
    """Create sample data for testing."""
    return pd.DataFrame(
        [
            {
                "driver_id": 1001,
                "event_timestamp": datetime.now() - timedelta(hours=1),
                "created": datetime.now() - timedelta(hours=2),
                "conv_rate": 0.8,
                "acc_rate": 0.5,
                "avg_daily_trips": 15,
            },
            {
                "driver_id": 1002,
                "event_timestamp": datetime.now() - timedelta(hours=2),
                "created": datetime.now() - timedelta(hours=3),
                "conv_rate": 0.7,
                "acc_rate": 0.4,
                "avg_daily_trips": 12,
            },
            {
                "driver_id": 1001,
                "event_timestamp": datetime.now() - timedelta(hours=3),
                "created": datetime.now() - timedelta(hours=4),
                "conv_rate": 0.75,
                "acc_rate": 0.9,
                "avg_daily_trips": 14,
            },
        ]
    )


@pytest.fixture
def column_info():
    """Create a sample ColumnInfo for testing Ray nodes."""
    return ColumnInfo(
        join_keys=["driver_id"],
        feature_cols=["conv_rate", "acc_rate", "avg_daily_trips"],
        ts_col="event_timestamp",
        created_ts_col="created",
        field_mapping=None,
    )


def test_ray_read_node(ray_session, ray_config, mock_context, sample_data, column_info):
    """Test RayReadNode functionality."""
    ray_dataset = ray.data.from_pandas(sample_data)
    mock_source = DummySource()
    node = RayReadNode(
        name="read",
        source=mock_source,
        column_info=column_info,
        config=ray_config,
    )
    mock_context.registry = None
    mock_context.store = None
    mock_context.offline_store = None
    mock_retrieval_job = DummyRetrievalJob(ray_dataset)
    import feast.infra.compute_engines.ray.nodes as ray_nodes

    ray_nodes.create_offline_store_retrieval_job = lambda **kwargs: mock_retrieval_job
    result = node.execute(mock_context)
    assert isinstance(result, DAGValue)
    assert result.format == DAGFormat.RAY
    result_df = result.data.to_pandas()
    assert len(result_df) == 3
    assert "driver_id" in result_df.columns
    assert "conv_rate" in result_df.columns


def test_ray_aggregation_node(
    ray_session, ray_config, mock_context, sample_data, column_info
):
    """Test RayAggregationNode functionality."""
    ray_dataset = ray.data.from_pandas(sample_data)
    input_value = DAGValue(data=ray_dataset, format=DAGFormat.RAY)
    dummy_node = DummyInputNode("input_node", input_value)
    node = RayAggregationNode(
        name="aggregation",
        aggregations=[
            Aggregation(column="conv_rate", function="sum"),
            Aggregation(column="acc_rate", function="avg"),
        ],
        group_by_keys=["driver_id"],
        timestamp_col="event_timestamp",
        config=ray_config,
    )
    node.add_input(dummy_node)
    mock_context.node_outputs = {"input_node": input_value}
    result = node.execute(mock_context)
    assert isinstance(result, DAGValue)
    assert result.format == DAGFormat.RAY
    result_df = result.data.to_pandas()
    assert len(result_df) == 2
    assert "driver_id" in result_df.columns
    assert "sum_conv_rate" in result_df.columns
    assert "avg_acc_rate" in result_df.columns


def test_ray_tiled_aggregation_node_keeps_created_timestamp(
    ray_session, ray_config, mock_context, sample_data
):
    """Tiled aggregation must keep the latest created timestamp per entity."""
    input_value = DAGValue(data=ray.data.from_pandas(sample_data), format=DAGFormat.RAY)
    node = RayAggregationNode(
        name="aggregation",
        aggregations=[
            Aggregation(
                column="conv_rate", function="sum", time_window=timedelta(days=1)
            )
        ],
        group_by_keys=["driver_id"],
        timestamp_col="event_timestamp",
        config=ray_config,
        enable_tiling=True,
        hop_size=timedelta(hours=1),
        created_timestamp_col="created",
    )
    node.add_input(DummyInputNode("input_node", input_value))
    mock_context.node_outputs = {"input_node": input_value}

    result_df = node.execute(mock_context).data.to_pandas()

    # Tiling is distributed per entity via groupby().map_groups(), which returns
    # Arrow-backed dtypes; normalize to numpy before comparing values.
    result_created = (
        result_df.assign(driver_id=result_df["driver_id"].astype("int64"))
        .set_index("driver_id")["created"]
        .astype("datetime64[ns]")
        .sort_index()
    )
    expected = (
        sample_data.groupby("driver_id")["created"]
        .max()
        .astype("datetime64[ns]")
        .sort_index()
    )
    expected.index = expected.index.astype("int64")
    pd.testing.assert_series_equal(result_created, expected, check_names=False)


def test_ray_tiled_aggregation_distributes_per_entity(
    ray_session, ray_config, mock_context
):
    """Distributed map_groups must compute each entity's window independently."""
    now = datetime.now()
    data = pd.DataFrame(
        [
            {
                "driver_id": 1,
                "event_timestamp": now - timedelta(minutes=10),
                "conv_rate": 1.0,
            },
            {
                "driver_id": 1,
                "event_timestamp": now - timedelta(minutes=20),
                "conv_rate": 2.0,
            },
            {
                "driver_id": 2,
                "event_timestamp": now - timedelta(minutes=5),
                "conv_rate": 10.0,
            },
            {
                "driver_id": 3,
                "event_timestamp": now - timedelta(minutes=30),
                "conv_rate": 7.0,
            },
        ]
    )
    input_value = DAGValue(data=ray.data.from_pandas(data), format=DAGFormat.RAY)
    node = RayAggregationNode(
        name="aggregation",
        aggregations=[
            Aggregation(
                column="conv_rate", function="sum", time_window=timedelta(days=1)
            )
        ],
        group_by_keys=["driver_id"],
        timestamp_col="event_timestamp",
        config=ray_config,
        enable_tiling=True,
        hop_size=timedelta(hours=1),
    )
    node.add_input(DummyInputNode("input_node", input_value))
    mock_context.node_outputs = {"input_node": input_value}

    result_df = node.execute(mock_context).data.to_pandas()
    sums = {
        int(row.driver_id): round(float(row.sum_conv_rate_86400s), 6)
        for row in result_df.itertuples()
    }
    # The 1-day window covers all of each entity's events; entities stay separate.
    assert sums == {1: 3.0, 2: 10.0, 3: 7.0}


def test_ray_tiled_aggregation_inactive_entity_matches_whole_frame(
    ray_session, ray_config, mock_context
):
    """Distributing per entity must match a single whole-frame pass.

    An entity inactive longer than the window must tile to the same final hop
    as every other entity (the global cutoff), so its window has correctly
    decayed to 0 instead of dedup keeping a stale, older window. This is the
    scenario that requires sharing the global hop range across entity groups.
    """
    now = datetime(2026, 1, 1, 12, 0, 0)
    window = timedelta(hours=1)
    hop = timedelta(minutes=10)
    feature_col = "sum_conv_rate_3600s"
    data = pd.DataFrame(
        [
            # Entity 1: active within the window at the global cutoff.
            {
                "driver_id": 1,
                "event_timestamp": now - timedelta(minutes=5),
                "conv_rate": 3.0,
            },
            {
                "driver_id": 1,
                "event_timestamp": now - timedelta(minutes=50),
                "conv_rate": 4.0,
            },
            # Entity 2: last seen 3h ago, far longer than the 1h window.
            {
                "driver_id": 2,
                "event_timestamp": now - timedelta(hours=3),
                "conv_rate": 9.0,
            },
        ]
    )

    agg = Aggregation(column="conv_rate", function="sum", time_window=window)

    def _by_entity(df: pd.DataFrame) -> dict:
        out = {}
        for row in df.itertuples():
            out[int(row.driver_id)] = (
                round(float(getattr(row, feature_col)), 6),
                pd.Timestamp(row.event_timestamp).tz_localize(None),
            )
        return out

    # Reference: tile the whole frame in one pass (its own min/max already spans
    # every entity, so no explicit hop_range is needed).
    reference = _by_entity(
        tile_and_window(
            data.copy(),
            aggregations=[agg],
            group_by_keys=["driver_id"],
            timestamp_col="event_timestamp",
            created_timestamp_col=None,
            hop_size=hop,
        )
    )

    input_value = DAGValue(data=ray.data.from_pandas(data), format=DAGFormat.RAY)
    node = RayAggregationNode(
        name="aggregation",
        aggregations=[agg],
        group_by_keys=["driver_id"],
        timestamp_col="event_timestamp",
        config=ray_config,
        enable_tiling=True,
        hop_size=hop,
    )
    node.add_input(DummyInputNode("input_node", input_value))
    mock_context.node_outputs = {"input_node": input_value}

    distributed_df = node.execute(mock_context).data.to_pandas()
    distributed_df["driver_id"] = distributed_df["driver_id"].astype("int64")
    distributed = _by_entity(distributed_df)

    # Distributed per-entity output matches the whole-frame path in both the
    # windowed values and their timestamps.
    assert distributed == reference
    # The inactive entity's window has decayed to 0 at the global cutoff.
    assert reference[2][0] == 0.0


def test_ray_tiled_aggregation_ignores_null_key_rows_for_hop_range(
    ray_session, ray_config, mock_context
):
    """A null-key row must not advance the shared cutoff for valid entities.

    Whole-frame tiling's pandas groupby drops rows with a null grouping key
    before deriving the final hop. The distributed path must take its global hop
    range over the same eligible rows; otherwise a later null-key event advances
    every valid entity's cutoff and expires values the whole-frame path keeps.
    """
    now = datetime(2026, 1, 1, 12, 0, 0)
    window = timedelta(hours=1)
    hop = timedelta(minutes=10)
    feature_col = "sum_conv_rate_3600s"
    data = pd.DataFrame(
        [
            # Valid entity: single in-window event.
            {
                "driver_id": 1.0,
                "event_timestamp": now - timedelta(minutes=5),
                "conv_rate": 5.0,
            },
            # Null-key event 2h in the future: dropped by whole-frame groupby, so
            # it must not push the shared cutoff past entity 1's window.
            {
                "driver_id": None,
                "event_timestamp": now + timedelta(hours=2),
                "conv_rate": 100.0,
            },
        ]
    )

    agg = Aggregation(column="conv_rate", function="sum", time_window=window)

    def _by_entity(df: pd.DataFrame) -> dict:
        out = {}
        for row in df.itertuples():
            out[int(row.driver_id)] = (
                round(float(getattr(row, feature_col)), 6),
                pd.Timestamp(row.event_timestamp).tz_localize(None),
            )
        return out

    # Reference: the whole-frame pass drops the null-key row before deriving the
    # hop range, so entity 1 keeps its in-window value.
    reference = _by_entity(
        tile_and_window(
            data.copy(),
            aggregations=[agg],
            group_by_keys=["driver_id"],
            timestamp_col="event_timestamp",
            created_timestamp_col=None,
            hop_size=hop,
        )
    )

    input_value = DAGValue(data=ray.data.from_pandas(data), format=DAGFormat.RAY)
    node = RayAggregationNode(
        name="aggregation",
        aggregations=[agg],
        group_by_keys=["driver_id"],
        timestamp_col="event_timestamp",
        config=ray_config,
        enable_tiling=True,
        hop_size=hop,
    )
    node.add_input(DummyInputNode("input_node", input_value))
    mock_context.node_outputs = {"input_node": input_value}

    distributed_df = node.execute(mock_context).data.to_pandas()
    distributed_df = distributed_df[distributed_df["driver_id"].notna()]
    distributed_df["driver_id"] = distributed_df["driver_id"].astype("int64")
    distributed = _by_entity(distributed_df)

    # Entity 1's value is preserved (the future null-key event did not advance
    # its cutoff), matching the whole-frame reference.
    assert distributed == reference
    assert reference[1][0] == 5.0


def test_ray_join_node(ray_session, ray_config, mock_context, sample_data, column_info):
    """Test RayJoinNode functionality."""
    entity_data = pd.DataFrame(
        [
            {"driver_id": 1001, "event_timestamp": datetime.now()},
            {"driver_id": 1002, "event_timestamp": datetime.now()},
        ]
    )
    feature_dataset = ray.data.from_pandas(sample_data)
    feature_value = DAGValue(data=feature_dataset, format=DAGFormat.RAY)
    dummy_node = DummyInputNode("feature_node", feature_value)
    node = RayJoinNode(
        name="join",
        column_info=column_info,
        config=ray_config,
    )
    node.add_input(dummy_node)
    mock_context.node_outputs = {"feature_node": feature_value}
    mock_context.entity_df = entity_data
    result = node.execute(mock_context)
    assert isinstance(result, DAGValue)
    assert result.format == DAGFormat.RAY
    result_df = result.data.to_pandas()
    assert len(result_df) >= 2
    assert "driver_id" in result_df.columns


def test_ray_transformation_node(
    ray_session, ray_config, mock_context, sample_data, column_info
):
    """Test RayTransformationNode functionality."""
    ray_dataset = ray.data.from_pandas(sample_data)

    def transform_feature(df: pd.DataFrame) -> pd.DataFrame:
        df["conv_rate_doubled"] = df["conv_rate"] * 2
        return df

    input_value = DAGValue(data=ray_dataset, format=DAGFormat.RAY)
    dummy_node = DummyInputNode("input_node", input_value)
    node = RayTransformationNode(
        name="transformation",
        transformation=transform_feature,
        config=ray_config,
    )
    node.add_input(dummy_node)
    mock_context.node_outputs = {"input_node": input_value}
    result = node.execute(mock_context)
    assert isinstance(result, DAGValue)
    assert result.format == DAGFormat.RAY
    result_df = result.data.to_pandas()
    assert len(result_df) == 3
    assert "conv_rate_doubled" in result_df.columns
    assert (
        result_df["conv_rate_doubled"].iloc[0] == sample_data["conv_rate"].iloc[0] * 2
    )


def test_ray_filter_node(
    ray_session, ray_config, mock_context, sample_data, column_info
):
    """Test RayFilterNode functionality."""
    ray_dataset = ray.data.from_pandas(sample_data)
    input_value = DAGValue(data=ray_dataset, format=DAGFormat.RAY)
    dummy_node = DummyInputNode("input_node", input_value)
    node = RayFilterNode(
        name="filter",
        column_info=column_info,
        config=ray_config,
        ttl=timedelta(hours=2),
        filter_condition=None,
    )
    node.add_input(dummy_node)
    mock_context.node_outputs = {"input_node": input_value}
    result = node.execute(mock_context)
    assert isinstance(result, DAGValue)
    assert result.format == DAGFormat.RAY
    result_df = result.data.to_pandas()
    assert len(result_df) <= 3
    assert "event_timestamp" in result_df.columns


def test_ray_dedup_node(
    ray_session, ray_config, mock_context, sample_data, column_info
):
    """Test RayDedupNode functionality."""
    duplicated_data = pd.concat([sample_data, sample_data.iloc[:1]], ignore_index=True)
    ray_dataset = ray.data.from_pandas(duplicated_data)
    input_value = DAGValue(data=ray_dataset, format=DAGFormat.RAY)
    dummy_node = DummyInputNode("input_node", input_value)
    node = RayDedupNode(
        name="dedup",
        column_info=column_info,
        config=ray_config,
    )
    node.add_input(dummy_node)
    mock_context.node_outputs = {"input_node": input_value}
    result = node.execute(mock_context)
    assert isinstance(result, DAGValue)
    assert result.format == DAGFormat.RAY
    result_df = result.data.to_pandas()
    assert len(result_df) == 2  # Should remove the duplicate row
    assert "driver_id" in result_df.columns


def test_ray_dedup_node_materialization_within_block(
    ray_session, ray_config, mock_context, column_info
):
    """Materialization path: within-block duplicates are removed and the row
    with the latest event_timestamp is kept.

    is_materialization=True uses per-block map_batches (streaming-safe).
    No ds.schema() call should be triggered.
    """
    now = datetime.now()
    older_ts = now - timedelta(hours=3)
    newer_ts = now - timedelta(hours=1)

    block = pd.DataFrame(
        [
            {
                "driver_id": 1001,
                "event_timestamp": older_ts,
                "conv_rate": 0.5,
            },
            {
                "driver_id": 1001,
                "event_timestamp": newer_ts,
                "conv_rate": 0.8,
            },
            {
                "driver_id": 1002,
                "event_timestamp": now - timedelta(hours=2),
                "conv_rate": 0.7,
            },
        ]
    )

    ray_dataset = ray.data.from_pandas(block)
    input_value = DAGValue(data=ray_dataset, format=DAGFormat.RAY)
    dummy_node = DummyInputNode("input_node", input_value)
    node = RayDedupNode(
        name="dedup",
        column_info=column_info,
        config=ray_config,
        is_materialization=True,
    )
    node.add_input(dummy_node)
    mock_context.node_outputs = {"input_node": input_value}

    result = node.execute(mock_context)
    result_df = result.data.to_pandas().sort_values("driver_id").reset_index(drop=True)

    assert len(result_df) == 2, "One row per entity should survive within the block"
    driver_1001 = result_df[result_df["driver_id"] == 1001].iloc[0]
    assert driver_1001["event_timestamp"] == newer_ts, (
        "Latest timestamp should be kept for driver 1001"
    )


def test_ray_dedup_node_materialization_keeps_newest_rows_per_entity(
    ray_session, ray_config, mock_context, column_info
):
    """Sequence-mode materialization keeps the newest `keep` rows per entity."""
    now = datetime.now()
    block = pd.DataFrame(
        {
            "driver_id": [1001, 1001, 1001, 1002],
            "event_timestamp": [
                now - timedelta(hours=3),
                now - timedelta(hours=2),
                now - timedelta(hours=1),
                now,
            ],
            "conv_rate": [0.1, 0.2, 0.3, 0.4],
        }
    )

    input_value = DAGValue(data=ray.data.from_pandas(block), format=DAGFormat.RAY)
    dummy_node = DummyInputNode("input_node", input_value)
    node = RayDedupNode(
        name="dedup",
        column_info=column_info,
        config=ray_config,
        is_materialization=True,
        keep=2,
    )
    node.add_input(dummy_node)
    mock_context.node_outputs = {"input_node": input_value}

    result_df = node.execute(mock_context).data.to_pandas()

    assert sorted(result_df["conv_rate"].tolist()) == [0.2, 0.3, 0.4]


def test_ray_dedup_node_materialization_cross_block_duplicates_survive(
    ray_session, ray_config, mock_context, column_info
):
    """Materialization path: the same entity in two *different* blocks both
    survive — cross-block dedup is delegated to the online-store UPSERT.

    This validates the per-block (streaming-safe) semantics: a global shuffle
    is intentionally avoided so that slow upstream actors (EasyOCR, CLIP, etc.)
    do not need to finish all blocks before writes begin.
    """
    now = datetime.now()
    block_a = pd.DataFrame(
        [
            {
                "driver_id": 1001,
                "event_timestamp": now - timedelta(hours=3),
                "conv_rate": 0.5,
            }
        ]
    )
    block_b = pd.DataFrame(
        [
            {
                "driver_id": 1001,
                "event_timestamp": now - timedelta(hours=1),
                "conv_rate": 0.8,
            }
        ]
    )

    # Force two separate Ray blocks by passing a list of DataFrames.
    ray_dataset = ray.data.from_pandas([block_a, block_b])
    input_value = DAGValue(data=ray_dataset, format=DAGFormat.RAY)
    dummy_node = DummyInputNode("input_node", input_value)
    node = RayDedupNode(
        name="dedup",
        column_info=column_info,
        config=ray_config,
        is_materialization=True,
    )
    node.add_input(dummy_node)
    mock_context.node_outputs = {"input_node": input_value}

    result = node.execute(mock_context)
    result_df = result.data.to_pandas()

    assert len(result_df) == 2, (
        "Both blocks should each contribute one row; "
        "cross-block dedup is the online store's responsibility"
    )


def test_ray_dedup_node_materialization_no_join_keys(
    ray_session, ray_config, mock_context, sample_data
):
    """Materialization path: when no join keys are present all rows pass through
    unchanged (there is nothing to deduplicate on).
    """
    empty_column_info = ColumnInfo(
        join_keys=[],
        feature_cols=["conv_rate", "acc_rate", "avg_daily_trips"],
        ts_col="event_timestamp",
        created_ts_col="created",
        field_mapping=None,
    )
    ray_dataset = ray.data.from_pandas(sample_data)
    input_value = DAGValue(data=ray_dataset, format=DAGFormat.RAY)
    dummy_node = DummyInputNode("input_node", input_value)
    node = RayDedupNode(
        name="dedup",
        column_info=empty_column_info,
        config=ray_config,
        is_materialization=True,
    )
    node.add_input(dummy_node)
    mock_context.node_outputs = {"input_node": input_value}

    result = node.execute(mock_context)
    result_df = result.data.to_pandas()

    assert len(result_df) == len(sample_data), (
        "All rows should survive when there are no join keys to deduplicate on"
    )


def test_ray_write_node_raises_when_online_write_fails(
    ray_session, mock_context, sample_data, tmp_path
):
    """A failed online store write must fail the write node, not be swallowed."""
    driver = Entity(name="driver", join_keys=["driver_id"])
    feature_view = FeatureView(
        name="driver_stats",
        entities=[driver],
        schema=[Field(name="conv_rate", dtype=Float32)],
        source=FileSource(
            path=str(tmp_path / "source.parquet"), timestamp_field="event_timestamp"
        ),
        online=True,
        offline=False,
    )
    # The online table was never created, so every write raises "no such table".
    mock_context.repo_config = RepoConfig(
        project="test_project",
        registry=str(tmp_path / "registry.db"),
        provider="local",
        entity_key_serialization_version=3,
        online_store=SqliteOnlineStoreConfig(path=str(tmp_path / "online.db")),
    )
    input_value = DAGValue(data=ray.data.from_pandas(sample_data), format=DAGFormat.RAY)
    node = RayWriteNode(name="write", feature_view=feature_view)
    node.add_input(DummyInputNode("input_node", input_value))
    mock_context.node_outputs = {"input_node": input_value}

    with pytest.raises(Exception, match="no such table"):
        node.execute(mock_context)


def test_ray_config_validation():
    """Test Ray configuration validation."""
    # Test valid configuration
    config = RayComputeEngineConfig(
        type="ray.engine",
        max_workers=4,
        enable_optimization=True,
        broadcast_join_threshold_mb=100,
        target_partition_size_mb=64,
        window_size_for_joins="30min",
    )

    assert config.type == "ray.engine"
    assert config.max_workers == 4
    assert config.window_size_timedelta == timedelta(minutes=30)

    # Test window size parsing
    config_hours = RayComputeEngineConfig(window_size_for_joins="2H")
    assert config_hours.window_size_timedelta == timedelta(hours=2)

    config_seconds = RayComputeEngineConfig(window_size_for_joins="30s")
    assert config_seconds.window_size_timedelta == timedelta(seconds=30)

    # Test invalid window size defaults to 1 hour
    config_invalid = RayComputeEngineConfig(window_size_for_joins="invalid")
    assert config_invalid.window_size_timedelta == timedelta(hours=1)


def test_ray_initialization_and_kuberay_modes():
    """
    Comprehensive test for Ray initialization modes and KubeRay configuration.

    Tests: Mode detection (LOCAL/REMOTE/KUBERAY), config parsing, defaults,
    environment variables, mode precedence, and Ray wrapper instantiation.
    """
    # Test LOCAL mode (default)
    config_local = RayComputeEngineConfig()
    assert (
        RayConfigManager(config_local).determine_execution_mode()
        == RayExecutionMode.LOCAL
    )

    # Test REMOTE mode
    config_remote = RayComputeEngineConfig(ray_address="ray://localhost:10001")
    manager_remote = RayConfigManager(config_remote)
    assert manager_remote.determine_execution_mode() == RayExecutionMode.REMOTE
    # Test execution mode caching
    assert manager_remote.determine_execution_mode() == RayExecutionMode.REMOTE

    # Test KUBERAY mode with full config
    config_kuberay = RayComputeEngineConfig(
        use_kuberay=True,
        kuberay_conf={
            "cluster_name": "feast-cluster",
            "namespace": "feast-system",
            "auth_token": "test-token",
            "auth_server": "https://api.example.com",
            "skip_tls": True,
        },
    )
    manager_kuberay = RayConfigManager(config_kuberay)
    assert manager_kuberay.determine_execution_mode() == RayExecutionMode.KUBERAY
    kuberay_config = manager_kuberay.get_kuberay_config()
    assert kuberay_config["cluster_name"] == "feast-cluster"
    assert kuberay_config["namespace"] == "feast-system"
    assert kuberay_config["auth_token"] == "test-token"
    assert kuberay_config["skip_tls"] is True

    # Test KubeRay defaults
    config_defaults = RayComputeEngineConfig(
        use_kuberay=True, kuberay_conf={"cluster_name": "test-cluster"}
    )
    defaults_config = RayConfigManager(config_defaults).get_kuberay_config()
    assert defaults_config["namespace"] == "default"
    assert defaults_config["skip_tls"] is False

    # Test mode precedence - KUBERAY overrides REMOTE
    config_precedence = RayComputeEngineConfig(
        ray_address="ray://localhost:10001",
        use_kuberay=True,
        kuberay_conf={"cluster_name": "test-cluster"},
    )
    assert (
        RayConfigManager(config_precedence).determine_execution_mode()
        == RayExecutionMode.KUBERAY
    )

    # Test environment variable support
    with patch.dict(
        os.environ,
        {
            "FEAST_RAY_CLUSTER_NAME": "env-cluster",
            "FEAST_RAY_NAMESPACE": "env-namespace",
            "FEAST_RAY_AUTH_TOKEN": "env-token",
        },
    ):
        env_config = RayConfigManager(
            RayComputeEngineConfig(use_kuberay=True, kuberay_conf={})
        ).get_kuberay_config()
        assert env_config["cluster_name"] == "env-cluster"
        assert env_config["namespace"] == "env-namespace"
        assert env_config["auth_token"] == "env-token"

    # Test Ray wrapper instantiation
    from feast.infra.ray_initializer import StandardRayWrapper

    wrapper = get_ray_wrapper()
    assert isinstance(wrapper, StandardRayWrapper)

    config_custom = RayComputeEngineConfig(
        enable_ray_logging=True,
        max_workers=4,
        broadcast_join_threshold_mb=200,
        ray_conf={"num_cpus": 4},
    )
    assert config_custom.enable_ray_logging is True
    assert config_custom.max_workers == 4
    assert config_custom.broadcast_join_threshold_mb == 200
    assert config_custom.ray_conf["num_cpus"] == 4

    with patch("feast.infra.ray_initializer.ray") as mock_ray:
        mock_ray.is_initialized.return_value = True
        ensure_ray_initialized(config_local)
        mock_ray.init.assert_not_called()
