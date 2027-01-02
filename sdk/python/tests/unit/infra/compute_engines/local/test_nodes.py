from datetime import timedelta
from unittest.mock import MagicMock

import pandas as pd
import pyarrow as pa
import pytest

from feast.infra.compute_engines.backends.pandas_backend import PandasBackend
from feast.infra.compute_engines.dag.context import ColumnInfo, ExecutionContext
from feast.infra.compute_engines.local.arrow_table_value import ArrowTableValue
from feast.infra.compute_engines.local.nodes import (
    LocalAggregationNode,
    LocalDedupNode,
    LocalFilterNode,
    LocalJoinNode,
    LocalOutputNode,
    LocalSourceReadNode,
    LocalTransformationNode,
)
from feast.infra.compute_engines.utils import ENTITY_TS_ALIAS
from feast.online_config import OnlineConfig
from feast.repo_config import MaterializationConfig

backend = PandasBackend()
now = pd.Timestamp.utcnow()

sample_df = pd.DataFrame(
    {
        "entity_id": [1, 1, 2, 2],
        "value": [10, 20, 30, 40],
        "event_timestamp": [
            now,
            now - timedelta(minutes=1),
            now,
            now - timedelta(minutes=5),
        ],
    }
)

entity_df = pd.DataFrame({"entity_id": [1, 2], "event_timestamp": [now, now]})


def create_context(node_outputs):
    # Setup execution context
    repo_config = MagicMock()
    repo_config.materialization_config = MaterializationConfig()
    return ExecutionContext(
        project="test_proj",
        repo_config=repo_config,
        offline_store=MagicMock(),
        online_store=MagicMock(),
        entity_defs=MagicMock(),
        entity_df=entity_df,
        node_outputs=node_outputs,
    )


def test_local_filter_node():
    context = create_context(
        node_outputs={"source": ArrowTableValue(pa.Table.from_pandas(sample_df))}
    )

    # Create filter node and connect input
    filter_node = LocalFilterNode(
        name="filter",
        backend=backend,
        filter_expr="value > 15",
        column_info=ColumnInfo(
            join_keys=["entity_id"],
            feature_cols=["value"],
            ts_col="event_timestamp",
            created_ts_col=None,
        ),
    )
    filter_node.add_input(MagicMock())
    filter_node.inputs[0].name = "source"

    # Execute and validate
    result = filter_node.execute(context)
    assert isinstance(result, ArrowTableValue)
    assert result.data.num_rows == 3


@pytest.mark.parametrize("backend_name", ["pandas", "polars"])
@pytest.mark.parametrize(
    "ttl, expected_values",
    [(None, [20, 30, 40]), (timedelta(minutes=2), [20, 30])],
)
def test_local_filter_node_point_in_time(backend_name, ttl, expected_values):
    if backend_name == "polars":
        pytest.importorskip("polars")
    from feast.infra.compute_engines.backends.factory import BackendFactory

    # Rows as they look after the join with the entity dataframe: one row is
    # newer than the entity timestamp and one is older than the 2 minute TTL.
    joined_df = pd.DataFrame(
        {
            "entity_id": [1, 1, 2, 2],
            "value": [10, 20, 30, 40],
            "event_timestamp": [
                now + timedelta(minutes=1),
                now - timedelta(minutes=1),
                now,
                now - timedelta(minutes=5),
            ],
            ENTITY_TS_ALIAS: [now] * 4,
        }
    )
    context = create_context(
        node_outputs={"source": ArrowTableValue(pa.Table.from_pandas(joined_df))}
    )

    filter_node = LocalFilterNode(
        name="filter",
        backend=BackendFactory.from_name(backend_name),
        ttl=ttl,
        column_info=ColumnInfo(
            join_keys=["entity_id"],
            feature_cols=["value"],
            ts_col="event_timestamp",
            created_ts_col=None,
        ),
    )
    filter_node.add_input(MagicMock())
    filter_node.inputs[0].name = "source"

    result = filter_node.execute(context)
    assert isinstance(result, ArrowTableValue)
    assert set(joined_df.columns) <= set(result.data.column_names)
    assert result.data.column("value").to_pylist() == expected_values


def test_local_aggregation_node():
    context = create_context(
        node_outputs={"source": ArrowTableValue(pa.Table.from_pandas(sample_df))}
    )

    # Create aggregation node and connect input
    agg_ops = {
        "sum_value": ("sum", "value"),
    }
    agg_node = LocalAggregationNode(
        name="agg",
        backend=backend,
        group_keys=["entity_id"],
        agg_ops=agg_ops,
    )
    agg_node.add_input(MagicMock())
    agg_node.inputs[0].name = "source"

    # Execute and validate
    result = agg_node.execute(context)
    assert isinstance(result, ArrowTableValue)
    assert result.data.num_rows == 2
    result_df = result.data.to_pandas()
    assert result_df["sum_value"].iloc[0] == 30
    assert result_df["sum_value"].iloc[1] == 70


def test_local_aggregation_node_polars_backend():
    pytest.importorskip("polars")
    from feast.infra.compute_engines.backends.polars_backend import PolarsBackend

    context = create_context(
        node_outputs={"source": ArrowTableValue(pa.Table.from_pandas(sample_df))}
    )

    agg_ops = {
        "sum_value": ("sum", "value"),
        "unique_value": ("nunique", "value"),
    }
    agg_node = LocalAggregationNode(
        name="agg",
        backend=PolarsBackend(),
        group_keys=["entity_id"],
        agg_ops=agg_ops,
    )
    agg_node.add_input(MagicMock())
    agg_node.inputs[0].name = "source"

    result = agg_node.execute(context)
    assert isinstance(result, ArrowTableValue)
    result_df = result.data.to_pandas().sort_values("entity_id")
    assert result_df["sum_value"].tolist() == [30, 70]
    assert result_df["unique_value"].tolist() == [2, 2]


def test_local_join_node():
    context = create_context(
        node_outputs={"source": ArrowTableValue(pa.Table.from_pandas(sample_df))}
    )

    # Create join node and connect input
    join_node = LocalJoinNode(
        name="join",
        backend=backend,
        column_info=ColumnInfo(
            join_keys=["entity_id"],
            feature_cols=["value"],
            ts_col="event_timestamp",
            created_ts_col=None,
        ),
    )
    join_node.add_input(MagicMock())
    join_node.inputs[0].name = "source"

    # Execute and validate
    result = join_node.execute(context)
    assert isinstance(result, ArrowTableValue)
    assert result.data.num_rows == 4
    result_df = result.data.to_pandas()
    assert all(result_df["entity_id"].isin([1, 2]))
    assert "__entity_event_timestamp" in result_df.columns


@pytest.mark.parametrize("object_backed", [False, True])
@pytest.mark.parametrize("backend_name", ["pandas", "polars"])
def test_local_join_node_infers_entity_timestamp_column(backend_name, object_backed):
    """The entity timestamp column is found by dtype when it has another name."""
    if backend_name == "polars":
        pytest.importorskip("polars")
    from feast.infra.compute_engines.backends.factory import BackendFactory

    context = create_context(
        node_outputs={"source": ArrowTableValue(pa.Table.from_pandas(sample_df))}
    )
    ts = pd.Series([now, now])
    if object_backed:
        # Python datetimes in an object column, which Arrow turns into a
        # timestamp column.
        ts = pd.Series([now.to_pydatetime(), now.to_pydatetime()], dtype=object)
    context.entity_df = pd.DataFrame({"entity_id": [1, 2], "ts": ts})

    join_node = LocalJoinNode(
        name="join",
        backend=BackendFactory.from_name(backend_name),
        column_info=ColumnInfo(
            join_keys=["entity_id"],
            feature_cols=["value"],
            ts_col="event_timestamp",
            created_ts_col=None,
        ),
    )
    join_node.add_input(MagicMock())
    join_node.inputs[0].name = "source"

    result_df = join_node.execute(context).data.to_pandas()
    assert len(result_df) == 4
    assert "ts" not in result_df.columns
    assert (result_df[ENTITY_TS_ALIAS] == now).all()


def test_local_dedup_node():
    # Duplicate rows for each entity with different event and created timestamps
    df = pd.DataFrame(
        {
            "entity_id": [1, 1, 2, 2],
            "value": [100, 200, 300, 400],
            "event_timestamp": [
                now - timedelta(seconds=1),
                now,
                now - timedelta(seconds=1),
                now,
            ],
            "created_ts": [
                now - timedelta(seconds=1),
                now,
                now,
                now - timedelta(seconds=2),
            ],
            "__entity_event_timestamp": [
                now,
                now,
                now - timedelta(seconds=1),
                now - timedelta(seconds=1),
            ],
        }
    )

    # Register DataFrame in context
    table = pa.Table.from_pandas(df)
    context = create_context(node_outputs={"source": ArrowTableValue(table)})
    context.entity_timestamp_col = "event_timestamp"

    # Build node
    node = LocalDedupNode(
        name="dedup",
        backend=backend,
        column_info=ColumnInfo(
            join_keys=["entity_id"],
            feature_cols=["value"],
            ts_col="event_timestamp",
            created_ts_col="created_ts",
        ),
    )
    node.add_input(MagicMock())
    node.inputs[0].name = "source"

    result = node.execute(context)

    # Validate: only latest row per entity remains
    df_result = result.data.to_pandas()
    assert df_result.shape[0] == 2
    assert set(df_result["entity_id"]) == {1, 2}


def test_local_dedup_node_keeps_newest_rows_per_entity():
    """Sequence-mode materialization keeps the newest `keep` rows per entity."""
    df = pd.DataFrame(
        {
            "entity_id": [1, 1, 1, 2],
            "value": [100, 200, 300, 400],
            "event_timestamp": [
                now - timedelta(seconds=2),
                now - timedelta(seconds=1),
                now,
                now,
            ],
        }
    )
    context = create_context(
        node_outputs={"source": ArrowTableValue(pa.Table.from_pandas(df))}
    )
    node = LocalDedupNode(
        name="dedup",
        backend=backend,
        column_info=ColumnInfo(
            join_keys=["entity_id"],
            feature_cols=["value"],
            ts_col="event_timestamp",
            created_ts_col=None,
        ),
        keep=2,
    )
    node.add_input(MagicMock())
    node.inputs[0].name = "source"

    result = node.execute(context).data.to_pandas()

    assert sorted(result["value"]) == [200, 300, 400]


@pytest.mark.parametrize("node_class", [LocalFilterNode, LocalDedupNode])
def test_local_node_keeps_large_integers_with_nulls_exact(node_class):
    """Materialization passes the rows through these nodes. An integer column
    with nulls must not become float64, which rounds values above 2**53."""
    large = 2**53 + 1
    table = pa.table(
        {
            "entity_id": [1, 2],
            "value": pa.array([large, None], pa.int64()),
            "event_timestamp": [now, now],
        }
    )
    context = create_context(node_outputs={"source": ArrowTableValue(table)})
    node = node_class(
        name="node",
        backend=backend,
        column_info=ColumnInfo(
            join_keys=["entity_id"],
            feature_cols=["value"],
            ts_col="event_timestamp",
            created_ts_col=None,
        ),
    )
    node.add_input(MagicMock())
    node.inputs[0].name = "source"

    result = node.execute(context).data.sort_by("entity_id")

    assert result.column("value").type == pa.int64()
    assert result.column("value").to_pylist() == [large, None]


def test_local_dedup_node_with_field_mapping_on_join_key():
    """Regression test for materialization failure when a join key has a field mapping.

    The source-read node renames columns via field_mapping (e.g. ``USERID`` -> ``user_id``)
    before passing the table to downstream nodes. Without mapping ``column_info.join_keys``
    the dedup node would look up the pre-mapping name and raise ``KeyError(['USERID'])``.

    See https://github.com/feast-dev/feast/issues/5942.
    """
    # Simulate a source-read node output: columns already renamed to the mapped names.
    df = pd.DataFrame(
        {
            "user_id": [1, 1, 2],
            "value": [100, 200, 300],
            "event_timestamp": [
                now - timedelta(seconds=1),
                now,
                now,
            ],
        }
    )

    context = create_context(
        node_outputs={"source": ArrowTableValue(pa.Table.from_pandas(df))}
    )

    node = LocalDedupNode(
        name="dedup",
        backend=backend,
        column_info=ColumnInfo(
            # The raw join key matches the source column name; field_mapping maps
            # it to the user-facing name that the source-read node has already
            # renamed the column to.
            join_keys=["USERID"],
            feature_cols=["value"],
            ts_col="EVENT_TIMESTAMP",
            created_ts_col=None,
            field_mapping={"USERID": "user_id", "EVENT_TIMESTAMP": "event_timestamp"},
        ),
    )
    node.add_input(MagicMock())
    node.inputs[0].name = "source"

    result = node.execute(context)

    df_result = result.data.to_pandas()
    assert df_result.shape[0] == 2
    assert set(df_result["user_id"]) == {1, 2}


def test_local_join_node_with_field_mapping_on_join_key():
    """Regression test for materialization failure when a join key has a field mapping.

    The source-read node renames columns via field_mapping (e.g. ``USERID`` -> ``user_id``)
    before passing the table to downstream nodes. Without mapping ``column_info.join_keys``
    the join node would call ``backend.join(..., on=["USERID"], ...)`` and raise
    ``KeyError(['USERID'])`` because the columns have already been renamed.

    See https://github.com/feast-dev/feast/issues/5942.
    """
    # Simulate two source-read node outputs: columns already renamed to the mapped names.
    left_df = pd.DataFrame(
        {
            "user_id": [1, 2],
            "value": [10, 20],
            "event_timestamp": [now, now],
        }
    )
    right_df = pd.DataFrame(
        {
            "user_id": [1, 2],
            "other_value": [100, 200],
            "event_timestamp": [now, now],
        }
    )

    context = create_context(
        node_outputs={
            "left": ArrowTableValue(pa.Table.from_pandas(left_df)),
            "right": ArrowTableValue(pa.Table.from_pandas(right_df)),
        }
    )
    # Bypass the trailing entity_df join — this test exercises the input-table
    # join path that consumed the raw (unmapped) join keys before the fix.
    context.entity_df = None

    join_node = LocalJoinNode(
        name="join",
        backend=backend,
        column_info=ColumnInfo(
            # Raw join key matches the source column name; field_mapping maps it
            # to the user-facing name that the source-read node has already
            # renamed the column to.
            join_keys=["USERID"],
            feature_cols=["value", "other_value"],
            ts_col="EVENT_TIMESTAMP",
            created_ts_col=None,
            field_mapping={"USERID": "user_id", "EVENT_TIMESTAMP": "event_timestamp"},
        ),
    )
    left_input = MagicMock()
    left_input.name = "left"
    right_input = MagicMock()
    right_input.name = "right"
    join_node.add_input(left_input)
    join_node.add_input(right_input)

    result = join_node.execute(context)

    df_result = result.data.to_pandas()
    assert df_result.shape[0] == 2
    assert set(df_result["user_id"]) == {1, 2}
    assert "value" in df_result.columns
    assert "other_value" in df_result.columns


def test_local_transformation_node():
    context = create_context(
        node_outputs={"source": ArrowTableValue(pa.Table.from_pandas(sample_df))}
    )

    # Create transformation node and connect input
    transform_node = LocalTransformationNode(
        name="transform",
        backend=backend,
        transformation_fn=lambda df: df.assign(value=df["value"] * 2),
    )
    transform_node.add_input(MagicMock())
    transform_node.inputs[0].name = "source"

    # Execute and validate
    result = transform_node.execute(context)
    assert isinstance(result, ArrowTableValue)
    assert result.data.num_rows == 4
    result_df = result.data.to_pandas()
    assert all(result_df["value"] == sample_df["value"] * 2)


def test_local_output_node():
    context = create_context(
        node_outputs={"source": ArrowTableValue(pa.Table.from_pandas(sample_df))}
    )
    node = LocalOutputNode("output", MagicMock())
    node.add_input(MagicMock())
    node.inputs[0].name = "source"
    result = node.execute(context)
    assert isinstance(result, ArrowTableValue)
    assert result.data.num_rows == 4


def test_local_output_node_online_write_default_batch():
    """Test that online_write_batch is called once when batch_size is None (default)."""
    # Create a feature view with online=True
    feature_view = MagicMock()
    feature_view.online = True
    feature_view.offline = False
    feature_view.entity_columns = []

    # Create context with default materialization config (batch_size=None)
    context = create_context(
        node_outputs={"source": ArrowTableValue(pa.Table.from_pandas(sample_df))}
    )

    node = LocalOutputNode("output", feature_view)
    node.add_input(MagicMock())
    node.inputs[0].name = "source"

    node.execute(context)

    # Verify online_write_batch was called exactly once (all rows in single batch)
    assert context.online_store.online_write_batch.call_count == 1


def test_local_output_node_online_write_batched():
    """Test that online_write_batch is called multiple times when batch_size is configured."""
    # Create a feature view with online=True
    feature_view = MagicMock()
    feature_view.online = True
    feature_view.offline = False
    feature_view.entity_columns = []

    # Create context with batch_size=2 (sample_df has 4 rows, so expect 2 batches)
    context = create_context(
        node_outputs={"source": ArrowTableValue(pa.Table.from_pandas(sample_df))}
    )
    context.repo_config.materialization_config = MaterializationConfig(
        online_write_batch_size=2
    )

    node = LocalOutputNode("output", feature_view)
    node.add_input(MagicMock())
    node.inputs[0].name = "source"

    node.execute(context)

    # Verify online_write_batch was called twice (4 rows / batch_size 2 = 2 batches)
    assert context.online_store.online_write_batch.call_count == 2


@pytest.mark.parametrize(
    "allow_pull_latest, expected_pull",
    [
        (True, "pull_latest_from_table_or_query"),
        (False, "pull_all_from_table_or_query"),
    ],
)
def test_local_source_read_node_pull_latest(
    allow_pull_latest: bool, expected_pull: str
) -> None:
    """Test that the source node pulls only the latest feature values when allowed."""
    context = create_context(node_outputs={})
    context.repo_config.materialization_config = MaterializationConfig(
        pull_latest_features=True
    )
    node = LocalSourceReadNode(
        "source",
        MagicMock(),
        ColumnInfo(
            join_keys=["entity_id"],
            feature_cols=["value"],
            ts_col="event_timestamp",
            created_ts_col=None,
        ),
        start_time=now - timedelta(days=1),
        end_time=now,
        allow_pull_latest=allow_pull_latest,
    )

    node.execute(context)

    getattr(context.offline_store, expected_pull).assert_called_once()


def test_local_output_node_appends_for_sequence_mode():
    """Sequence-mode feature views are written with online_append."""
    feature_view = MagicMock()
    feature_view.online = True
    feature_view.offline = False
    feature_view.entity_columns = []
    feature_view.online_config = OnlineConfig(
        mode="sequence", max_length=10, write_mode="append"
    )
    context = create_context(
        node_outputs={"source": ArrowTableValue(pa.Table.from_pandas(sample_df))}
    )

    node = LocalOutputNode("output", feature_view)
    node.add_input(MagicMock())
    node.inputs[0].name = "source"
    node.execute(context)

    assert context.online_store.online_append.call_count == 1
    context.online_store.online_write_batch.assert_not_called()
