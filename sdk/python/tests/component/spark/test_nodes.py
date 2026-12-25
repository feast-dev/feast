from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, patch

import pandas as pd
import pyarrow as pa
import pytest
from pyspark.sql.pandas.types import from_arrow_schema
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from feast.aggregation import Aggregation
from feast.infra.compute_engines.dag.context import ColumnInfo, ExecutionContext
from feast.infra.compute_engines.dag.model import DAGFormat
from feast.infra.compute_engines.dag.value import DAGValue
from feast.infra.compute_engines.spark.nodes import (
    SparkAggregationNode,
    SparkDedupNode,
    SparkJoinNode,
    SparkReadNode,
    SparkTransformationNode,
    _tile_and_window,
)
from feast.infra.offline_stores.contrib.spark_offline_store.spark import (
    SparkRetrievalJob,
)
from tests.example_repos.example_feature_repo_with_bfvs import (
    driver,
)


@pytest.mark.parametrize("empty", [False, True])
@pytest.mark.parametrize("arrow_enabled", [False, True])
def test_spark_read_node_preserves_arrow_values_and_schema(
    spark_session, empty, arrow_enabled
):
    schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field("count", pa.int32()),
            pa.field("score", pa.float32()),
            pa.field("name", pa.string()),
            pa.field("active", pa.bool_()),
            pa.field("event_timestamp", pa.timestamp("us", tz="UTC")),
        ]
    )
    rows = [
        {"id": 1, "count": 2, "score": 0.5, "name": "first", "active": True},
        {"id": 2, "count": None, "score": None, "name": None, "active": None},
        {"id": 3, "count": -1, "score": 1.5, "name": "last", "active": False},
    ]
    for row in rows:
        row["event_timestamp"] = datetime(
            2026, 1, 1, 12, 0, 0, 123456, tzinfo=timezone.utc
        )
    table = pa.concat_tables(
        [pa.Table.from_pylist(rows[:1], schema), pa.Table.from_pylist(rows[1:], schema)]
    )
    if empty:
        table = table.slice(0, 0)
        rows = []
    job = MagicMock()
    job.to_arrow.return_value = table
    node = SparkReadNode(
        "read",
        MagicMock(),
        ColumnInfo(["id"], ["count"], "event_timestamp", None),
        spark_session,
    )
    config = {
        "spark.sql.execution.arrow.pyspark.enabled": str(arrow_enabled).lower(),
        "spark.sql.session.timeZone": "UTC",
    }
    previous = {key: spark_session.conf.get(key) for key in config}
    for key, value in config.items():
        spark_session.conf.set(key, value)
    try:
        with patch(
            "feast.infra.compute_engines.spark.nodes.create_offline_store_retrieval_job",
            return_value=job,
        ):
            result = node.execute(MagicMock())
        assert result.format == DAGFormat.SPARK
        assert result.data.schema == from_arrow_schema(schema)
        actual_rows = result.data.orderBy("id").toArrow().to_pylist()
        assert actual_rows == rows
    finally:
        for key, value in previous.items():
            spark_session.conf.set(key, value)


def test_spark_read_node_keeps_native_spark_dataframe(spark_session):
    dataframe = spark_session.range(3)
    job = MagicMock(spec=SparkRetrievalJob)
    job.to_spark_df.return_value = dataframe
    node = SparkReadNode(
        "read",
        MagicMock(),
        ColumnInfo(["id"], [], "event_timestamp", None),
        spark_session,
    )
    with patch(
        "feast.infra.compute_engines.spark.nodes.create_offline_store_retrieval_job",
        return_value=job,
    ):
        result = node.execute(MagicMock())
    assert result.data is dataframe
    job.to_arrow.assert_not_called()


def test_spark_transformation_node_executes_udf(spark_session):
    # Sample Spark input
    df = spark_session.createDataFrame(
        [
            {"name": "John  D.", "age": 30},
            {"name": "Alice  G.", "age": 25},
        ]
    )

    def strip_extra_spaces(df):
        from pyspark.sql.functions import col, regexp_replace

        return df.withColumn("name", regexp_replace(col("name"), "\\s+", " "))

    # Wrap DAGValue
    input_value = DAGValue(data=df, format=DAGFormat.SPARK)

    # Setup context
    context = ExecutionContext(
        project="test_proj",
        repo_config=MagicMock(),
        offline_store=MagicMock(),
        online_store=MagicMock(),
        entity_defs=MagicMock(),
        entity_df=None,
        node_outputs={"source": input_value},
    )

    # Prepare mock input node
    input_node = MagicMock()
    input_node.name = "source"

    # Create and run the node
    node = SparkTransformationNode(
        "transform", udf=strip_extra_spaces, inputs=[input_node]
    )
    result = node.execute(context)

    # Assert output
    out_df = result.data
    rows = out_df.orderBy("age").collect()
    assert rows[0]["name"] == "Alice G."
    assert rows[1]["name"] == "John D."


def test_spark_transformation_node_caches_resolved_udf():
    def identity(df):
        return df

    input_node = MagicMock()
    input_node.name = "source"
    node = SparkTransformationNode(
        "transform",
        udf=identity,
        inputs=[input_node],
        udf_string="",
    )
    first = node._resolve_udf()
    second = node._resolve_udf()
    assert first is second
    assert first is identity


def test_spark_aggregation_node_executes_correctly(spark_session):
    # Sample input DataFrame
    input_df = spark_session.createDataFrame(
        [
            {"user_id": 1, "value": 10},
            {"user_id": 1, "value": 20},
            {"user_id": 2, "value": 5},
        ]
    )

    # Define Aggregation spec (e.g. COUNT on value)
    agg_specs = [Aggregation(column="value", function="count")]

    # Wrap as DAGValue
    input_value = DAGValue(data=input_df, format=DAGFormat.SPARK)

    # Setup context
    context = ExecutionContext(
        project="test_project",
        repo_config=MagicMock(),
        offline_store=MagicMock(),
        online_store=MagicMock(),
        entity_defs=[],
        entity_df=None,
        node_outputs={"source": input_value},
    )

    # Create and configure node
    node = SparkAggregationNode(
        name="agg",
        aggregations=agg_specs,
        group_by_keys=["user_id"],
        timestamp_col="",
        spark_session=spark_session,
    )
    node.add_input(MagicMock())
    node.inputs[0].name = "source"

    # Execute
    result = node.execute(context)
    result_df = result.data.orderBy("user_id").collect()

    # Validate output
    assert result.format == DAGFormat.SPARK
    assert result_df[0]["user_id"] == 1
    assert result_df[0]["count_value"] == 2
    assert result_df[1]["user_id"] == 2
    assert result_df[1]["count_value"] == 1


TILED_AGGREGATIONS = [
    Aggregation(column="amount", function=function, time_window=timedelta(hours=1))
    for function in ("sum", "count", "avg", "std", "var", "max", "min")
] + [Aggregation(column="amount", function="sum", time_window=timedelta(hours=2))]


def _execute_tiled_aggregation(spark_session, input_df, group_by_keys):
    context = ExecutionContext(
        project="test_project",
        repo_config=MagicMock(),
        offline_store=MagicMock(),
        online_store=MagicMock(),
        entity_defs=[],
        entity_df=None,
        node_outputs={"source": DAGValue(data=input_df, format=DAGFormat.SPARK)},
    )
    node = SparkAggregationNode(
        name="agg",
        aggregations=TILED_AGGREGATIONS,
        group_by_keys=group_by_keys,
        timestamp_col="event_timestamp",
        spark_session=spark_session,
        enable_tiling=True,
        hop_size=timedelta(minutes=10),
    )
    node.add_input(MagicMock())
    node.inputs[0].name = "source"
    return node.execute(context)


def _tile_in_one_pass(input_df, keys):
    """What the driver path computed: the whole input tiled in one pandas frame."""
    aggs_by_window = {}
    for agg in TILED_AGGREGATIONS:
        aggs_by_window.setdefault(agg.time_window, []).append(agg)
    return _tile_and_window(
        input_df.toPandas(),
        aggs_by_window,
        keys,
        "event_timestamp",
        timedelta(minutes=10),
        None,
    )


def _assert_same_rows(actual_df, expected, keys):
    actual = actual_df.toPandas()
    assert sorted(actual.columns) == sorted(expected.columns)
    pd.testing.assert_frame_equal(
        actual[expected.columns].sort_values(keys).reset_index(drop=True),
        expected.sort_values(keys).reset_index(drop=True),
        check_dtype=False,
    )
    return actual


def test_spark_tiled_aggregation_matches_tiling_in_one_pass(spark_session):
    """Tiling each entity on the executors gives the rows of tiling all at once."""
    start = datetime(2026, 1, 1)
    rows = (
        # events all along
        [
            ("a", 1, start + timedelta(minutes=m), float(m % 11))
            for m in range(0, 180, 7)
        ]
        # stops early, so its windows at the end are empty
        + [("a", 2, start + timedelta(minutes=m), float(m)) for m in range(0, 40, 9)]
        # a single event
        + [("b", 1, start + timedelta(minutes=95), 4.0)]
    )
    pdf = pd.DataFrame(
        rows, columns=["region", "store_id", "event_timestamp", "amount"]
    )
    keys = ["region", "store_id"]

    input_df = spark_session.createDataFrame(pdf)

    result = _execute_tiled_aggregation(spark_session, input_df, keys)

    assert result.data.schema["store_id"].dataType == LongType()
    actual = _assert_same_rows(result.data, _tile_in_one_pass(input_df, keys), keys)

    # Every entity is reported at the latest tile of the whole input.
    stopped_early = actual.set_index(keys).loc[("a", 2)]
    assert stopped_early["event_timestamp"] == pd.Timestamp(start + timedelta(hours=3))
    assert stopped_early["sum_amount_3600s"] == 0
    assert stopped_early["count_amount_3600s"] == 0


def test_spark_tiled_aggregation_skips_null_keys_and_timestamps(spark_session):
    """Rows the pandas tiling drops do not stretch the hop range of the others."""
    start = datetime(2026, 1, 1)
    input_df = spark_session.createDataFrame(
        [
            ("a", start, 1.0),
            ("a", start + timedelta(minutes=30), 2.0),
            ("b", start + timedelta(minutes=10), 3.0),
            # The latest timestamp has no key, so it is not part of the range.
            (None, start + timedelta(hours=3), 4.0),
            ("c", None, 5.0),
        ],
        "user_id string, event_timestamp timestamp, amount double",
    )

    result = _execute_tiled_aggregation(spark_session, input_df, ["user_id"])

    actual = _assert_same_rows(
        result.data, _tile_in_one_pass(input_df, ["user_id"]), ["user_id"]
    )
    assert actual["user_id"].tolist() == ["a", "b"]
    assert (
        actual["event_timestamp"] == pd.Timestamp(start + timedelta(minutes=40))
    ).all()


def test_spark_tiled_aggregation_skips_nan_keys(spark_session):
    start = datetime(2026, 1, 1)
    input_df = spark_session.createDataFrame(
        [(1.5, start, 1.0), (float("nan"), start + timedelta(hours=2), 2.0)],
        "k double, event_timestamp timestamp, amount double",
    )

    result = _execute_tiled_aggregation(spark_session, input_df, ["k"])

    _assert_same_rows(result.data, _tile_in_one_pass(input_df, ["k"]), ["k"])


def test_spark_tiled_aggregation_when_clocks_go_back(spark_session):
    """The hop range follows the session's wall clock, like the tiles."""
    previous = spark_session.conf.get("spark.sql.session.timeZone")
    spark_session.conf.set("spark.sql.session.timeZone", "America/New_York")
    try:
        # 2026-11-01 01:00 EDT, 01:50 EDT and 01:10 EST: the latest wall clock
        # time is neither the earliest nor the latest instant.
        input_df = spark_session.createDataFrame(
            [
                ("u1", datetime(2026, 11, 1, 5, 0, tzinfo=timezone.utc), 1.0),
                ("u2", datetime(2026, 11, 1, 5, 50, tzinfo=timezone.utc), 2.0),
                ("u3", datetime(2026, 11, 1, 6, 10, tzinfo=timezone.utc), 3.0),
            ],
            "user_id string, event_timestamp timestamp, amount double",
        )

        result = _execute_tiled_aggregation(spark_session, input_df, ["user_id"])

        _assert_same_rows(
            result.data, _tile_in_one_pass(input_df, ["user_id"]), ["user_id"]
        )
    finally:
        spark_session.conf.set("spark.sql.session.timeZone", previous)


def test_spark_tiled_aggregation_keeps_large_integer_keys(spark_session):
    key = 2**53 + 1  # not representable as a float
    input_df = spark_session.createDataFrame(
        [(key, datetime(2026, 1, 1, minute=m), 1.0) for m in (0, 30)],
        ["user_id", "event_timestamp", "amount"],
    )

    result = _execute_tiled_aggregation(spark_session, input_df, ["user_id"])

    [row] = result.data.collect()
    assert result.data.schema["user_id"].dataType == LongType()
    assert row["user_id"] == key
    assert row["sum_amount_3600s"] == 2.0


def test_spark_tiled_aggregation_with_empty_input(spark_session):
    schema = StructType(
        [
            StructField("user_id", StringType()),
            StructField("event_timestamp", TimestampType()),
            StructField("amount", DoubleType()),
        ]
    )
    input_df = spark_session.createDataFrame([], schema)

    result = _execute_tiled_aggregation(spark_session, input_df, ["user_id"])

    assert result.data.count() == 0
    assert result.data.schema["user_id"].dataType == StringType()
    assert result.data.schema["sum_amount_7200s"].dataType == DoubleType()
    assert result.metadata["window_sizes"] == [3600, 7200]


def test_spark_join_node_executes_point_in_time_join(spark_session):
    now = datetime.utcnow()

    # Entity DataFrame (point-in-time join targets)
    entity_df = spark_session.createDataFrame(
        [
            {"driver_id": 1001, "event_timestamp": now},
            {"driver_id": 1002, "event_timestamp": now},
        ]
    )

    # Feature DataFrame (raw features with timestamp)
    feature_df = spark_session.createDataFrame(
        [
            {
                "driver_id": 1001,
                "event_timestamp": now - timedelta(days=1),
                "created": now - timedelta(hours=2),
                "conv_rate": 0.8,
                "acc_rate": 0.95,
                "avg_daily_trips": 15,
            },
            {
                "driver_id": 1001,
                "event_timestamp": now - timedelta(days=2),
                "created": now - timedelta(hours=4),
                "conv_rate": 0.75,
                "acc_rate": 0.90,
                "avg_daily_trips": 14,
            },
            {
                "driver_id": 1002,
                "event_timestamp": now - timedelta(days=1),
                "created": now - timedelta(hours=3),
                "conv_rate": 0.7,
                "acc_rate": 0.88,
                "avg_daily_trips": 12,
            },
        ]
    )

    # Wrap as DAGValues
    feature_val = DAGValue(data=feature_df, format=DAGFormat.SPARK)

    # Set up context
    context = ExecutionContext(
        project="test_project",
        repo_config=MagicMock(),
        offline_store=MagicMock(),
        online_store=MagicMock(),
        entity_defs=[driver],
        entity_df=entity_df,
        node_outputs={
            "source": feature_val,
        },
    )

    # Prepare mock input node
    input_node = MagicMock()
    input_node.name = "source"

    # Create the node and add input
    join_node = SparkJoinNode(
        name="join",
        spark_session=spark_session,
        inputs=[input_node],
        column_info=ColumnInfo(
            join_keys=["driver_id"],
            feature_cols=["conv_rate", "acc_rate", "avg_daily_trips"],
            ts_col="event_timestamp",
            created_ts_col="created",
        ),
    )

    # Execute the node
    output = join_node.execute(context)
    context.node_outputs["join"] = output

    dedup_node = SparkDedupNode(
        name="dedup",
        spark_session=spark_session,
        column_info=ColumnInfo(
            join_keys=["driver_id"],
            feature_cols=[
                "source__conv_rate",
                "source__acc_rate",
                "source__avg_daily_trips",
            ],
            ts_col="source__event_timestamp",
            created_ts_col="source__created",
        ),
    )
    dedup_node.add_input(MagicMock())
    dedup_node.inputs[0].name = "join"
    dedup_output = dedup_node.execute(context)
    result_df = dedup_output.data.orderBy("driver_id").collect()

    # Assertions
    assert output.format == DAGFormat.SPARK
    assert len(result_df) == 2

    # Validate result for driver_id = 1001
    assert result_df[0]["driver_id"] == 1001
    assert abs(result_df[0]["source__conv_rate"] - 0.8) < 1e-6
    assert result_df[0]["source__avg_daily_trips"] == 15

    # Validate result for driver_id = 1002
    assert result_df[1]["driver_id"] == 1002
    assert abs(result_df[1]["source__conv_rate"] - 0.7) < 1e-6
    assert result_df[1]["source__avg_daily_trips"] == 12


def test_spark_dedup_node_keeps_newest_rows_per_entity(spark_session):
    """Sequence-mode materialization keeps the newest `keep` rows per entity."""
    now = datetime.utcnow()
    df = spark_session.createDataFrame(
        [
            {"driver_id": 1001, "event_timestamp": now - timedelta(hours=3), "v": 1},
            {"driver_id": 1001, "event_timestamp": now - timedelta(hours=2), "v": 2},
            {"driver_id": 1001, "event_timestamp": now - timedelta(hours=1), "v": 3},
            {"driver_id": 1002, "event_timestamp": now, "v": 4},
        ]
    )
    context = ExecutionContext(
        project="test_proj",
        repo_config=MagicMock(),
        offline_store=MagicMock(),
        online_store=MagicMock(),
        entity_defs=[],
        entity_df=None,
        node_outputs={"source": DAGValue(data=df, format=DAGFormat.SPARK)},
    )
    dedup_node = SparkDedupNode(
        name="dedup",
        spark_session=spark_session,
        column_info=ColumnInfo(
            join_keys=["driver_id"],
            feature_cols=["v"],
            ts_col="event_timestamp",
            created_ts_col=None,
        ),
        keep=2,
    )
    dedup_node.add_input(MagicMock())
    dedup_node.inputs[0].name = "source"

    rows = dedup_node.execute(context).data.collect()

    assert sorted(row["v"] for row in rows) == [2, 3, 4]


def _run_windowed_aggregation_node(spark_session, aggregations):
    t0 = datetime(2026, 1, 1)
    input_df = spark_session.createDataFrame(
        [
            {"user_id": 1, "ts": t0 + timedelta(minutes=m), "amount": 1.0}
            for m in range(0, 180, 10)
        ]
    )
    context = ExecutionContext(
        project="test_project",
        repo_config=MagicMock(),
        offline_store=MagicMock(),
        online_store=MagicMock(),
        entity_defs=[],
        entity_df=None,
        node_outputs={"source": DAGValue(data=input_df, format=DAGFormat.SPARK)},
    )
    node = SparkAggregationNode(
        name="agg",
        aggregations=aggregations,
        group_by_keys=["user_id"],
        timestamp_col="ts",
        spark_session=spark_session,
    )
    node.add_input(MagicMock())
    node.inputs[0].name = "source"
    return node.execute(context)


def test_spark_aggregation_node_rejects_mixed_time_windows(spark_session):
    with pytest.raises(ValueError, match="same time_window") as exc_info:
        _run_windowed_aggregation_node(
            spark_session,
            [
                Aggregation(
                    column="amount", function="sum", time_window=timedelta(hours=1)
                ),
                Aggregation(
                    column="amount", function="sum", time_window=timedelta(days=1)
                ),
            ],
        )
    message = str(exc_info.value)
    assert "3600s: sum(amount)" in message
    assert "86400s: sum(amount)" in message
    assert "Enable tiling" in message


def test_spark_aggregation_node_mixed_windows_with_unwindowed_does_not_suggest_tiling(
    spark_session,
):
    with pytest.raises(ValueError, match="same time_window") as exc_info:
        _run_windowed_aggregation_node(
            spark_session,
            [
                Aggregation(column="amount", function="count"),
                Aggregation(
                    column="amount", function="sum", time_window=timedelta(hours=1)
                ),
                Aggregation(
                    column="amount", function="sum", time_window=timedelta(days=1)
                ),
            ],
        )
    message = str(exc_info.value)
    assert "Enable tiling" not in message
    assert "Aggregations without a time_window: count(amount)" in message


@pytest.mark.parametrize("unwindowed_first", [True, False])
def test_spark_aggregation_node_buckets_unwindowed_with_windowed(
    spark_session, unwindowed_first
):
    aggs = [
        Aggregation(column="amount", function="sum", time_window=timedelta(hours=1)),
        Aggregation(column="amount", function="count"),
    ]
    if unwindowed_first:
        aggs.reverse()
    rows = (
        _run_windowed_aggregation_node(spark_session, aggs)
        .data.orderBy("window")
        .collect()
    )
    assert [row["sum_amount_3600s"] for row in rows] == [6.0, 6.0, 6.0]
    assert [row["count_amount"] for row in rows] == [6, 6, 6]


def test_spark_aggregation_node_shared_time_window(spark_session):
    rows = (
        _run_windowed_aggregation_node(
            spark_session,
            [
                Aggregation(
                    column="amount", function="sum", time_window=timedelta(hours=1)
                ),
                Aggregation(
                    column="amount", function="max", time_window=timedelta(hours=1)
                ),
            ],
        )
        .data.orderBy("window")
        .collect()
    )
    assert [row["sum_amount_3600s"] for row in rows] == [6.0, 6.0, 6.0]
    assert [row["max_amount_3600s"] for row in rows] == [1.0, 1.0, 1.0]
