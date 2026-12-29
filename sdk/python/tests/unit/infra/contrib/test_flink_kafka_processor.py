import threading
import time
from datetime import timedelta
from types import SimpleNamespace

import pandas as pd
import pytest

from feast.aggregation import Aggregation
from feast.data_format import AvroFormat, JsonFormat
from feast.data_source import KafkaSource, PushMode
from feast.field import Field
from feast.infra.contrib.flink_kafka_processor import (
    FlinkKafkaProcessor,
    FlinkProcessorConfig,
    _feast_field_to_flink_sql_type,
)
from feast.infra.contrib.stream_processor import (
    STREAM_PROCESSOR_CLASS_FOR_TYPE,
    get_stream_processor_object,
)
from feast.types import Array, Bool, Float32, Float64, Int64, String


def _kafka_source(message_format=None) -> KafkaSource:
    return KafkaSource(
        name="driver_stats_stream",
        kafka_bootstrap_servers="broker:9092",
        topic="drivers",
        timestamp_field="event_timestamp",
        message_format=message_format or JsonFormat(schema_json="driver_id BIGINT"),
        watermark_delay_threshold=None,
    )


def _fake_sfv(udf=None, message_format=None, aggregations=None, watermark=None):
    """A lightweight stand-in exposing only the attributes the processor reads."""
    source = _kafka_source(message_format)
    if watermark is not None:
        source.kafka_options.watermark_delay_threshold = watermark
    return SimpleNamespace(
        name="driver_hourly_stats",
        stream_source=source,
        udf=udf,
        entities=["driver"],
        entity_columns=[Field(name="driver_id", dtype=Int64)],
        features=[
            Field(name="conv_rate", dtype=Float32),
            Field(name="acc_rate", dtype=Float64),
        ],
        timestamp_field="event_timestamp",
        aggregations=aggregations or [],
    )


class _FakeFeatureStore:
    def __init__(self):
        self.online_writes = []
        self.offline_writes = []

    def get_entity(self, name):
        return SimpleNamespace(join_key="driver_id")

    def write_to_online_store(self, name, df):
        self.online_writes.append((name, df))

    def write_to_offline_store(self, name, df):
        self.offline_writes.append((name, df))


def _make_processor(
    fs=None, sfv=None, config=None, source_schema=None, **config_kwargs
):
    fs = fs or _FakeFeatureStore()
    sfv = sfv or _fake_sfv()
    config = config or FlinkProcessorConfig(
        mode="flink",
        source="kafka",
        table_environment=SimpleNamespace(),
        source_schema=source_schema,
        **config_kwargs,
    )
    return FlinkKafkaProcessor(fs=fs, sfv=sfv, config=config)


# ── Type mapping ─────────────────────────────────────────────────────
@pytest.mark.parametrize(
    "dtype,expected",
    [
        (String, "STRING"),
        (Int64, "BIGINT"),
        (Float32, "FLOAT"),
        (Float64, "DOUBLE"),
        (Bool, "BOOLEAN"),
        (Array(Int64), "ARRAY<BIGINT>"),
        (Array(String), "ARRAY<STRING>"),
    ],
)
def test_feast_field_to_flink_sql_type(dtype, expected):
    assert _feast_field_to_flink_sql_type(Field(name="f", dtype=dtype)) == expected


# ── Source table DDL ─────────────────────────────────────────────────
def test_source_table_ddl_has_connector_columns_and_options():
    processor = _make_processor()
    ddl = processor._build_source_table_ddl("feast_driver_hourly_stats_source")

    assert "CREATE TEMPORARY TABLE `feast_driver_hourly_stats_source`" in ddl
    assert "`driver_id` BIGINT" in ddl
    assert "`conv_rate` FLOAT" in ddl
    assert "`acc_rate` DOUBLE" in ddl
    # timestamp field is appended as an event-time column
    assert "`event_timestamp` TIMESTAMP(3)" in ddl
    assert "'connector' = 'kafka'" in ddl
    assert "'topic' = 'drivers'" in ddl
    assert "'properties.bootstrap.servers' = 'broker:9092'" in ddl
    assert "'format' = 'json'" in ddl
    assert "'scan.startup.mode' = 'latest-offset'" in ddl


def test_source_table_ddl_merges_user_connector_options():
    config = FlinkProcessorConfig(
        mode="flink",
        source="kafka",
        table_environment=SimpleNamespace(),
        kafka_startup_mode="earliest-offset",
        kafka_connector_options={
            "properties.security.protocol": "SASL_SSL",
            "properties.group.id": "feast",
        },
    )
    processor = _make_processor(config=config)
    ddl = processor._build_source_table_ddl("src")

    assert "'scan.startup.mode' = 'earliest-offset'" in ddl
    assert "'properties.security.protocol' = 'SASL_SSL'" in ddl
    assert "'properties.group.id' = 'feast'" in ddl


# ── Validation ───────────────────────────────────────────────────────
def test_non_kafka_source_raises():
    sfv = _fake_sfv()
    sfv.stream_source = SimpleNamespace()  # not a KafkaSource
    with pytest.raises(ValueError, match="not a KafkaSource"):
        _make_processor(sfv=sfv)


def test_unsupported_message_format_raises():
    class _Weird:
        pass

    sfv = _fake_sfv(message_format=None)
    # Replace with an unsupported format object.
    sfv.stream_source.kafka_options.message_format = _Weird()
    with pytest.raises(ValueError, match="JSON or Avro"):
        _make_processor(sfv=sfv)


def test_avro_format_is_accepted():
    sfv = _fake_sfv(message_format=AvroFormat(schema_json="{}"))
    processor = _make_processor(sfv=sfv)
    assert processor.format == "avro"
    assert "'format' = 'avro'" in processor._build_source_table_ddl("src")


# ── Registry / factory ───────────────────────────────────────────────
def test_registry_contains_flink_kafka():
    assert ("flink", "kafka") in STREAM_PROCESSOR_CLASS_FOR_TYPE


def test_factory_returns_flink_processor():
    fs = _FakeFeatureStore()
    sfv = _fake_sfv()
    config = FlinkProcessorConfig(
        mode="flink", source="kafka", table_environment=SimpleNamespace()
    )
    processor = get_stream_processor_object(config=config, fs=fs, sfv=sfv)
    assert isinstance(processor, FlinkKafkaProcessor)


def test_factory_unsupported_combo_raises():
    config = FlinkProcessorConfig(
        mode="flink", source="kinesis", table_environment=SimpleNamespace()
    )
    with pytest.raises(ValueError, match="not supported"):
        get_stream_processor_object(
            config=config, fs=_FakeFeatureStore(), sfv=_fake_sfv()
        )


# ── Write path: dedup to latest per entity ───────────────────────────
def test_write_keeps_latest_row_per_entity_and_stamps_created():
    fs = _FakeFeatureStore()
    processor = _make_processor(fs=fs)

    df = pd.DataFrame(
        {
            "driver_id": [1, 1, 2],
            "conv_rate": [0.1, 0.5, 0.9],
            "event_timestamp": [
                pd.Timestamp("2024-01-01T00:00:00Z"),
                pd.Timestamp("2024-01-01T01:00:00Z"),  # later -> wins for driver 1
                pd.Timestamp("2024-01-01T00:00:00Z"),
            ],
        }
    )
    fake_table = SimpleNamespace(to_pandas=lambda: df)

    processor._write_stream_data(fake_table, PushMode.ONLINE)

    assert len(fs.online_writes) == 1
    assert fs.offline_writes == []
    name, written = fs.online_writes[0]
    assert name == "driver_hourly_stats"
    assert set(written["driver_id"]) == {1, 2}
    assert written.loc[written["driver_id"] == 1, "conv_rate"].iloc[0] == 0.5
    assert "created" in written.columns


def test_write_online_and_offline_pushes_both():
    fs = _FakeFeatureStore()
    processor = _make_processor(fs=fs)
    df = pd.DataFrame(
        {
            "driver_id": [1],
            "conv_rate": [0.3],
            "event_timestamp": [pd.Timestamp("2024-01-01T00:00:00Z")],
        }
    )
    processor._write_stream_data(
        SimpleNamespace(to_pandas=lambda: df), PushMode.ONLINE_AND_OFFLINE
    )
    assert len(fs.online_writes) == 1
    assert len(fs.offline_writes) == 1


# ── Windowed aggregations ────────────────────────────────────────────
def test_tumbling_window_aggregation_sql():
    sfv = _fake_sfv(
        aggregations=[
            Aggregation(
                column="conv_rate", function="sum", time_window=timedelta(hours=1)
            ),
            Aggregation(
                column="conv_rate", function="count", time_window=timedelta(hours=1)
            ),
        ]
    )
    processor = _make_processor(sfv=sfv)
    sql = processor._build_windowed_aggregation_sql("feast_driver_hourly_stats_source")

    assert (
        "TUMBLE(TABLE `feast_driver_hourly_stats_source`, "
        "DESCRIPTOR(`event_timestamp`), INTERVAL '3600' SECOND)" in sql
    )
    assert "SUM(`conv_rate`) AS `sum_conv_rate_3600s`" in sql
    assert "COUNT(`conv_rate`) AS `count_conv_rate_3600s`" in sql
    assert "`window_end` AS `event_timestamp`" in sql
    assert "GROUP BY `driver_id`, `window_start`, `window_end`" in sql


def test_hopping_window_aggregation_sql():
    sfv = _fake_sfv(
        aggregations=[
            Aggregation(
                column="conv_rate",
                function="mean",
                time_window=timedelta(hours=1),
                slide_interval=timedelta(minutes=5),
            )
        ]
    )
    processor = _make_processor(sfv=sfv)
    sql = processor._build_windowed_aggregation_sql("src")

    assert (
        "HOP(TABLE `src`, DESCRIPTOR(`event_timestamp`), "
        "INTERVAL '300' SECOND, INTERVAL '3600' SECOND)" in sql
    )
    # mean maps to AVG
    assert "AVG(`conv_rate`) AS `mean_conv_rate_3600s`" in sql


def test_count_distinct_aggregation_sql():
    sfv = _fake_sfv(
        aggregations=[
            Aggregation(
                column="driver_id",
                function="count_distinct",
                time_window=timedelta(minutes=10),
                name="unique_drivers",
            )
        ]
    )
    processor = _make_processor(sfv=sfv)
    sql = processor._build_windowed_aggregation_sql("src")
    assert "COUNT(DISTINCT `driver_id`) AS `unique_drivers`" in sql


def test_windowed_ddl_declares_watermark_and_raw_input_columns():
    sfv = _fake_sfv(
        aggregations=[
            Aggregation(
                column="conv_rate", function="sum", time_window=timedelta(hours=1)
            )
        ],
        watermark=timedelta(seconds=30),
    )
    processor = _make_processor(
        sfv=sfv, source_schema={"driver_id": "BIGINT", "conv_rate": "DOUBLE"}
    )
    ddl = processor._build_source_table_ddl("src")
    # Raw INPUT columns come from source_schema, not the aggregation outputs.
    assert "`driver_id` BIGINT" in ddl
    assert "`conv_rate` DOUBLE" in ddl
    assert "sum_conv_rate_3600s" not in ddl
    assert (
        "WATERMARK FOR `event_timestamp` AS `event_timestamp` - INTERVAL '30' SECOND"
        in ddl
    )


def test_aggregating_view_without_source_schema_raises():
    sfv = _fake_sfv(
        aggregations=[
            Aggregation(
                column="conv_rate", function="sum", time_window=timedelta(hours=1)
            )
        ]
    )
    processor = _make_processor(sfv=sfv)  # no source_schema
    with pytest.raises(ValueError, match="source_schema"):
        processor._build_source_table_ddl("src")


def test_connector_option_with_quotes_is_escaped():
    # A SASL jaas.config value contains single quotes; they must be doubled so the
    # generated WITH clause stays valid SQL.
    jaas = "PlainLoginModule required username='key' password='secret';"  # noqa: E501 # pragma: allowlist secret
    processor = _make_processor(
        kafka_connector_options={"properties.sasl.jaas.config": jaas}
    )
    ddl = processor._build_source_table_ddl("src")
    assert (
        "'properties.sasl.jaas.config' = "
        "'PlainLoginModule required username=''key'' password=''secret'';'" in ddl
    )
    # The raw (unescaped) single-quoted form must not appear.
    assert "username='key'" not in ddl


def test_non_windowed_ddl_has_no_watermark():
    processor = _make_processor()
    ddl = processor._build_source_table_ddl("src")
    assert "WATERMARK" not in ddl


def test_mixed_windows_raise():
    sfv = _fake_sfv(
        aggregations=[
            Aggregation(
                column="conv_rate", function="sum", time_window=timedelta(hours=1)
            ),
            Aggregation(
                column="acc_rate", function="sum", time_window=timedelta(minutes=5)
            ),
        ]
    )
    processor = _make_processor(sfv=sfv)
    with pytest.raises(ValueError, match="share the same"):
        processor._build_windowed_aggregation_sql("src")


def test_aggregation_without_time_window_raises():
    sfv = _fake_sfv(aggregations=[Aggregation(column="conv_rate", function="sum")])
    processor = _make_processor(sfv=sfv)
    with pytest.raises(ValueError, match="time_window"):
        processor._build_windowed_aggregation_sql("src")


# ── Idle-stream flush / timeout (collect path) ───────────────────────
def test_idle_stream_flushes_partial_batch_and_honors_timeout():
    """A buffered row must flush while the topic is idle, and the timeout must stop
    the loop even though the collect() iterator is blocked waiting for a row."""
    fs = _FakeFeatureStore()
    stop = threading.Event()

    class _Collect:
        def __init__(self, rows):
            self._rows = list(rows)
            self._i = 0

        def __iter__(self):
            return self

        def __next__(self):
            if self._i < len(self._rows):
                row = self._rows[self._i]
                self._i += 1
                return row
            # Simulate an idle but still-open stream: block until told to stop.
            while not stop.is_set():
                time.sleep(0.01)
            raise StopIteration

        def close(self):
            stop.set()

    collect = _Collect(
        [
            {
                "driver_id": 1,
                "conv_rate": 0.5,
                "event_timestamp": pd.Timestamp("2024-01-01T00:00:00Z"),
            }
        ]
    )

    class _Table:
        def get_schema(self):
            return SimpleNamespace(
                get_field_names=lambda: ["driver_id", "conv_rate", "event_timestamp"]
            )

        def execute(self):
            return SimpleNamespace(collect=lambda: collect)

    processor = _make_processor(
        fs=fs, processing_time_seconds=0.2, query_timeout_seconds=1.0
    )
    started = time.monotonic()
    processor._write_stream_data(_Table(), PushMode.ONLINE)
    elapsed = time.monotonic() - started
    stop.set()

    # The single buffered row was flushed during the idle gap, before any timeout.
    assert len(fs.online_writes) >= 1
    _, written = fs.online_writes[0]
    assert int(written["driver_id"].iloc[0]) == 1
    # The loop terminated via query_timeout rather than blocking on the idle stream.
    assert elapsed < 5.0


# ── Real StreamFeatureView + Feast online write path ─────────────────
def test_write_path_with_real_feature_store(tmp_path):
    """Exercise the real Feast write path (not the fake store): the processor's
    output columns must agree with the registered StreamFeatureView so
    write_to_online_store and get_online_features round-trip (allow_missing=False
    conversion in the provider)."""
    from feast import Entity, FeatureStore, StreamFeatureView
    from feast.infra.offline_stores.file_source import FileSource
    from feast.repo_config import RepoConfig
    from feast.types import Float64

    # The batch source backing the stream source is read during feature inference
    # at apply time, so give it a real parquet file with the raw columns.
    batch_path = tmp_path / "driver_stats.parquet"
    pd.DataFrame(
        {
            "driver_id": pd.Series([1], dtype="int64"),
            "conv_rate": pd.Series([0.1], dtype="float64"),
            "event_timestamp": [pd.Timestamp("2024-01-01T00:00:00Z")],
        }
    ).to_parquet(batch_path)

    config = RepoConfig(
        project="flink_proc_test",
        registry=str(tmp_path / "registry.db"),
        provider="local",
        online_store={"type": "sqlite", "path": str(tmp_path / "online.db")},
        entity_key_serialization_version=3,
    )
    store = FeatureStore(config=config)

    driver = Entity(name="driver", join_keys=["driver_id"])
    batch_source = FileSource(
        name="driver_stats_batch",
        path=str(batch_path),
        timestamp_field="event_timestamp",
    )
    source = KafkaSource(
        name="driver_stats_stream",
        kafka_bootstrap_servers="broker:9092",
        topic="drivers",
        timestamp_field="event_timestamp",
        message_format=JsonFormat(schema_json="driver_id BIGINT, conv_rate DOUBLE"),
        batch_source=batch_source,
    )
    sfv = StreamFeatureView(
        name="driver_hourly_stats",
        entities=[driver],
        ttl=timedelta(days=1),
        mode="flink",
        schema=[Field(name="conv_rate", dtype=Float64)],
        timestamp_field="event_timestamp",
        source=source,
        online=True,
    )
    store.apply([driver, sfv])

    processor = FlinkKafkaProcessor(
        fs=store,
        sfv=store.get_stream_feature_view("driver_hourly_stats"),
        config=FlinkProcessorConfig(
            mode="flink", source="kafka", table_environment=SimpleNamespace()
        ),
    )

    # Output columns match the registered feature (conv_rate), so the real write
    # path accepts them end-to-end.
    df = pd.DataFrame(
        {
            "driver_id": [1],
            "conv_rate": [3.0],
            "event_timestamp": [pd.Timestamp("2024-01-01T00:00:00Z")],
        }
    )
    processor._write_df(df, PushMode.ONLINE)

    result = store.get_online_features(
        features=["driver_hourly_stats:conv_rate"],
        entity_rows=[{"driver_id": 1}],
    ).to_dict()
    assert result["conv_rate"][0] == 3.0


def test_collect_failure_is_surfaced_not_swallowed():
    """A collect() failure (e.g. a Flink/Kafka job abort) must propagate, not be
    mistaken for a clean end of stream that reports success."""
    fs = _FakeFeatureStore()

    class _FailingCollect:
        def __init__(self):
            self._rows = [
                {
                    "driver_id": 1,
                    "conv_rate": 0.5,
                    "event_timestamp": pd.Timestamp("2024-01-01T00:00:00Z"),
                }
            ]
            self._i = 0

        def __iter__(self):
            return self

        def __next__(self):
            if self._i < len(self._rows):
                row = self._rows[self._i]
                self._i += 1
                return row
            raise RuntimeError("flink job failed")

    collect = _FailingCollect()

    class _Table:
        def get_schema(self):
            return SimpleNamespace(
                get_field_names=lambda: ["driver_id", "conv_rate", "event_timestamp"]
            )

        def execute(self):
            return SimpleNamespace(collect=lambda: collect)

    processor = _make_processor(fs=fs)
    with pytest.raises(RuntimeError, match="flink job failed"):
        processor._write_stream_data(_Table(), PushMode.ONLINE)

    # Rows collected before the failure are still flushed; the failure is raised.
    assert len(fs.online_writes) == 1
    _, written = fs.online_writes[0]
    assert int(written["driver_id"].iloc[0]) == 1
