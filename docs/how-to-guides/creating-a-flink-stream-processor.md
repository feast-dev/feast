# Flink stream processor

The Flink stream processor (`FlinkKafkaProcessor`) ingests a Kafka topic into a
`StreamFeatureView` with [PyFlink](https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/python/overview/)
and writes the results to the online (and optionally offline) store. It is the
Flink counterpart to the Spark stream processor and plugs into the same
[Stream Processor](../getting-started/components/stream-processor.md) framework,
so the same `StreamFeatureView` definition runs under either engine.

Its distinguishing capability is **event-time windowed aggregations**: the stream
feature view's `aggregations` are compiled to Flink windowing table-valued
functions (`TUMBLE` / `HOP`), so features such as "number of transactions in the
last hour per user" are computed continuously and served online at low latency.

## Requirements

- PyFlink must be available (`feast` built with the `flink` extra from a source
  checkout, or the `pyflink` package otherwise on the path).
- The Flink [Kafka connector](https://nightlies.apache.org/flink/flink-docs-stable/docs/connectors/table/kafka/)
  must be on the Flink classpath.
- The Kafka source message format must be JSON or Avro.

## Defining the stream feature view

A windowed-aggregation stream feature view is defined like any other, with
`aggregations` and a `timestamp_field` for event time:

```python
from datetime import timedelta

from feast import Entity, Field, KafkaSource, StreamFeatureView
from feast.data_format import JsonFormat
from feast.aggregation import Aggregation
from feast.types import Float64, Int64

driver = Entity(name="driver", join_keys=["driver_id"])

driver_stats_stream = KafkaSource(
    name="driver_stats_stream",
    kafka_bootstrap_servers="localhost:9092",
    topic="drivers",
    timestamp_field="event_timestamp",
    message_format=JsonFormat(
        schema_json="driver_id BIGINT, conv_rate DOUBLE, event_timestamp TIMESTAMP(3)"
    ),
    watermark_delay_threshold=timedelta(seconds=30),
)

# The registered schema holds the aggregation OUTPUTS (what is stored online).
# The raw event columns (driver_id, conv_rate, event_timestamp) are the INPUT and
# are declared via FlinkProcessorConfig.source_schema below. Each aggregation's
# name must match a registered feature.
driver_hourly_stats = StreamFeatureView(
    name="driver_hourly_stats",
    entities=[driver],
    ttl=timedelta(days=1),
    mode="flink",
    schema=[
        Field(name="conv_rate_sum", dtype=Float64),
        Field(name="conv_rate_count", dtype=Int64),
    ],
    timestamp_field="event_timestamp",
    aggregations=[
        Aggregation(
            column="conv_rate",
            function="sum",
            time_window=timedelta(hours=1),
            name="conv_rate_sum",
        ),
        Aggregation(
            column="conv_rate",
            function="count",
            time_window=timedelta(hours=1),
            name="conv_rate_count",
        ),
    ],
    source=driver_stats_stream,
)
```

## Running the processor

```python
from feast import FeatureStore
from feast.data_source import PushMode
from feast.infra.contrib.flink_kafka_processor import FlinkProcessorConfig
from feast.infra.contrib.stream_processor import get_stream_processor_object

store = FeatureStore(repo_path=".")
sfv = store.get_stream_feature_view("driver_hourly_stats")

config = FlinkProcessorConfig(
    mode="flink",
    source="kafka",
    # Raw Kafka payload schema (the INPUT), required for aggregating views.
    source_schema={"driver_id": "BIGINT", "conv_rate": "DOUBLE"},
    processing_time_seconds=30.0,  # flush buffered rows to the online store this often
    max_batch_size=1000,
)

processor = get_stream_processor_object(config=config, fs=store, sfv=sfv)
processor.ingest_stream_feature_view(to=PushMode.ONLINE)
```

The processor registers the Kafka topic as a Flink source table, applies the
transformation, streams results back with `table.execute().collect()`, keeps the
latest row per entity, and persists each batch with
`FeatureStore.write_to_online_store`.

## Running in production

`ingest_stream_feature_view()` is a **blocking, long-running call** — it consumes
the Kafka topic continuously until the process stops. The quickstart above runs
it in-process, which is right for local development but not how you operate it in
production. Feast does not run or supervise the processor for you; you deploy and
operate it as a job, the same way you would the Spark processor.

Key points:

- **One long-running job per streaming feature view.** The processor is built for
  a single `StreamFeatureView`. Run a separate ingestion job per streaming feature
  view (or a driver that starts several), each writing fresh features to the
  online store.
- **Pick one engine per feature view.** The Spark and Flink processors are
  alternatives; you do not run both for the same feature view.
- **It is a separate tier.** Stream ingestion jobs are independent of batch
  materialization (`feast materialize`) and of the online feature server
  (`feast serve`). They sit between Kafka and the online store:

```
  Kafka ──▶ stream ingestion job (this processor) ──▶ online store ──▶ feature server
            (long-running, 1 per streaming FV)        (Redis/DynamoDB)   (feast serve)

  batch materialization (feast materialize) ─────────▶ online store   (scheduled, separate)
```

- **Deploying the job.** Package the driver above as a PyFlink job and run it on a
  Flink cluster — a session/application cluster, or on Kubernetes/OpenShift via the
  [Flink Kubernetes Operator](https://github.com/apache/flink-kubernetes-operator)
  as a long-running (streaming) `FlinkDeployment` with checkpointing and a restart
  strategy so it recovers from failures. To run on a remote cluster rather than an
  in-process MiniCluster, pass a `TableEnvironment` bound to that cluster via
  `table_environment`, or submit the driver as the job's entrypoint.
- **Operational concerns are yours:** restart/high availability, checkpointing,
  consumer-group offsets (`kafka_startup_mode` / `properties.group.id`), scaling
  (Flink parallelism and compute resources), and monitoring. Feast provides the
  ingestion logic, not the job lifecycle.

## Configuration (`FlinkProcessorConfig`)

| Field | Default | Description |
|---|---|---|
| `table_environment` | `None` | An existing PyFlink streaming `TableEnvironment`. One is created if omitted. |
| `source_schema` | `None` | Raw Kafka payload schema (column name → Flink SQL type) — the INPUT schema. Required for aggregating views; optional otherwise. |
| `processing_time_seconds` | `30.0` | Flush buffered rows to the store at least this often. |
| `max_batch_size` | `1000` | Flush when the buffer reaches this many rows. |
| `kafka_startup_mode` | `"latest-offset"` | Flink `scan.startup.mode` for the source table. |
| `kafka_connector_options` | `None` | Extra Flink Kafka connector options merged into the source DDL (e.g. SASL/SSL). |
| `query_timeout_seconds` | `None` | Stop collecting after N seconds (bounded/test runs). Leave unset to run indefinitely. |

## Windowed aggregations

When the stream feature view declares `aggregations`, the processor adds a
watermark on the `timestamp_field` (using the source's
`watermark_delay_threshold`) and compiles a windowed `GROUP BY`:

- **Tumbling window** when `slide_interval` equals `time_window` (the default):
  `TUMBLE(TABLE source, DESCRIPTOR(event_timestamp), INTERVAL '3600' SECOND)`.
- **Sliding (hopping) window** when `slide_interval` is smaller:
  `HOP(TABLE source, DESCRIPTOR(event_timestamp), INTERVAL '300' SECOND, INTERVAL '3600' SECOND)`.

**Input vs. output schema.** An aggregating view's registered `schema` holds the
aggregation *outputs* (what is stored online), not the raw Kafka columns. So you
must declare the raw event columns via `FlinkProcessorConfig.source_schema`, and
each aggregation's output name — its `name`, or the derived `{function}_{column}_{window}s`
from `resolved_name` — must match a registered feature so the Feast write path can
persist it. The window's `window_end` becomes the feature row's event timestamp.

All aggregations on a single stream feature view must share the same
`time_window` and `slide_interval`, because Flink applies one windowing
table-valued function per query.

When a stream feature view defines both `aggregations` and a `udf`, the processor
applies the windowed aggregations and ignores the `udf` (a warning is logged).

## Connecting to Confluent / a secured Kafka

For SASL/SSL brokers (such as Confluent Cloud), pass the broker security
settings through `kafka_connector_options`; they are added verbatim to the Flink
Kafka source table's `WITH` clause:

```python
config = FlinkProcessorConfig(
    mode="flink",
    source="kafka",
    kafka_connector_options={
        "properties.security.protocol": "SASL_SSL",
        "properties.sasl.mechanism": "PLAIN",
        "properties.sasl.jaas.config": (
            "org.apache.flink.kafka.shaded.org.apache.kafka.common.security.plain."
            "PlainLoginModule required username='<API_KEY>' password='<API_SECRET>';"
        ),
        "properties.group.id": "feast-driver-hourly-stats",
    },
)
```

## Limitations

- Only JSON and Avro Kafka message formats are supported.
- All aggregations on one stream feature view must share a single window
  (`time_window` and `slide_interval`).
