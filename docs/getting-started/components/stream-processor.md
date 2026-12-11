# Stream Processor

A Stream Processor is responsible for consuming data from stream sources (such as Kafka, Kinesis, etc.) and loading it directly into the online (and optionally the offline store).

A Stream Processor abstracts over specific technologies or frameworks that are used to materialize data. Feast ships two built-in processors for Kafka:

- **Spark Processor** (`mode="spark"`) — micro-batch ingestion with Spark Structured Streaming.
- **Flink Processor** (`mode="flink"`) — PyFlink ingestion with event-time **windowed aggregations** (tumbling and sliding windows). See [Flink stream processor](../../how-to-guides/creating-a-flink-stream-processor.md).

Both consume from a `KafkaSource`, apply the stream feature view's transformation, and persist to the online (and optionally offline) store, so the same `StreamFeatureView` definition works under either engine.

If the built-in processors are not sufficient, you can create your own custom processor. Please see [this tutorial](../../tutorials/building-streaming-features.md) for more details.

