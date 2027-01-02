import logging
import queue
import threading
import time
from datetime import timedelta
from types import MethodType
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd

from feast.aggregation import Aggregation
from feast.data_format import AvroFormat, JsonFormat
from feast.data_source import KafkaSource, PushMode
from feast.feature_store import FeatureStore
from feast.field import Field
from feast.infra.contrib.stream_processor import (
    ProcessorConfig,
    StreamProcessor,
    StreamTable,
)
from feast.stream_feature_view import StreamFeatureView
from feast.value_type import ValueType

logger = logging.getLogger(__name__)


# Feast ValueType -> Flink SQL scalar column type. Anything unmapped falls back
# to STRING (with a warning), which is safe for a JSON Kafka payload.
_VALUE_TYPE_TO_FLINK_SQL: Dict[ValueType, str] = {
    ValueType.STRING: "STRING",
    ValueType.BYTES: "BYTES",
    ValueType.BOOL: "BOOLEAN",
    ValueType.INT32: "INT",
    ValueType.INT64: "BIGINT",
    ValueType.FLOAT: "FLOAT",
    ValueType.DOUBLE: "DOUBLE",
    ValueType.UNIX_TIMESTAMP: "TIMESTAMP(3)",
}

# Feast list ValueType -> Flink SQL ARRAY element type.
_VALUE_TYPE_TO_FLINK_ELEMENT: Dict[ValueType, str] = {
    ValueType.STRING_LIST: "STRING",
    ValueType.BYTES_LIST: "BYTES",
    ValueType.BOOL_LIST: "BOOLEAN",
    ValueType.INT32_LIST: "INT",
    ValueType.INT64_LIST: "BIGINT",
    ValueType.FLOAT_LIST: "FLOAT",
    ValueType.DOUBLE_LIST: "DOUBLE",
    ValueType.UNIX_TIMESTAMP_LIST: "TIMESTAMP(3)",
}


def _feast_field_to_flink_sql_type(field: Field) -> str:
    """Map a Feast ``Field`` to a Flink SQL column type for the Kafka source table."""
    value_type = field.dtype.to_value_type()
    if value_type in _VALUE_TYPE_TO_FLINK_SQL:
        return _VALUE_TYPE_TO_FLINK_SQL[value_type]
    if value_type in _VALUE_TYPE_TO_FLINK_ELEMENT:
        return f"ARRAY<{_VALUE_TYPE_TO_FLINK_ELEMENT[value_type]}>"
    logger.warning(
        "No Flink SQL type mapping for %s (field '%s'); defaulting to STRING.",
        value_type,
        field.name,
    )
    return "STRING"


def _quote_identifier(identifier: str) -> str:
    """Backtick-quote a Flink SQL identifier, escaping embedded backticks."""
    escaped = identifier.replace("`", "``")
    return f"`{escaped}`"


def _sql_str_literal(value: str) -> str:
    """Render a single-quoted Flink SQL string literal, escaping embedded quotes.

    Connector option values (e.g. a SASL ``jaas.config`` containing
    ``username='…' password='…'``) include single quotes that would otherwise
    close the literal early and break the ``WITH`` clause.
    """
    return "'" + value.replace("'", "''") + "'"


# Feast aggregation function -> Flink SQL aggregate function.
_AGG_FUNCTION_TO_FLINK_SQL: Dict[str, str] = {
    "sum": "SUM",
    "mean": "AVG",
    "avg": "AVG",
    "min": "MIN",
    "max": "MAX",
    "count": "COUNT",
    "std": "STDDEV_SAMP",
    "var": "VAR_SAMP",
}


def _interval_seconds(delta: timedelta) -> str:
    """Render a timedelta as a Flink ``INTERVAL 'N' SECOND`` literal body."""
    return f"INTERVAL '{int(delta.total_seconds())}' SECOND"


def _aggregation_sql_expr(agg: Aggregation) -> str:
    """Render one aggregation as a Flink SQL ``<FN>(<col>) AS <alias>`` expression."""
    alias = agg.resolved_name(agg.time_window)
    if agg.function == "count_distinct":
        return (
            f"COUNT(DISTINCT {_quote_identifier(agg.column)}) "
            f"AS {_quote_identifier(alias)}"
        )
    sql_function = _AGG_FUNCTION_TO_FLINK_SQL.get(agg.function, agg.function.upper())
    return (
        f"{sql_function}({_quote_identifier(agg.column)}) AS {_quote_identifier(alias)}"
    )


class FlinkProcessorConfig(ProcessorConfig):
    # An existing PyFlink (Stream)TableEnvironment in streaming mode. If omitted,
    # a streaming TableEnvironment is created lazily on first ingest.
    table_environment: Optional[Any] = None
    # Flush cadence: buffered rows are written to the online store whenever the
    # buffer reaches ``max_batch_size`` rows or ``processing_time_seconds`` have
    # elapsed since the last flush (the Flink analog of Spark's processingTime
    # micro-batch trigger).
    processing_time_seconds: float = 30.0
    max_batch_size: int = 1000
    # Raw Kafka payload schema for the source table, mapping column name to Flink
    # SQL type (e.g. {"driver_id": "BIGINT", "conv_rate": "DOUBLE"}). This is the
    # INPUT schema and is distinct from the stream feature view's registered
    # (output) features. It is required for aggregating stream feature views —
    # whose features are the aggregation outputs, not the raw event columns — and
    # optional otherwise (the raw columns are then assumed to match the view's
    # entities + features). The timestamp field is added automatically if absent.
    source_schema: Optional[Dict[str, str]] = None
    # Kafka 'scan.startup.mode' for the source table.
    kafka_startup_mode: str = "latest-offset"
    # Extra Flink Kafka connector options merged into the source table DDL (e.g.
    # SASL/SSL properties for Confluent, 'properties.group.id', schema-registry
    # options). Values are passed through verbatim.
    kafka_connector_options: Optional[Dict[str, str]] = None
    # Stop collecting after this many seconds. Mainly for bounded/test runs; a
    # production streaming job leaves this unset so ingestion runs indefinitely.
    query_timeout_seconds: Optional[float] = None


class FlinkKafkaProcessor(StreamProcessor):
    """Ingest a Kafka stream into a :class:`StreamFeatureView` with PyFlink.

    The processor registers the Kafka topic as a Flink source table, applies the
    stream feature view's transformation (its ``udf``, run in Flink ``flink``
    transformation mode), then streams the resulting rows back to the driver via
    ``table.execute().collect()`` and persists them to the online (and/or
    offline) store with :meth:`FeatureStore.write_to_online_store`.

    This mirrors :class:`SparkKafkaProcessor`'s micro-batch semantics (buffer →
    deduplicate to the latest row per entity → write) using Flink primitives, so
    the same ``StreamFeatureView`` definition works under either engine.
    """

    format: str
    preprocess_fn: Optional[MethodType]
    join_keys: List[str]
    _source_name: str

    def __init__(
        self,
        *,
        fs: FeatureStore,
        sfv: StreamFeatureView,
        config: ProcessorConfig,
        preprocess_fn: Optional[MethodType] = None,
        **kwargs: Any,
    ):
        if not isinstance(sfv.stream_source, KafkaSource):
            raise ValueError("Stream source is not a KafkaSource.")

        message_format = sfv.stream_source.kafka_options.message_format
        if isinstance(message_format, JsonFormat):
            self.format = "json"
        elif isinstance(message_format, AvroFormat):
            self.format = "avro"
        else:
            raise ValueError(
                "FlinkKafkaProcessor currently supports only JSON or Avro message "
                "formats for the Kafka source."
            )

        if not isinstance(config, FlinkProcessorConfig):
            raise ValueError("config is not a FlinkProcessorConfig")

        self.preprocess_fn = preprocess_fn
        self.processing_time_seconds = config.processing_time_seconds
        self.max_batch_size = config.max_batch_size
        self.kafka_startup_mode = config.kafka_startup_mode
        self.source_schema = config.source_schema
        self.kafka_connector_options = config.kafka_connector_options or {}
        self.query_timeout_seconds = config.query_timeout_seconds
        self._table_env = config.table_environment
        self._source_name = f"feast_{sfv.name}_source"
        self.join_keys = [fs.get_entity(entity).join_key for entity in sfv.entities]

        super().__init__(fs=fs, sfv=sfv, data_source=sfv.stream_source)

        from feast.aggregation.tiling.serving import is_tiled_feature_view

        # A tiling-enabled online view feeds raw events to the IR tiler (streaming
        # namespace) instead of finalized Flink-SQL windows; windowing and
        # accumulation happen in the tile store and the read-time lambda merge.
        self._tiled = is_tiled_feature_view(sfv)

        # Type hinting: data_source has been checked to be a KafkaSource.
        self.data_source: KafkaSource = self.data_source  # type: ignore

    # ── Public contract ─────────────────────────────────────────────
    def ingest_stream_feature_view(
        self, to: PushMode = PushMode.ONLINE
    ) -> Optional[Any]:
        table = self._ingest_stream_data()
        transformed = self._construct_transformation_plan(table)
        return self._write_stream_data(transformed, to)

    # ── Table environment (lazily created) ──────────────────────────
    @property
    def table_env(self) -> Any:
        if self._table_env is None:
            self._table_env = self._create_table_environment()
        return self._table_env

    @staticmethod
    def _create_table_environment() -> Any:
        try:
            from pyflink.table import EnvironmentSettings, TableEnvironment
        except ImportError as exc:
            raise ImportError(
                "FlinkKafkaProcessor requires PyFlink. Install the `flink` extra "
                "with uv from a Feast source checkout, or otherwise make the "
                "`pyflink` package available to Feast."
            ) from exc

        settings = EnvironmentSettings.new_instance().in_streaming_mode().build()
        return TableEnvironment.create(settings)

    # ── Ingest ───────────────────────────────────────────────────────
    def _ingest_stream_data(self) -> StreamTable:
        self._source_name = f"feast_{self.sfv.name}_source"
        ddl = self._build_source_table_ddl(self._source_name)
        logger.debug("Creating Flink Kafka source table:\n%s", ddl)
        self.table_env.execute_sql(ddl)
        return self.table_env.from_path(self._source_name)

    def _source_columns(self) -> List[Tuple[str, str]]:
        """Input columns for the Kafka source table (the raw event payload).

        This is the INPUT schema and is deliberately separate from the stream
        feature view's registered (output) features:

        - When ``source_schema`` is configured, it defines the raw columns
          verbatim (name -> Flink SQL type).
        - Otherwise the raw columns are assumed to match the view's entities +
          features. This holds for pass-through / udf views, but NOT for
          aggregating views (whose features are aggregation outputs, not raw
          event columns), so an explicit ``source_schema`` is required there.

        The timestamp field is always included as an event-time column.
        """
        columns: List[Tuple[str, str]] = []
        seen: set = set()

        if self.source_schema is not None:
            for name, sql_type in self.source_schema.items():
                columns.append((name, sql_type))
                seen.add(name)
        else:
            if self.sfv.aggregations:
                raise ValueError(
                    f"Stream feature view '{self.sfv.name}' uses aggregations, whose "
                    "features are aggregation outputs rather than raw Kafka columns. "
                    "Set FlinkProcessorConfig.source_schema to the raw event schema "
                    "(e.g. {'driver_id': 'BIGINT', 'conv_rate': 'DOUBLE'})."
                )
            for field in [*self.sfv.entity_columns, *self.sfv.features]:
                if field.name in seen:
                    continue
                columns.append((field.name, _feast_field_to_flink_sql_type(field)))
                seen.add(field.name)

        timestamp_field = self.sfv.timestamp_field
        if timestamp_field and timestamp_field not in seen:
            columns.append((timestamp_field, "TIMESTAMP(3)"))
        return columns

    def _build_source_table_ddl(self, source_name: str) -> str:
        columns = self._source_columns()
        if not columns:
            raise ValueError(
                f"Stream feature view '{self.sfv.name}' has no columns to read from "
                "Kafka; it needs entity columns and/or a schema."
            )
        column_lines = [
            f"{_quote_identifier(name)} {sql_type}" for name, sql_type in columns
        ]
        # Windowed aggregations need an event-time attribute with a watermark on
        # the timestamp field so Flink's windowing TVFs (TUMBLE/HOP) can fire.
        if self.sfv.aggregations:
            ts = self._require_timestamp_field()
            delay = self.data_source.kafka_options.watermark_delay_threshold
            delay = delay if delay is not None else timedelta(seconds=0)
            column_lines.append(
                f"WATERMARK FOR {_quote_identifier(ts)} AS "
                f"{_quote_identifier(ts)} - {_interval_seconds(delay)}"
            )
        column_defs = ",\n  ".join(column_lines)

        options: Dict[str, str] = {
            "connector": "kafka",
            "topic": self.data_source.kafka_options.topic,
            "properties.bootstrap.servers": (
                self.data_source.kafka_options.kafka_bootstrap_servers
            ),
            "scan.startup.mode": self.kafka_startup_mode,
            "format": self.format,
        }
        # User-provided connector options win over the defaults above.
        options.update(self.kafka_connector_options)
        with_clause = ",\n  ".join(
            f"{_sql_str_literal(key)} = {_sql_str_literal(value)}"
            for key, value in options.items()
        )

        return (
            f"CREATE TEMPORARY TABLE {_quote_identifier(source_name)} (\n"
            f"  {column_defs}\n"
            f") WITH (\n  {with_clause}\n)"
        )

    # ── Transform ─────────────────────────────────────────────────────
    def _construct_transformation_plan(self, table: StreamTable) -> StreamTable:
        """Build the transformation.

        Windowed aggregations take precedence: when the stream feature view
        declares ``aggregations`` they are compiled to a Flink event-time
        windowed ``GROUP BY`` over the Kafka source table. Otherwise the stream
        feature view's ``udf`` (if any) is applied directly.

        A tiling-enabled online view is the exception: it emits the raw source
        rows so the IR tiler can tile them, rather than compiling the finalized
        windowed ``GROUP BY`` (windowing is deferred to the read-time merge).
        """
        if self._tiled:
            return table
        if self.sfv.aggregations:
            if self.sfv.udf:
                logger.warning(
                    "Stream feature view '%s' defines both aggregations and a udf; "
                    "the Flink processor applies the windowed aggregations and "
                    "ignores the udf.",
                    self.sfv.name,
                )
            sql = self._build_windowed_aggregation_sql(self._source_name)
            logger.debug("Flink windowed aggregation query:\n%s", sql)
            return self.table_env.sql_query(sql)
        if self.sfv.udf:
            return self.sfv.udf.__call__(table)
        return table

    def _require_timestamp_field(self) -> str:
        timestamp_field = self.sfv.timestamp_field
        if not timestamp_field:
            raise ValueError(
                f"Stream feature view '{self.sfv.name}' uses windowed aggregations "
                "but has no timestamp_field; an event-time column is required."
            )
        return timestamp_field

    def _window_spec(self) -> Tuple[timedelta, timedelta]:
        """Return the single (time_window, slide_interval) shared by all aggregations.

        Flink applies one windowing TVF per query, so v1 requires every
        aggregation on the stream feature view to share the same window.
        """
        windows = {
            (agg.time_window, agg.slide_interval) for agg in self.sfv.aggregations
        }
        if len(windows) != 1:
            raise ValueError(
                f"Stream feature view '{self.sfv.name}' mixes different aggregation "
                "windows; the Flink processor requires all aggregations to share the "
                "same time_window and slide_interval."
            )
        time_window, slide_interval = next(iter(windows))
        if not time_window:
            raise ValueError(
                f"Stream feature view '{self.sfv.name}' has aggregations without a "
                "time_window; windowed streaming aggregation requires one."
            )
        return time_window, slide_interval or time_window

    def _build_windowed_aggregation_sql(self, source_name: str) -> str:
        timestamp_field = self._require_timestamp_field()
        time_window, slide_interval = self._window_spec()

        if slide_interval < time_window:
            # Sliding (hopping) window.
            window_tvf = (
                f"HOP(TABLE {_quote_identifier(source_name)}, "
                f"DESCRIPTOR({_quote_identifier(timestamp_field)}), "
                f"{_interval_seconds(slide_interval)}, {_interval_seconds(time_window)})"
            )
        else:
            # Tumbling window (slide == size).
            window_tvf = (
                f"TUMBLE(TABLE {_quote_identifier(source_name)}, "
                f"DESCRIPTOR({_quote_identifier(timestamp_field)}), "
                f"{_interval_seconds(time_window)})"
            )

        group_keys = [_quote_identifier(key) for key in self.join_keys]
        select_exprs = [
            *group_keys,
            *(_aggregation_sql_expr(agg) for agg in self.sfv.aggregations),
            # window_end is the event time of the aggregated feature row.
            f"`window_end` AS {_quote_identifier(timestamp_field)}",
        ]
        group_by = [*group_keys, "`window_start`", "`window_end`"]
        return (
            f"SELECT {', '.join(select_exprs)} "
            f"FROM TABLE({window_tvf}) "
            f"GROUP BY {', '.join(group_by)}"
        )

    # ── Write ─────────────────────────────────────────────────────────
    def _write_stream_data(self, table: StreamTable, to: PushMode) -> Optional[Any]:
        # Real PyFlink tables are consumed via execute().collect() (works for
        # unbounded streaming sources); table-like test fakes expose to_pandas().
        if hasattr(table, "execute"):
            self._write_via_collect(table, to)
            return None
        if hasattr(table, "to_pandas"):
            self._write_via_pandas(table, to)
            return None
        raise TypeError(f"Expected a PyFlink table, got {type(table)}")

    def _output_columns(self, table: StreamTable) -> List[str]:
        get_schema = getattr(table, "get_schema", None)
        if callable(get_schema):
            try:
                return list(get_schema().get_field_names())
            except Exception:  # pragma: no cover - defensive against API drift
                pass
        return [name for name, _ in self._source_columns()]

    def _write_via_collect(self, table: StreamTable, to: PushMode) -> None:
        # Deferred import: reuse the compute engine's row->dict helper so row
        # decoding stays consistent, and avoid importing PyFlink at module load.
        from feast.infra.compute_engines.flink.utils import _row_to_dict

        columns = self._output_columns(table)
        row_iterator = table.execute().collect()

        # Flink's collect() iterator blocks until the next row arrives, so a
        # time-based flush cannot live in the iteration loop: an idle topic would
        # leave a partial batch unwritten and `query_timeout_seconds` unable to
        # stop. A background reader feeds a queue while the main loop polls with a
        # timeout, so size-based flush, time-based flush, and the timeout all fire
        # independently of row arrival.
        # Items are (kind, payload): ("row", row), ("error", exc), ("done", None).
        # A reader failure is surfaced as "error" so it is NOT confused with a
        # clean end of stream — otherwise a Kafka/Flink job failure would stop
        # ingestion while the caller saw success.
        row_queue: "queue.Queue[tuple]" = queue.Queue()

        def _reader() -> None:
            try:
                for row in row_iterator:
                    row_queue.put(("row", row))
            except Exception as exc:  # pipeline aborted / job failed
                row_queue.put(("error", exc))
            else:
                row_queue.put(("done", None))

        reader = threading.Thread(
            target=_reader, name="feast-flink-kafka-reader", daemon=True
        )
        reader.start()

        buffer: List[Dict[str, Any]] = []
        error: Optional[BaseException] = None
        start = time.monotonic()
        last_flush = start
        poll_interval = max(0.05, min(self.processing_time_seconds or 1.0, 1.0))
        try:
            while True:
                try:
                    kind, payload = row_queue.get(timeout=poll_interval)
                except queue.Empty:
                    kind, payload = "idle", None

                if kind == "done":
                    break
                if kind == "error":
                    error = payload
                    break
                if kind == "row":
                    buffer.append(_row_to_dict(payload, columns))

                now = time.monotonic()
                if buffer and (
                    len(buffer) >= self.max_batch_size
                    or now - last_flush >= self.processing_time_seconds
                ):
                    self._write_records(buffer, columns, to)
                    buffer.clear()
                    last_flush = now
                if (
                    self.query_timeout_seconds is not None
                    and now - start >= self.query_timeout_seconds
                ):
                    break
            # Persist whatever was already collected, then surface any failure so
            # the caller does not mistake an aborted stream for success.
            if buffer:
                self._write_records(buffer, columns, to)
            if error is not None:
                raise error
        finally:
            close = getattr(row_iterator, "close", None)
            if callable(close):
                try:
                    close()
                except Exception as exc:  # pragma: no cover - best-effort cleanup
                    logger.debug("Error closing Flink collect iterator: %s", exc)
        return None

    def _write_via_pandas(self, table: StreamTable, to: PushMode) -> None:
        df = table.to_pandas()
        for start in range(0, len(df), self.max_batch_size):
            self._write_df(df.iloc[start : start + self.max_batch_size], to)
        return None

    def _write_records(
        self, records: List[Dict[str, Any]], columns: List[str], to: PushMode
    ) -> None:
        if not records:
            return
        self._write_df(pd.DataFrame(records, columns=columns), to)

    def _write_df(self, df: pd.DataFrame, to: PushMode) -> None:
        if df.empty:
            return
        # Tiled views keep the whole micro-batch of raw events (the tiler groups
        # and accumulates); only the finalized-window path collapses to latest.
        rows = (
            df.reset_index(drop=True).copy()
            if self._tiled
            else self._latest_per_entity(df)
        )
        if self.preprocess_fn:
            rows = self.preprocess_fn(rows)
        if rows.empty:
            return
        if to in (PushMode.ONLINE, PushMode.ONLINE_AND_OFFLINE):
            self.fs.write_to_online_store(self.sfv.name, rows)
        if to in (PushMode.OFFLINE, PushMode.ONLINE_AND_OFFLINE):
            self.fs.write_to_offline_store(self.sfv.name, rows)

    def _latest_per_entity(self, df: pd.DataFrame) -> pd.DataFrame:
        """Keep only the latest row per entity key, then stamp a 'created' column.

        Mirrors :class:`SparkKafkaProcessor`: sort by join keys + event timestamp
        descending and keep the first row per entity.
        """
        rows = df
        sort_cols = [
            col
            for col in [*self.join_keys, self.sfv.timestamp_field]
            if col and col in rows.columns
        ]
        if sort_cols:
            rows = rows.sort_values(by=sort_cols, ascending=False)
        if self.join_keys and all(key in rows.columns for key in self.join_keys):
            rows = rows.drop_duplicates(subset=self.join_keys, keep="first")
        rows = rows.reset_index(drop=True).copy()
        rows["created"] = pd.to_datetime("now", utc=True)
        return rows
