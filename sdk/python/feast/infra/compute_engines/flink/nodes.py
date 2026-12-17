from __future__ import annotations

import logging
import uuid
from datetime import datetime, timedelta
from typing import Any, Callable, Dict, Iterable, List, Optional, Set, Tuple, Union

import pandas as pd
import pyarrow as pa

from feast import BatchFeatureView, FeatureView, StreamFeatureView
from feast.aggregation import Aggregation, aggregation_specs_to_agg_ops
from feast.data_source import DataSource
from feast.infra.compute_engines.dag.context import ColumnInfo, ExecutionContext
from feast.infra.compute_engines.dag.model import DAGFormat
from feast.infra.compute_engines.dag.node import DAGNode
from feast.infra.compute_engines.dag.value import DAGValue
from feast.infra.compute_engines.flink.utils import (
    flink_table_to_arrow_batches,
    flink_table_to_pandas,
    pandas_to_flink_table,
    register_flink_temporary_view,
)
from feast.infra.compute_engines.utils import (
    ENTITY_ROW_ID,
    ENTITY_TS_ALIAS,
    create_offline_store_retrieval_job,
    find_entity_timestamp_column,
    infer_entity_timestamp_column,
    write_rows_to_online_store,
)
from feast.utils import _convert_arrow_to_proto

logger = logging.getLogger(__name__)

DEDUP_ROW_NUMBER = "__feast_row_number"


def _quote_identifier(identifier: str) -> str:
    return f"`{identifier.replace('`', '``')}`"


def _qualified_column(alias: str, column: str) -> str:
    return f"{alias}.{_quote_identifier(column)}"


def _select_column(alias: str, column: str, output_name: Optional[str] = None) -> str:
    expr = _qualified_column(alias, column)
    if output_name and output_name != column:
        return f"{expr} AS {_quote_identifier(output_name)}"
    return expr


def _flink_interval_literals(value: timedelta) -> List[str]:
    total_seconds = int(value.total_seconds())
    if total_seconds <= 0:
        return ["INTERVAL '0' SECOND"]

    days, remainder = divmod(total_seconds, 24 * 60 * 60)
    hours, remainder = divmod(remainder, 60 * 60)
    minutes, seconds = divmod(remainder, 60)
    parts: List[str] = []
    if days:
        parts.append(f"INTERVAL '{days}' DAY")
    if hours:
        parts.append(f"INTERVAL '{hours}' HOUR")
    if minutes:
        parts.append(f"INTERVAL '{minutes}' MINUTE")
    if seconds:
        parts.append(f"INTERVAL '{seconds}' SECOND")
    return parts


def _subtract_flink_intervals(timestamp_expr: str, value: timedelta) -> str:
    result = timestamp_expr
    for interval in _flink_interval_literals(value):
        result = f"{result} - {interval}"
    return result


_FLINK_SQL_AGG_FUNCTIONS: Dict[str, str] = {
    "mean": "AVG",
    "avg": "AVG",
    "sum": "SUM",
    "min": "MIN",
    "max": "MAX",
    "count": "COUNT",
    "nunique": "COUNT_DISTINCT",
    "count_distinct": "COUNT_DISTINCT",
    "std": "STDDEV_SAMP",
    "var": "VAR_SAMP",
}


def _flink_aggregate_expr(function: str, column: str, alias: str) -> str:
    """Build a Flink SQL aggregate expression ``FUNC(col) AS alias``."""
    sql_function = _FLINK_SQL_AGG_FUNCTIONS.get(function, function.upper())
    quoted_column = _quote_identifier(column)
    quoted_alias = _quote_identifier(alias)
    if sql_function == "COUNT_DISTINCT":
        return f"COUNT(DISTINCT {quoted_column}) AS {quoted_alias}"
    return f"{sql_function}({quoted_column}) AS {quoted_alias}"


def _flink_interval_seconds(value: timedelta) -> str:
    """Render a Flink ``INTERVAL 'n' SECOND`` literal for a positive duration."""
    total_seconds = int(value.total_seconds())
    return f"INTERVAL '{total_seconds}' SECOND"


def _get_columns_from_schema(table: Any) -> Optional[List[str]]:
    if not hasattr(table, "get_schema"):
        return None
    schema = table.get_schema()
    if hasattr(schema, "get_field_names"):
        return list(schema.get_field_names())
    if hasattr(schema, "get_field_count") and hasattr(schema, "get_field_name"):
        return [schema.get_field_name(i) for i in range(schema.get_field_count())]
    return None


def _get_columns(value: DAGValue) -> List[str]:
    metadata_columns = value.metadata.get("columns") if value.metadata else None
    if metadata_columns:
        return list(metadata_columns)
    schema_columns = _get_columns_from_schema(value.data)
    if schema_columns:
        return schema_columns
    raise ValueError(
        "Could not infer columns for Flink DAG value from metadata or PyFlink schema."
    )


def _can_use_sql(table_env: Any) -> bool:
    return hasattr(table_env, "create_temporary_view") and hasattr(
        table_env, "sql_query"
    )


def _require_sql(table_env: Any, node_name: str) -> None:
    if not _can_use_sql(table_env):
        raise RuntimeError(
            f"Flink node '{node_name}' requires a PyFlink TableEnvironment with "
            "create_temporary_view() and sql_query()."
        )


def _register_table(table_env: Any, table: Any, prefix: str) -> str:
    view_name = f"__feast_{prefix}_{uuid.uuid4().hex}"
    table_env.create_temporary_view(view_name, table)
    register_flink_temporary_view(table_env, view_name)
    return view_name


def _sql_value(
    table_env: Any,
    query: str,
    columns: Iterable[str],
    metadata: Optional[dict] = None,
) -> DAGValue:
    return DAGValue(
        data=table_env.sql_query(query),
        format=DAGFormat.FLINK,
        metadata={**(metadata or {}), "columns": list(columns), "native_sql": query},
    )


def _entity_timestamp_column_from_columns(columns: List[str]) -> str:
    entity_ts_col = find_entity_timestamp_column(columns)
    if entity_ts_col:
        return entity_ts_col
    raise ValueError(
        "SQL-based entity_df for FlinkComputeEngine must select an "
        "`event_timestamp` column."
    )


def _entity_value_from_dataframe(
    table_env: Any,
    entity_df: pd.DataFrame,
    split_num: int,
    join_keys: List[str],
) -> tuple[Any, List[str], str]:
    entity_df = entity_df.copy()
    if entity_df.empty:
        for join_key in join_keys:
            if join_key not in entity_df.columns:
                entity_df[join_key] = pd.Series(dtype="object")
        entity_ts_col = find_entity_timestamp_column(list(entity_df.columns))
        if entity_ts_col is None:
            entity_ts_col = ENTITY_TS_ALIAS
            entity_df[entity_ts_col] = pd.Series(dtype="datetime64[ns]")
    else:
        entity_schema = dict(zip(entity_df.columns, entity_df.dtypes))
        entity_ts_col = infer_entity_timestamp_column(entity_schema)

    entity_df[ENTITY_ROW_ID] = range(len(entity_df))
    if entity_ts_col != ENTITY_TS_ALIAS:
        entity_df = entity_df.rename(columns={entity_ts_col: ENTITY_TS_ALIAS})
    return (
        pandas_to_flink_table(table_env, entity_df, split_num),
        list(entity_df.columns),
        entity_ts_col,
    )


def _entity_value_from_sql(
    table_env: Any,
    entity_sql: str,
    join_keys: List[str],
) -> tuple[Any, List[str], str]:
    _require_sql(table_env, "entity_df")
    entity_table = table_env.sql_query(entity_sql)
    entity_columns = _get_columns_from_schema(entity_table)
    if entity_columns is None:
        raise ValueError("Could not infer columns for SQL-based entity_df.")

    entity_ts_col = _entity_timestamp_column_from_columns(entity_columns)
    entity_view = _register_table(table_env, entity_table, "entity_sql")
    output_columns = [
        ENTITY_TS_ALIAS if column == entity_ts_col else column
        for column in entity_columns
    ]
    select_exprs = [
        _select_column(
            "entity_src",
            column,
            ENTITY_TS_ALIAS if column == entity_ts_col else column,
        )
        for column in entity_columns
    ]
    order_columns = [
        column for column in [entity_ts_col, *join_keys] if column in entity_columns
    ]
    order_expr = ", ".join(
        _qualified_column("entity_src", col) for col in order_columns
    )
    if not order_expr:
        order_expr = _qualified_column("entity_src", entity_columns[0])
    select_exprs.append(
        f"ROW_NUMBER() OVER (ORDER BY {order_expr}) - 1 AS "
        f"{_quote_identifier(ENTITY_ROW_ID)}"
    )
    query = (
        f"SELECT {', '.join(select_exprs)} "
        f"FROM {_quote_identifier(entity_view)} AS entity_src"
    )
    output_columns.append(ENTITY_ROW_ID)
    value = _sql_value(
        table_env,
        query,
        output_columns,
        metadata={"entity_timestamp_column": entity_ts_col},
    )
    return value.data, output_columns, entity_ts_col


def _entity_value_from_context(
    table_env: Any,
    context: ExecutionContext,
    split_num: int,
    join_keys: List[str],
) -> tuple[Any, List[str], str]:
    if isinstance(context.entity_df, pd.DataFrame):
        return _entity_value_from_dataframe(
            table_env, context.entity_df, split_num, join_keys
        )
    if isinstance(context.entity_df, str):
        return _entity_value_from_sql(table_env, context.entity_df, join_keys)
    raise TypeError(
        "FlinkComputeEngine entity_df must be a pandas DataFrame, SQL string, or None."
    )


def _retrieval_job_to_flink_table(
    retrieval_job: Any,
    table_env: Any,
    split_num: int,
) -> tuple[Any, List[str]]:
    to_flink_table = getattr(retrieval_job, "to_flink_table", None)
    if callable(to_flink_table):
        flink_table = to_flink_table(table_env)
        columns = _get_columns_from_schema(flink_table)
        if columns is None:
            raise ValueError(
                "Could not infer columns for source Flink table returned by "
                "RetrievalJob.to_flink_table(table_env)."
            )
        return flink_table, columns

    if not hasattr(retrieval_job, "to_arrow"):
        raise TypeError(
            "FlinkComputeEngine source reads require a RetrievalJob with either "
            "to_flink_table(table_env) or to_arrow()."
        )

    arrow_table = retrieval_job.to_arrow()
    if not isinstance(arrow_table, pa.Table):
        raise TypeError(
            "RetrievalJob.to_arrow() must return a pyarrow.Table for "
            "FlinkComputeEngine source reads."
        )
    columns = list(arrow_table.column_names)
    return pandas_to_flink_table(table_env, arrow_table.to_pandas(), split_num), columns


class FlinkSourceReadNode(DAGNode):
    def __init__(
        self,
        name: str,
        source: DataSource,
        column_info: ColumnInfo,
        table_env: Any,
        split_num: int,
        start_time: Optional[datetime] = None,
        end_time: Optional[datetime] = None,
        allow_pull_latest: bool = True,
    ) -> None:
        super().__init__(name)
        self.source = source
        self.column_info = column_info
        self.table_env = table_env
        self.split_num = split_num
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
        flink_table, columns = _retrieval_job_to_flink_table(
            retrieval_job, self.table_env, self.split_num
        )

        if self.column_info.field_mapping:
            view_name = _register_table(self.table_env, flink_table, "source_read")
            select_exprs = [
                _select_column(
                    "src",
                    col,
                    self.column_info.field_mapping.get(col, col),
                )
                for col in columns
            ]
            renamed_columns = [
                self.column_info.field_mapping.get(col, col) for col in columns
            ]
            query = (
                f"SELECT {', '.join(select_exprs)} "
                f"FROM {_quote_identifier(view_name)} AS src"
            )
            return _sql_value(
                self.table_env,
                query,
                renamed_columns,
                metadata={
                    "source": "feature_view_batch_source",
                    "timestamp_field": self.column_info.timestamp_column,
                    "created_timestamp_column": (
                        self.column_info.created_timestamp_column
                    ),
                    "start_date": self.start_time,
                    "end_date": self.end_time,
                },
            )

        return DAGValue(
            data=flink_table,
            format=DAGFormat.FLINK,
            metadata={
                "source": "feature_view_batch_source",
                "timestamp_field": self.column_info.timestamp_column,
                "created_timestamp_column": (self.column_info.created_timestamp_column),
                "start_date": self.start_time,
                "end_date": self.end_time,
                "columns": columns,
            },
        )


class FlinkJoinNode(DAGNode):
    def __init__(
        self,
        name: str,
        column_info: ColumnInfo,
        table_env: Any,
        split_num: int,
        inputs: Optional[List[DAGNode]] = None,
        how: str = "left",
    ) -> None:
        super().__init__(name, inputs=inputs or [])
        self.column_info = column_info
        self.table_env = table_env
        self.split_num = split_num
        self.how = how

    def execute(self, context: ExecutionContext) -> DAGValue:
        input_values = self.get_input_values(context)
        for value in input_values:
            value.assert_format(DAGFormat.FLINK)
        if not input_values:
            raise RuntimeError(f"FlinkJoinNode '{self.name}' requires inputs")

        _require_sql(self.table_env, self.name)
        return self._execute_sql_join(input_values, context)

    def _execute_sql_join(
        self, input_values: List[DAGValue], context: ExecutionContext
    ) -> DAGValue:
        join_keys = self.column_info.join_keys_columns
        view_names = [
            _register_table(self.table_env, value.data, f"join_{index}")
            for index, value in enumerate(input_values)
        ]
        columns_by_input = [_get_columns(value) for value in input_values]
        output_columns = list(columns_by_input[0])
        seen_columns = set(output_columns)
        select_exprs = [_select_column("t0", column) for column in columns_by_input[0]]

        joins = []
        for index, view_name in enumerate(view_names[1:], start=1):
            alias = f"t{index}"
            on_clause = " AND ".join(
                f"{_qualified_column('t0', key)} = {_qualified_column(alias, key)}"
                for key in join_keys
            )
            joins.append(
                f"{self.how.upper()} JOIN {_quote_identifier(view_name)} AS {alias} "
                f"ON {on_clause}"
            )
            for column in columns_by_input[index]:
                if column in join_keys or column in seen_columns:
                    continue
                output_columns.append(column)
                seen_columns.add(column)
                select_exprs.append(_select_column(alias, column))

        query = (
            f"SELECT {', '.join(select_exprs)} "
            f"FROM {_quote_identifier(view_names[0])} AS t0 "
            f"{' '.join(joins)}"
        )
        joined_value = _sql_value(
            self.table_env,
            query,
            output_columns,
            metadata={"joined_on": join_keys, "join_type": self.how},
        )

        if context.entity_df is None:
            return joined_value

        entity_table, entity_columns, entity_ts_col = _entity_value_from_context(
            self.table_env, context, self.split_num, join_keys
        )
        entity_view = _register_table(self.table_env, entity_table, "entity")
        feature_view = _register_table(self.table_env, joined_value.data, "features")
        feature_columns = [
            column
            for column in output_columns
            if column not in join_keys and column not in entity_columns
        ]
        select_entity = [_select_column("e", column) for column in entity_columns]
        select_features = [_select_column("f", column) for column in feature_columns]
        on_clause = " AND ".join(
            f"{_qualified_column('e', key)} = {_qualified_column('f', key)}"
            for key in join_keys
        )
        entity_join_query = (
            f"SELECT {', '.join(select_entity + select_features)} "
            f"FROM {_quote_identifier(entity_view)} AS e "
            f"LEFT JOIN {_quote_identifier(feature_view)} AS f ON {on_clause}"
        )
        return _sql_value(
            self.table_env,
            entity_join_query,
            entity_columns + feature_columns,
            metadata={
                "joined_on": join_keys,
                "join_type": "left",
                "entity_timestamp_column": entity_ts_col,
            },
        )


class FlinkFilterNode(DAGNode):
    def __init__(
        self,
        name: str,
        column_info: ColumnInfo,
        table_env: Any,
        split_num: int,
        filter_expr: Optional[str] = None,
        ttl: Optional[timedelta] = None,
        inputs: Optional[List[DAGNode]] = None,
    ) -> None:
        super().__init__(name, inputs=inputs)
        self.column_info = column_info
        self.table_env = table_env
        self.split_num = split_num
        self.filter_expr = filter_expr
        self.ttl = ttl

    def execute(self, context: ExecutionContext) -> DAGValue:
        input_value = self.get_single_input_value(context)
        input_value.assert_format(DAGFormat.FLINK)

        _require_sql(self.table_env, self.name)
        return self._execute_sql_filter(input_value)

    def _execute_sql_filter(self, input_value: DAGValue) -> DAGValue:
        columns = _get_columns(input_value)
        timestamp_column = self.column_info.timestamp_column
        conditions = []

        if ENTITY_TS_ALIAS in columns and timestamp_column in columns:
            conditions.append(
                f"{_quote_identifier(timestamp_column)} <= "
                f"{_quote_identifier(ENTITY_TS_ALIAS)}"
            )
            if self.ttl:
                lower_bound = _subtract_flink_intervals(
                    _quote_identifier(ENTITY_TS_ALIAS), self.ttl
                )
                conditions.append(
                    f"{_quote_identifier(timestamp_column)} >= {lower_bound}"
                )

        if self.filter_expr:
            conditions.append(f"({self.filter_expr})")

        if not conditions:
            return input_value

        view_name = _register_table(self.table_env, input_value.data, "filter")
        query = (
            f"SELECT * FROM {_quote_identifier(view_name)} "
            f"WHERE {' AND '.join(conditions)}"
        )
        return _sql_value(
            self.table_env,
            query,
            columns,
            metadata={**(input_value.metadata or {}), "filter_applied": True},
        )


class FlinkAggregationNode(DAGNode):
    def __init__(
        self,
        name: str,
        group_keys: List[str],
        aggregations: List[Aggregation],
        table_env: Any,
        split_num: int,
        timestamp_col: Optional[str] = None,
        hop_size: Optional[timedelta] = None,
        created_timestamp_col: Optional[str] = None,
        windowing_mode: str = "tiling",
        inputs: Optional[List[DAGNode]] = None,
    ) -> None:
        super().__init__(name, inputs=inputs)
        self.group_keys = group_keys
        self.aggregations = aggregations
        self.table_env = table_env
        self.split_num = split_num
        self.timestamp_col = timestamp_col
        self.hop_size = hop_size
        self.created_timestamp_col = created_timestamp_col
        self.windowing_mode = windowing_mode

    def execute(self, context: ExecutionContext) -> DAGValue:
        input_value = self.get_single_input_value(context)
        input_value.assert_format(DAGFormat.FLINK)

        has_time_windows = any(agg.time_window is not None for agg in self.aggregations)
        if has_time_windows:
            # "tiling" (default) runs the shared pandas tiling for online/offline
            # consistency; "native" uses Flink SQL HOP windowing (distributed,
            # but requires a rowtime/watermarked time attribute).
            if self.windowing_mode == "native":
                _require_sql(self.table_env, self.name)
                return self._execute_windowed_aggregation(input_value)
            return self._execute_tiled_windowed_aggregation(input_value)

        _require_sql(self.table_env, self.name)
        agg_ops = aggregation_specs_to_agg_ops(
            self.aggregations,
            time_window_unsupported_error_message=(
                "Time window aggregation is not yet supported in the Flink compute "
                "engine. Use non-windowed aggregations or pre-window upstream in Flink."
            ),
        )
        return self._execute_sql_aggregation(input_value, agg_ops)

    def _execute_sql_aggregation(
        self, input_value: DAGValue, agg_ops: Dict[str, tuple[str, str]]
    ) -> DAGValue:
        view_name = _register_table(self.table_env, input_value.data, "aggregate")
        select_exprs = [_quote_identifier(key) for key in self.group_keys]
        for alias, (function, column) in agg_ops.items():
            select_exprs.append(_flink_aggregate_expr(function, column, alias))

        query = (
            f"SELECT {', '.join(select_exprs)} "
            f"FROM {_quote_identifier(view_name)} "
            f"GROUP BY {', '.join(_quote_identifier(key) for key in self.group_keys)}"
        )
        return _sql_value(
            self.table_env,
            query,
            [*self.group_keys, *agg_ops.keys()],
            metadata={"aggregated": True},
        )

    def _execute_tiled_windowed_aggregation(self, input_value: DAGValue) -> DAGValue:
        """Compute time-windowed aggregations with the shared pandas tiling.

        Collects the input table and runs the same cumulative-tile -> windowed ->
        dedup pipeline the Spark and Ray engines use, so online and offline values
        stay consistent by construction. Requires no Flink time attribute and runs
        wherever PyFlink runs, at the cost of collecting the data (not
        distributed). This is the default windowing mode; ``native`` opts into the
        distributed Flink ``HOP`` path instead.
        """
        from feast.aggregation.tiling.orchestrator import apply_sawtooth_window_tiling
        from feast.aggregation.tiling.tile_subtraction import (
            convert_cumulative_to_windowed,
            deduplicate_keep_latest,
        )

        if not self.timestamp_col:
            raise ValueError(
                f"Flink node '{self.name}' requires a timestamp column for "
                "time-windowed aggregation, but none was provided."
            )
        for agg in self.aggregations:
            if agg.time_window is None:
                raise ValueError(
                    f"Flink node '{self.name}' mixes windowed and non-windowed "
                    f"aggregations; aggregation on column '{agg.column}' has no "
                    "time_window. Set time_window for all aggregations."
                )

        timestamp_col = self.timestamp_col
        hop_size = self.hop_size or timedelta(minutes=5)
        input_pdf = flink_table_to_pandas(input_value.data)

        window_to_aggs: Dict[timedelta, List[Aggregation]] = {}
        for agg in self.aggregations:
            if agg.time_window is not None:
                window_to_aggs.setdefault(agg.time_window, []).append(agg)

        feature_columns: List[str] = []
        windowed_pdfs: List[pd.DataFrame] = []
        for window_size, window_aggs in window_to_aggs.items():
            feature_columns.extend(
                agg.resolved_name(window_size) for agg in window_aggs
            )
            tiles_pdf = apply_sawtooth_window_tiling(
                df=input_pdf,
                aggregations=window_aggs,
                group_by_keys=self.group_keys,
                timestamp_col=timestamp_col,
                window_size=window_size,
                hop_size=hop_size,
            )
            if tiles_pdf.empty:
                continue
            windowed_pdf = convert_cumulative_to_windowed(
                tiles_df=tiles_pdf,
                entity_keys=self.group_keys,
                timestamp_col=timestamp_col,
                window_size=window_size,
                aggregations=window_aggs,
            )
            if not windowed_pdf.empty:
                windowed_pdfs.append(windowed_pdf)

        output_columns = [*self.group_keys, timestamp_col, *feature_columns]
        if self.created_timestamp_col:
            output_columns.append(self.created_timestamp_col)

        if not windowed_pdfs:
            final_pdf = pd.DataFrame(columns=output_columns)
        else:
            final_pdf = windowed_pdfs[0]
            join_keys = self.group_keys + [timestamp_col]
            for pdf in windowed_pdfs[1:]:
                final_pdf = pd.merge(
                    final_pdf, pdf, on=join_keys, how="outer", suffixes=("", "_dup")
                )
                final_pdf = final_pdf.loc[:, ~final_pdf.columns.str.endswith("_dup")]

            if timestamp_col in final_pdf.columns and not final_pdf.empty:
                final_pdf = deduplicate_keep_latest(
                    final_pdf, self.group_keys, timestamp_col
                )

            # Tiling drops the created timestamp; add back the latest per group.
            if (
                self.created_timestamp_col
                and self.created_timestamp_col in input_pdf.columns
                and not final_pdf.empty
            ):
                latest_created = (
                    input_pdf.groupby(self.group_keys)[self.created_timestamp_col]
                    .max()
                    .reset_index()
                )
                final_pdf = final_pdf.merge(
                    latest_created, on=self.group_keys, how="left"
                )

        flink_table = pandas_to_flink_table(self.table_env, final_pdf, self.split_num)
        return DAGValue(
            data=flink_table,
            format=DAGFormat.FLINK,
            metadata={"aggregated": True, "columns": output_columns, "tiled": True},
        )

    def _execute_windowed_aggregation(self, input_value: DAGValue) -> DAGValue:
        """Compute time-windowed aggregations with native Flink windowing TVFs.

        Each distinct ``time_window`` is evaluated with a ``HOP`` (sliding)
        window whose size is the window and whose slide is ``hop_size``
        (defaulting to 5 minutes), matching the sawtooth tiling produced by the
        Spark and Ray engines: a trailing-window value is emitted at every hop
        boundary, with ``window_end`` carried through as the event timestamp.
        The output is bounded to the tiling horizon (see ``_hop_window_query``)
        so the latest window the downstream dedup keeps is the one at the same
        cutoff the shared tiling path uses.

        Note: Flink windowing TVFs require the ``DESCRIPTOR`` column to be a
        time attribute; the upstream view must expose ``timestamp_col`` as a
        rowtime/watermarked attribute for this SQL to run on a real cluster.
        """
        if not self.timestamp_col:
            raise ValueError(
                f"Flink node '{self.name}' requires a timestamp column for "
                "time-windowed aggregation, but none was provided."
            )

        timestamp_col = self.timestamp_col
        hop_size = self.hop_size or timedelta(minutes=5)

        # Preserve definition order while grouping aggregations by window.
        window_to_aggs: Dict[timedelta, List[Aggregation]] = {}
        for agg in self.aggregations:
            window = agg.time_window
            if window is None:
                raise ValueError(
                    f"Flink node '{self.name}' mixes windowed and non-windowed "
                    f"aggregations; aggregation on column '{agg.column}' has no "
                    "time_window. Set time_window for all aggregations."
                )
            window_to_aggs.setdefault(window, []).append(agg)

        view_name = _register_table(self.table_env, input_value.data, "aggregate")

        window_queries: List[Tuple[List[str], str]] = [
            self._hop_window_query(view_name, timestamp_col, window, hop_size, aggs)
            for window, aggs in window_to_aggs.items()
        ]

        if len(window_queries) == 1:
            feature_columns, query = window_queries[0]
            return _sql_value(
                self.table_env,
                query,
                [*self.group_keys, timestamp_col, *feature_columns],
                metadata={"aggregated": True},
            )

        return self._join_window_results(timestamp_col, window_queries)

    def _hop_window_query(
        self,
        view_name: str,
        timestamp_col: str,
        window: timedelta,
        hop_size: timedelta,
        aggregations: List[Aggregation],
    ) -> Tuple[List[str], str]:
        """Build one HOP windowing query, returning (feature_columns, sql).

        ``HOP`` keeps emitting sliding windows after the last input hop (each
        trailing window drops the oldest events), so the window with the largest
        ``window_end`` can hold only the most recent event rather than every
        event in the trailing window. ``FlinkDedupNode`` keeps that largest
        ``window_end``, which would disagree with the shared tiling path. Bound
        the output to the tiling horizon -- the first hop boundary after the last
        event -- so dedup keeps the window ending there, matching tiling.

        Window ends land on hop boundaries, so ``window_end <= MAX(ts) + hop``
        keeps every boundary up to and including that horizon and drops the
        later, decaying windows.
        """
        feature_columns = [agg.resolved_name(window) for agg in aggregations]
        select_exprs = [_quote_identifier(key) for key in self.group_keys]
        select_exprs.append(f"window_end AS {_quote_identifier(timestamp_col)}")
        for agg in aggregations:
            select_exprs.append(
                _flink_aggregate_expr(
                    agg.function, agg.column, agg.resolved_name(window)
                )
            )

        group_by = ", ".join(
            [
                *(_quote_identifier(key) for key in self.group_keys),
                "window_start",
                "window_end",
            ]
        )
        horizon = (
            f"TIMESTAMPADD(SECOND, {int(hop_size.total_seconds())}, "
            f"(SELECT MAX({_quote_identifier(timestamp_col)}) "
            f"FROM {_quote_identifier(view_name)}))"
        )
        query = (
            f"SELECT {', '.join(select_exprs)} "
            f"FROM TABLE(HOP("
            f"TABLE {_quote_identifier(view_name)}, "
            f"DESCRIPTOR({_quote_identifier(timestamp_col)}), "
            f"{_flink_interval_seconds(hop_size)}, "
            f"{_flink_interval_seconds(window)})) "
            f"GROUP BY {group_by} "
            f"HAVING window_end <= {horizon}"
        )
        return feature_columns, query

    def _join_window_results(
        self, timestamp_col: str, window_queries: List[Tuple[List[str], str]]
    ) -> DAGValue:
        """Full-outer-join per-window HOP results on entity keys + timestamp.

        Different window sizes share the same hop grid, so their ``window_end``
        boundaries align; joining on (entity keys, timestamp) reproduces the
        outer-merge the Spark and Ray engines perform across windows.
        """
        join_keys = [*self.group_keys, timestamp_col]
        aliases: List[str] = []
        all_feature_columns: List[str] = []
        for feature_columns, query in window_queries:
            table = self.table_env.sql_query(query)
            alias = _register_table(self.table_env, table, "aggregate_window")
            aliases.append(alias)
            all_feature_columns.extend(feature_columns)

        def qualified(alias: str, column: str) -> str:
            return f"{_quote_identifier(alias)}.{_quote_identifier(column)}"

        select_exprs: List[str] = []
        for key in join_keys:
            coalesced = ", ".join(qualified(alias, key) for alias in aliases)
            select_exprs.append(f"COALESCE({coalesced}) AS {_quote_identifier(key)}")
        for (feature_columns, _), alias in zip(window_queries, aliases):
            for column in feature_columns:
                select_exprs.append(qualified(alias, column))

        from_clause = f"{_quote_identifier(aliases[0])}"
        for index in range(1, len(aliases)):
            current = aliases[index]
            prior = aliases[:index]
            on_conditions = []
            for key in join_keys:
                left = ", ".join(qualified(alias, key) for alias in prior)
                left_expr = (
                    f"COALESCE({left})" if len(prior) > 1 else qualified(prior[0], key)
                )
                on_conditions.append(f"{left_expr} = {qualified(current, key)}")
            from_clause += (
                f" FULL OUTER JOIN {_quote_identifier(current)} "
                f"ON {' AND '.join(on_conditions)}"
            )

        query = f"SELECT {', '.join(select_exprs)} FROM {from_clause}"
        return _sql_value(
            self.table_env,
            query,
            [*join_keys, *all_feature_columns],
            metadata={"aggregated": True},
        )


class FlinkDedupNode(DAGNode):
    def __init__(
        self,
        name: str,
        column_info: ColumnInfo,
        table_env: Any,
        split_num: int,
        inputs: Optional[List[DAGNode]] = None,
        keep: int = 1,
        streaming: bool = False,
    ) -> None:
        super().__init__(name, inputs=inputs)
        self.column_info = column_info
        self.table_env = table_env
        self.split_num = split_num
        self.keep = keep
        self.streaming = streaming

    def execute(self, context: ExecutionContext) -> DAGValue:
        input_value = self.get_single_input_value(context)
        input_value.assert_format(DAGFormat.FLINK)
        if self.keep > 1 and self.streaming:
            # Flink's streaming planner rejects DENSE_RANK. Send every row; the
            # online store merges duplicate events and trims to max_length.
            return input_value

        _require_sql(self.table_env, self.name)
        return self._execute_sql_dedup(input_value)

    def _execute_sql_dedup(self, input_value: DAGValue) -> DAGValue:
        columns = _get_columns(input_value)
        dedup_keys = (
            [ENTITY_ROW_ID]
            if ENTITY_ROW_ID in columns
            else self.column_info.join_keys_columns
        )
        dedup_keys = [key for key in dedup_keys if key in columns]
        if not dedup_keys:
            return input_value

        # With keep > 1, rank on the event timestamp alone with DENSE_RANK, so
        # duplicate rows of the same event share a rank instead of each
        # consuming a slot of `keep`.
        order_columns: List[Optional[str]] = [self.column_info.timestamp_column]
        if self.keep == 1:
            order_columns.append(self.column_info.created_timestamp_column)
        order_exprs = [
            f"{_quote_identifier(column)} DESC"
            for column in order_columns
            if column and column in columns
        ]
        if not order_exprs:
            order_exprs = [f"{_quote_identifier(dedup_keys[0])} ASC"]
        rank_fn = "ROW_NUMBER" if self.keep == 1 else "DENSE_RANK"

        view_name = _register_table(self.table_env, input_value.data, "dedup")
        select_columns = ", ".join(_quote_identifier(column) for column in columns)
        query = (
            f"SELECT {select_columns} FROM ("
            f"SELECT *, {rank_fn}() OVER ("
            f"PARTITION BY {', '.join(_quote_identifier(key) for key in dedup_keys)} "
            f"ORDER BY {', '.join(order_exprs)}"
            f") AS {_quote_identifier(DEDUP_ROW_NUMBER)} "
            f"FROM {_quote_identifier(view_name)}"
            f") WHERE {_quote_identifier(DEDUP_ROW_NUMBER)} <= {int(self.keep)}"
        )
        return _sql_value(
            self.table_env,
            query,
            columns,
            metadata={**(input_value.metadata or {}), "deduped": True},
        )


class FlinkTransformationNode(DAGNode):
    def __init__(
        self,
        name: str,
        transformation_fn: Callable[..., Any],
        table_env: Any,
        split_num: int,
        inputs: Optional[List[DAGNode]] = None,
    ) -> None:
        super().__init__(name, inputs=inputs)
        self.transformation_fn = transformation_fn
        self.table_env = table_env
        self.split_num = split_num

    def execute(self, context: ExecutionContext) -> DAGValue:
        input_values = self.get_input_values(context)
        for value in input_values:
            value.assert_format(DAGFormat.FLINK)

        input_tables = [value.data for value in input_values]
        transformed = self.transformation_fn(*input_tables)

        columns = _get_columns_from_schema(transformed)
        if columns is None:
            raise TypeError(
                "Flink transformations must return a PyFlink Table with a schema."
            )

        return DAGValue(
            data=transformed,
            format=DAGFormat.FLINK,
            metadata={"transformed": True, "columns": columns or []},
        )


class FlinkValidationNode(DAGNode):
    def __init__(
        self,
        name: str,
        expected_columns: dict[str, Optional[pa.DataType]],
        json_columns: Optional[Set[str]],
        table_env: Any,
        split_num: int,
        inputs: Optional[List[DAGNode]] = None,
    ) -> None:
        super().__init__(name, inputs=inputs)
        self.expected_columns = expected_columns
        self.json_columns = json_columns or set()
        self.table_env = table_env
        self.split_num = split_num

    def execute(self, context: ExecutionContext) -> DAGValue:
        input_value = self.get_single_input_value(context)
        input_value.assert_format(DAGFormat.FLINK)

        columns = _get_columns(input_value)
        missing = set(self.expected_columns.keys()) - set(columns)
        if missing:
            raise ValueError(
                f"[Validation: {self.name}] Missing expected columns: {missing}. "
                f"Actual columns: {sorted(columns)}"
            )
        if not self.json_columns:
            return DAGValue(
                data=input_value.data,
                format=DAGFormat.FLINK,
                metadata={**(input_value.metadata or {}), "validated": True},
            )

        raise NotImplementedError(
            "JSON value validation is not supported by FlinkComputeEngine without "
            "collecting data out of Flink. Validate JSON upstream in Flink SQL or "
            "disable JSON validation for this FeatureView."
        )


class FlinkOutputNode(DAGNode):
    def __init__(
        self,
        name: str,
        feature_view: Union[BatchFeatureView, FeatureView, StreamFeatureView],
        table_env: Any,
        split_num: int,
        write_output: bool,
        inputs: Optional[List[DAGNode]] = None,
    ) -> None:
        super().__init__(name, inputs=inputs)
        self.feature_view = feature_view
        self.table_env = table_env
        self.split_num = split_num
        self.write_output = write_output

    def execute(self, context: ExecutionContext) -> DAGValue:
        input_value = self.get_single_input_value(context)
        input_value.assert_format(DAGFormat.FLINK)
        output_value = self._drop_internal_columns(input_value)
        output_table = output_value.data
        if not self.write_output:
            return output_value

        columns = _get_columns(output_value)
        batch_size = context.repo_config.materialization_config.online_write_batch_size
        if self.feature_view.online:
            join_key_to_value_type = {
                entity.name: entity.dtype.to_value_type()
                for entity in self.feature_view.entity_columns
            }
        else:
            join_key_to_value_type = {}

        for output_arrow in flink_table_to_arrow_batches(
            output_table,
            columns,
            batch_size,
        ):
            if output_arrow.num_rows == 0:
                continue

            if self.feature_view.online:
                arrow_batches = (
                    [output_arrow]
                    if batch_size is None
                    else output_arrow.to_batches(max_chunksize=batch_size)
                )
                for batch in arrow_batches:
                    rows_to_write = _convert_arrow_to_proto(
                        batch, self.feature_view, join_key_to_value_type
                    )
                    write_rows_to_online_store(
                        context.online_store,
                        config=context.repo_config,
                        feature_view=self.feature_view,
                        data=rows_to_write,
                        progress=lambda x: None,
                    )

            if self.feature_view.offline:
                context.offline_store.offline_write_batch(
                    config=context.repo_config,
                    feature_view=self.feature_view,
                    table=output_arrow,
                    progress=lambda x: None,
                )

        return output_value

    def _drop_internal_columns(self, input_value: DAGValue) -> DAGValue:
        columns = _get_columns(input_value)
        output_columns = [column for column in columns if column != ENTITY_ROW_ID]
        if output_columns == columns:
            return input_value

        _require_sql(self.table_env, self.name)
        view_name = _register_table(self.table_env, input_value.data, "output")
        query = (
            f"SELECT {', '.join(_quote_identifier(column) for column in output_columns)} "
            f"FROM {_quote_identifier(view_name)}"
        )
        return _sql_value(
            self.table_env,
            query,
            output_columns,
            metadata={**(input_value.metadata or {}), "output_cleaned": True},
        )
