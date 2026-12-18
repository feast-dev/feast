from __future__ import annotations

import json
import signal
import threading
from dataclasses import dataclass
from enum import Enum
from typing import Any, Callable, Dict, Iterator, List, Optional, Sequence

import numpy as np
import pandas as pd
import pyarrow as pa
import trino
import trino.auth
from trino.dbapi import Cursor
from trino.exceptions import TrinoQueryError

from feast.infra.offline_stores.contrib.trino_offline_store.trino_type_map import (
    trino_to_pa_value_type,
)
from feast.utils import _utc_now


class QueryStatus(Enum):
    PENDING = 0
    RUNNING = 1
    ERROR = 2
    COMPLETED = 3
    CANCELLED = 4


class Trino:
    def __init__(
        self,
        host: str,
        port: int,
        user: str,
        catalog: str,
        source: Optional[str],
        http_scheme: str,
        verify: bool,
        extra_credential: Optional[str],
        auth: Optional[trino.auth.Authentication],
    ):
        self.host = host
        self.port = port
        self.user = user
        self.catalog = catalog
        self.source = source
        self.http_scheme = http_scheme
        self.verify = verify
        self.extra_credential = extra_credential
        self.auth = auth
        self._cursor: Optional[Cursor] = None

    def get_cursor(self) -> Cursor:
        """Return the client's shared DB-API Cursor for Trino queries."""
        if self._cursor is None:
            self._cursor = self.new_cursor()
        return self._cursor

    def new_cursor(self) -> Cursor:
        """Open a new connection and return its cursor, independent of the shared one."""
        headers = (
            {trino.constants.HEADER_EXTRA_CREDENTIAL: self.extra_credential}
            if self.extra_credential
            else {}
        )
        return trino.dbapi.connect(
            host=self.host,
            port=self.port,
            user=self.user,
            catalog=self.catalog,
            source=self.source,
            http_scheme=self.http_scheme,
            verify=self.verify,
            auth=self.auth,
            http_headers=headers,
        ).cursor()

    def _get_cursor(self) -> Cursor:
        return self.get_cursor()

    def create_query(self, query_text: str) -> Query:
        """
        Create a Query object without executing it.
        """
        return Query(query_text=query_text, cursor=self._get_cursor())

    def execute_query(self, query_text: str) -> Results:
        """
        Create a Query object and execute it.
        """
        query = Query(query_text=query_text, cursor=self._get_cursor())
        return query.execute()


class Query(object):
    def __init__(self, query_text: str, cursor: Cursor):
        self.query_text = query_text
        self.status = QueryStatus.PENDING
        self._cursor = cursor

        if threading.current_thread() is threading.main_thread():
            signal.signal(signal.SIGINT, self.cancel)
            signal.signal(signal.SIGTERM, self.cancel)

    def execute(self) -> Results:
        try:
            self.status = QueryStatus.RUNNING
            start_time = _utc_now()

            self._cursor.execute(operation=self.query_text)
            rows = self._cursor.fetchall()

            end_time = _utc_now()
            self.execution_time = end_time - start_time
            self.status = QueryStatus.COMPLETED

            query = self._cursor._query
            assert query is not None, "Cursor query should not be None after execute"
            return Results(data=rows, columns=query.columns)
        except TrinoQueryError as error:
            self.status = QueryStatus.ERROR
            raise error
        finally:
            self.close()

    def close(self):
        self._cursor.close()

    def cancel(self, *args):
        if self.status != QueryStatus.COMPLETED:
            self._cursor.cancel()
            self.status = QueryStatus.CANCELLED
        self.close()


@dataclass
class Results:
    """Class for keeping track of the results of a Trino query"""

    data: List[List[Any]]
    columns: List[Dict]

    @property
    def columns_names(self) -> List[str]:
        return [column["name"] for column in self.columns]

    @property
    def schema(self) -> Dict[str, str]:
        return {column["name"]: column["type"] for column in self.columns}

    @property
    def pyarrow_schema(self) -> pa.Schema:
        return pa.schema(
            [
                pa.field(column["name"], trino_to_pa_value_type(column["type"]))
                for column in self.columns
            ]
        )

    def to_dataframe(self) -> pd.DataFrame:
        df = pd.DataFrame(data=self.data, columns=self.columns_names)
        for col_name, col_type in self.schema.items():
            if col_type.startswith("timestamp"):
                df[col_name] = pd.to_datetime(df[col_name])
        return df.fillna(np.nan)


def _to_json_string(value: Any) -> Any:
    """Serialize Trino ``map`` (dict) and ``row`` (tuple) values, which have no Feast type, as JSON.

    Lists are converted element-wise, so arrays of maps or rows become lists of JSON strings.
    """
    if isinstance(value, dict):
        return json.dumps({str(k): v for k, v in value.items()}, default=str)
    if isinstance(value, tuple):
        return json.dumps(list(value), default=str)
    if isinstance(value, list):
        return [_to_json_string(item) for item in value]
    return value


def _holds_strings(pa_type: pa.DataType) -> bool:
    """Whether a column of this type stores strings, directly or in (nested) lists."""
    return pa.types.is_string(pa_type) or (
        pa.types.is_list(pa_type) and _holds_strings(pa_type.value_type)
    )


def _column_to_arrow(values: List[Any], pa_type: pa.DataType) -> pa.Array:
    if _holds_strings(pa_type):
        return pa.array([_to_json_string(value) for value in values], type=pa_type)
    return pa.array(values, type=pa_type)


def rows_to_record_batch(
    rows: Sequence[Sequence[Any]], schema: pa.Schema
) -> pa.RecordBatch:
    """Convert a chunk of Trino result rows into a RecordBatch with the given schema."""
    return pa.RecordBatch.from_arrays(
        [
            _column_to_arrow([row[index] for row in rows], field.type)
            for index, field in enumerate(schema)
        ],
        schema=schema,
    )


DEFAULT_BATCH_SIZE = 10000


def _schema_from_description(description: Sequence[Sequence[Any]]) -> pa.Schema:
    return pa.schema(
        [
            pa.field(str(column[0]), trino_to_pa_value_type(str(column[1])))
            for column in description
        ]
    )


def _query_batches(
    client: Trino,
    query_text: str,
    batch_size: int,
    on_close: Callable[[], None],
) -> Iterator[pa.RecordBatch]:
    """Run a query on its own connection, yield an empty batch carrying its schema, then its results.

    On exhaustion, close, garbage collection, or failure, the query is canceled and its
    connection closed before ``on_close`` runs.
    """
    try:
        cursor = client.new_cursor()
        try:
            cursor.execute(query_text)
            schema = _schema_from_description(cursor.description or [])
            yield pa.RecordBatch.from_pylist([], schema=schema)
            while rows := cursor.fetchmany(batch_size):
                yield rows_to_record_batch(rows, schema)
        finally:
            try:
                cursor.close()
            finally:
                cursor.connection.close()
    finally:
        on_close()


def stream_trino_arrow_batches(
    client: Trino,
    query_text: str,
    batch_size: int = DEFAULT_BATCH_SIZE,
    on_close: Callable[[], None] = lambda: None,
) -> pa.RecordBatchReader:
    """Execute a query and stream its results as PyArrow RecordBatches of up to ``batch_size`` rows.

    The query runs before this returns, so query errors are raised here. It runs on its own
    connection, so closing the reader cancels only this query, never one on the client's shared
    cursor. ``on_close`` runs once the query is finished or canceled.

    Only one batch is held in Python memory at a time. Call ``read_all()`` on the returned
    reader to collect the full result into a ``pyarrow.Table``, which works for empty results too.
    """
    batches = _query_batches(client, query_text, batch_size, on_close)
    schema = next(batches).schema
    return pa.RecordBatchReader.from_batches(schema, batches)
