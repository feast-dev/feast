import json
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, List, Sequence, Tuple
from unittest.mock import MagicMock, patch
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.compute as pc
import pytest
from trino.exceptions import TrinoConnectionError, TrinoQueryError
from trino.types import NamedRowTuple

from feast.infra.offline_stores.contrib.trino_offline_store.trino import (
    TrinoRetrievalJob,
)
from feast.infra.offline_stores.contrib.trino_offline_store.trino_queries import (
    rows_to_record_batch,
    stream_trino_arrow_batches,
)

TEMP_TABLE = "memory.feast.entity_df_tmp"


def _mock_client(
    description: Sequence[Tuple[str, str]], rows: List[List[Any]], batch_size: int
) -> Tuple[MagicMock, MagicMock]:
    cursor = MagicMock()
    cursor.description = [
        (name, type_, None, None, None, None, None) for name, type_ in description
    ]
    chunks = [rows[i : i + batch_size] for i in range(0, len(rows), batch_size)]
    cursor.fetchmany.side_effect = [*chunks, []]
    client = MagicMock()
    client.new_cursor.return_value = cursor
    return client, cursor


def _job(client: MagicMock) -> TrinoRetrievalJob:
    return TrinoRetrievalJob(
        query="SELECT * FROM features",
        client=client,
        config=MagicMock(),
        full_feature_names=False,
        temp_table=TEMP_TABLE,
    )


def _drop_temp_table_calls(client: MagicMock) -> int:
    return sum(
        f"DROP TABLE IF EXISTS {TEMP_TABLE}" in str(call)
        for call in client.execute_query.call_args_list
    )


class TestRowsToRecordBatch:
    def test_keeps_nullable_integers_as_integers(self) -> None:
        schema = pa.schema([pa.field("id", pa.int64()), pa.field("count", pa.int32())])

        batch = rows_to_record_batch([[1, None], [2, 7]], schema)

        assert batch.schema == schema
        assert batch.column("count").to_pylist() == [None, 7]

    def test_converts_time_zone_aware_timestamps_to_utc(self) -> None:
        schema = pa.schema([pa.field("ts", pa.timestamp("us", tz="UTC"))])
        new_york = datetime(2025, 1, 1, 10, tzinfo=ZoneInfo("America/New_York"))

        batch = rows_to_record_batch([[new_york], [None]], schema)

        assert batch.column("ts").to_pylist() == [
            datetime(2025, 1, 1, 15, tzinfo=timezone.utc),
            None,
        ]

    def test_serializes_maps_and_rows_as_json(self) -> None:
        schema = pa.schema([pa.field("m", pa.string()), pa.field("r", pa.string())])
        row = NamedRowTuple([1, "z"], ["a", "b"], ["integer", "varchar"])

        batch = rows_to_record_batch([[{"k": 1}, row], [None, None]], schema)

        assert json.loads(batch.column("m")[0].as_py()) == {"k": 1}
        assert json.loads(batch.column("r")[0].as_py()) == [1, "z"]
        assert batch.column("m")[1].as_py() is None

    def test_serializes_maps_and_rows_inside_arrays_as_json(self) -> None:
        schema = pa.schema(
            [
                pa.field("rows", pa.list_(pa.string())),
                pa.field("maps", pa.list_(pa.list_(pa.string()))),
            ]
        )
        row = NamedRowTuple([1], ["x"], ["integer"])

        batch = rows_to_record_batch(
            [[[row, None], [[{"k": 1}]]], [None, [None, []]]], schema
        )

        assert batch.column("rows").to_pylist() == [["[1]", None], None]
        assert batch.column("maps").to_pylist() == [[['{"k": 1}']], [None, []]]

    def test_keeps_decimal_precision(self) -> None:
        schema = pa.schema([pa.field("amount", pa.decimal128(10, 2))])

        batch = rows_to_record_batch([[Decimal("1.25")]], schema)

        assert batch.column("amount").to_pylist() == [Decimal("1.25")]


class TestStreamTrinoArrowBatches:
    def test_yields_batches_of_at_most_batch_size_and_closes_cursor(self) -> None:
        client, cursor = _mock_client(
            [("id", "bigint")], [[i] for i in range(5)], batch_size=2
        )

        batches = list(stream_trino_arrow_batches(client, "SELECT id", batch_size=2))

        assert [batch.num_rows for batch in batches] == [2, 2, 1]
        cursor.fetchmany.assert_called_with(2)
        cursor.close.assert_called_once()

    def test_read_all_on_empty_result_keeps_schema(self) -> None:
        client, _ = _mock_client([("id", "bigint"), ("ts", "timestamp(3)")], [], 10)

        table = stream_trino_arrow_batches(client, "SELECT id, ts").read_all()

        assert table.num_rows == 0
        assert table.schema == pa.schema(
            [pa.field("id", pa.int64()), pa.field("ts", pa.timestamp("us"))]
        )

    def test_closes_cursor_when_query_fails(self) -> None:
        client, cursor = _mock_client([("id", "bigint")], [], 10)
        cursor.execute.side_effect = TrinoQueryError({"message": "boom"})

        with pytest.raises(TrinoQueryError):
            stream_trino_arrow_batches(client, "SELECT id")

        cursor.close.assert_called_once()

    def test_closes_cursor_when_column_type_is_unsupported(self) -> None:
        client, cursor = _mock_client([("id", "uuid")], [], 10)

        with pytest.raises(KeyError):
            stream_trino_arrow_batches(client, "SELECT id")

        cursor.close.assert_called_once()
        cursor.connection.close.assert_called_once()

    def test_on_close_runs_after_cursor_and_connection_close(self) -> None:
        client, cursor = _mock_client([("id", "bigint")], [[1]], 10)
        events: List[str] = []
        cursor.close.side_effect = lambda: events.append("cursor")
        cursor.connection.close.side_effect = lambda: events.append("connection")

        stream_trino_arrow_batches(
            client, "SELECT id", on_close=lambda: events.append("on_close")
        ).read_all()

        assert events == ["cursor", "connection", "on_close"]

    def test_on_close_runs_when_query_fails(self) -> None:
        client, cursor = _mock_client([("id", "bigint")], [], 10)
        cursor.execute.side_effect = TrinoQueryError({"message": "boom"})
        on_close = MagicMock()

        with pytest.raises(TrinoQueryError):
            stream_trino_arrow_batches(client, "SELECT id", on_close=on_close)

        on_close.assert_called_once()

    def test_connection_and_on_close_still_run_when_cancel_fails(self) -> None:
        client, cursor = _mock_client([("id", "bigint")], [[1]], 10)
        cursor.close.side_effect = TrinoConnectionError("cancel failed")
        on_close = MagicMock()

        with pytest.raises(TrinoConnectionError):
            stream_trino_arrow_batches(
                client, "SELECT id", on_close=on_close
            ).read_all()

        cursor.connection.close.assert_called_once()
        on_close.assert_called_once()

    def test_on_close_still_runs_when_closing_the_connection_fails(self) -> None:
        client, cursor = _mock_client([("id", "bigint")], [[1]], 10)
        cursor.connection.close.side_effect = TrinoConnectionError("close failed")
        on_close = MagicMock()

        with pytest.raises(TrinoConnectionError):
            stream_trino_arrow_batches(
                client, "SELECT id", on_close=on_close
            ).read_all()

        on_close.assert_called_once()

    def test_on_close_runs_when_opening_the_connection_fails(self) -> None:
        client, _ = _mock_client([("id", "bigint")], [], 10)
        client.new_cursor.side_effect = TrinoConnectionError("unreachable")
        on_close = MagicMock()

        with pytest.raises(TrinoConnectionError):
            stream_trino_arrow_batches(client, "SELECT id", on_close=on_close)

        on_close.assert_called_once()

    def test_uses_its_own_connection_not_the_shared_cursor(self) -> None:
        client, cursor = _mock_client([("id", "bigint")], [[1]], 10)

        stream_trino_arrow_batches(client, "SELECT id").read_all()

        client.get_cursor.assert_not_called()
        cursor.connection.close.assert_called_once()


class TestTrinoRetrievalJobBatches:
    def test_to_arrow_collects_all_batches(self) -> None:
        client, cursor = _mock_client(
            [("driver_id", "bigint"), ("conv_rate", "double")],
            [[i, None if i % 2 else i / 10] for i in range(25000)],
            batch_size=10000,
        )

        table = _job(client).to_arrow()

        assert table.num_rows == 25000
        assert table.schema.field("driver_id").type == pa.int64()
        assert cursor.fetchmany.call_count == 4
        assert _drop_temp_table_calls(client) == 1

    def test_to_df_returns_pandas_with_nan_for_null_floats(self) -> None:
        client, _ = _mock_client(
            [("driver_id", "bigint"), ("conv_rate", "double")],
            [[1, 0.5], [2, None]],
            batch_size=10000,
        )

        df = _job(client).to_df()

        assert df["driver_id"].tolist() == [1, 2]
        assert df["conv_rate"].isna().tolist() == [False, True]

    def test_to_arrow_batches_drops_temp_table_only_after_last_batch(self) -> None:
        client, _ = _mock_client(
            [("driver_id", "bigint")], [[i] for i in range(5)], batch_size=2
        )
        batches = _job(client).to_arrow_batches(batch_size=2)

        sizes = []
        for table in batches:
            assert _drop_temp_table_calls(client) == 0
            sizes.append(table.num_rows)

        assert sizes == [2, 2, 1]
        assert _drop_temp_table_calls(client) == 1

    def test_abandoned_stream_cancels_query_before_dropping_temp_table(self) -> None:
        client, cursor = _mock_client(
            [("driver_id", "bigint")], [[i] for i in range(5)], batch_size=2
        )
        events = []
        cursor.close.side_effect = lambda: events.append("cancel")
        client.execute_query.side_effect = lambda query: events.append(query)
        batches = _job(client).to_arrow_batches(batch_size=2)

        next(batches)
        del batches

        assert events == ["cancel", f"DROP TABLE IF EXISTS {TEMP_TABLE}"]

    def test_temp_table_is_dropped_when_cancel_fails(self) -> None:
        client, cursor = _mock_client([("driver_id", "bigint")], [[1]], batch_size=2)
        cursor.close.side_effect = TrinoConnectionError("cancel failed")

        with pytest.raises(TrinoConnectionError):
            _job(client).to_arrow()

        cursor.connection.close.assert_called_once()
        assert _drop_temp_table_calls(client) == 1

    def test_unread_reader_cancels_query_and_drops_temp_table_when_discarded(
        self,
    ) -> None:
        client, cursor = _mock_client(
            [("driver_id", "bigint")], [[i] for i in range(5)], batch_size=2
        )
        job = _job(client)
        reader = job.to_arrow_reader(batch_size=2)

        del reader

        cursor.close.assert_called_once()
        assert _drop_temp_table_calls(client) == 1

    def test_on_demand_feature_views_fall_back_to_to_arrow(self) -> None:
        client, _ = _mock_client(
            [("driver_id", "bigint")], [[i] for i in range(3)], batch_size=10000
        )
        odfv = MagicMock()
        odfv.name = "doubled"
        odfv.transform_arrow.side_effect = lambda table, _: pa.table(
            {"driver_id_x2": pc.multiply(table["driver_id"], 2)}
        )
        job = TrinoRetrievalJob(
            query="SELECT * FROM features",
            client=client,
            config=MagicMock(),
            full_feature_names=False,
            on_demand_feature_views=[odfv],
        )

        with patch.object(job, "to_arrow", wraps=job.to_arrow) as to_arrow:
            tables = list(job.to_arrow_batches(batch_size=2))

        to_arrow.assert_called_once()
        assert [t.column("driver_id_x2").to_pylist() for t in tables] == [[0, 2], [4]]

    def test_to_pandas_batches(self) -> None:
        client, _ = _mock_client(
            [("driver_id", "bigint")], [[i] for i in range(3)], batch_size=2
        )

        dfs = list(_job(client).to_pandas_batches(batch_size=2))

        assert [df["driver_id"].tolist() for df in dfs] == [[0, 1], [2]]


class TestTrinoRetrievalJobArrowReader:
    def test_query_errors_are_raised_eagerly_and_drop_temp_table(self) -> None:
        client, cursor = _mock_client([("driver_id", "bigint")], [], batch_size=2)
        cursor.execute.side_effect = TrinoQueryError({"message": "boom"})

        with pytest.raises(TrinoQueryError):
            _job(client).to_arrow_reader()

        assert _drop_temp_table_calls(client) == 1

    def test_empty_result_keeps_schema_and_drops_temp_table(self) -> None:
        client, _ = _mock_client([("driver_id", "bigint")], [], batch_size=2)

        reader = _job(client).to_arrow_reader()

        assert reader.read_all().schema == pa.schema(
            [pa.field("driver_id", pa.int64())]
        )
        assert _drop_temp_table_calls(client) == 1
