from datetime import date, datetime, timedelta
from typing import Any, Dict, List
from unittest.mock import MagicMock
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import pytest

from feast.infra.offline_stores.contrib.trino_offline_store.connectors.upload import (
    format_datetime,
    format_pandas_row,
    pyarrow_schema_from_dataframe,
    upload_pandas_dataframe_to_trino,
)

TABLE = "memory.feast.entity_df"
NEW_YORK = ZoneInfo("America/New_York")


def _uploaded_queries(
    df: pd.DataFrame, connector: Dict[str, str], **kwargs: Any
) -> List[str]:
    client = MagicMock()
    upload_pandas_dataframe_to_trino(
        client=client, df=df, table=TABLE, connector_args=connector, **kwargs
    )
    return [
        " ".join(call.args[0].split()) for call in client.execute_query.call_args_list
    ]


def test_format_pandas_row_renders_each_value_as_a_sql_literal() -> None:
    df = pd.DataFrame(
        {
            "ids": [[1, 2], None],
            "arr": [np.array([3, 4]), np.array([5])],
            "tup": [(6,), (7, 8)],
            "ts": [datetime(2025, 1, 1, 10, tzinfo=NEW_YORK), None],
            "flag": [True, False],
            "name": ["o'brien", None],
            "n": [1, 2],
        }
    )

    assert format_pandas_row(df) == (
        "(ARRAY[1, 2],ARRAY[3, 4],ARRAY[6],TIMESTAMP '2025-01-01 15:00:00.000000',TRUE,'o''brien',1),"
        "(NULL,ARRAY[5],ARRAY[7, 8],NULL,FALSE,NULL,2)"
    )


def test_format_pandas_row_renders_dates() -> None:
    df = pd.DataFrame({"d": [date(2025, 1, 2)]})

    assert format_pandas_row(df) == "(DATE '2025-01-02')"


def test_format_datetime_converts_aware_datetimes_to_utc() -> None:
    assert format_datetime(datetime(2025, 1, 1, 10, tzinfo=NEW_YORK)) == (
        "2025-01-01 15:00:00.000000"
    )
    assert format_datetime(datetime(2025, 1, 1, 10)) == "2025-01-01 10:00:00.000000"


def test_unsupported_column_type_is_rejected() -> None:
    df = pd.DataFrame({"td": [timedelta(days=1)]})

    with pytest.raises(ValueError, match="Not supported type 'duration\\[ns\\]'"):
        pyarrow_schema_from_dataframe(df)


def test_upload_creates_table_then_inserts_in_batches() -> None:
    df = pd.DataFrame({"driver_id": [1, 2, 3]})

    queries = _uploaded_queries(df, {"type": "memory"}, batch_size=2)

    assert queries == [
        f"CREATE TABLE IF NOT EXISTS {TABLE} ( driver_id bigint )",
        f"INSERT INTO {TABLE} (driver_id) VALUES (1),(2)",
        f"INSERT INTO {TABLE} (driver_id) VALUES (3)",
    ]


def test_upload_to_hive_sets_file_format() -> None:
    df = pd.DataFrame({"driver_id": [1]})

    queries = _uploaded_queries(df, {"type": "hive", "file_format": "orc"})

    assert queries[0] == (
        f"CREATE TABLE IF NOT EXISTS {TABLE} ( driver_id bigint ) WITH (format = 'orc')"
    )


@pytest.mark.parametrize(
    "connector, message",
    [
        ({"type": "kafka"}, "does not support CREATE TABLE"),
        ({"type": "iceberg"}, "needs the argument 'file_format'"),
        ({"type": "kudu"}, "is not yet supported"),
        ({"type": "not_a_connector"}, "is not part of the connectors"),
    ],
)
def test_upload_rejects_connectors_it_cannot_create_tables_with(
    connector: Dict[str, str], message: str
) -> None:
    client = MagicMock()

    with pytest.raises(ValueError, match=message):
        upload_pandas_dataframe_to_trino(
            client=client,
            df=pd.DataFrame({"driver_id": [1]}),
            table=TABLE,
            connector_args=connector,
        )

    client.execute_query.assert_not_called()
