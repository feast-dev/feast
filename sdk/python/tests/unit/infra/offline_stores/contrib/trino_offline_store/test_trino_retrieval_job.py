import re
from datetime import date, datetime, timezone
from typing import Optional
from unittest.mock import MagicMock

import pandas as pd
import pytest

from feast.errors import InvalidEntityType
from feast.infra.offline_stores.contrib.trino_offline_store.trino import (
    TrinoRetrievalJob,
    _get_entity_df_event_timestamp_range,
    _upload_entity_df_and_get_entity_schema,
)
from feast.infra.offline_stores.file_source import SavedDatasetFileStorage

TEMP_TABLE = "memory.feast.entity_df_tmp"


def _job(client: MagicMock, temp_table: Optional[str] = None) -> TrinoRetrievalJob:
    config = MagicMock()
    config.offline_store.dataset = "feast"
    client.catalog = "memory"
    return TrinoRetrievalJob(
        query="SELECT 1",
        client=client,
        config=config,
        full_feature_names=False,
        temp_table=temp_table,
    )


def test_to_trino_defaults_to_a_dated_historical_table() -> None:
    client = MagicMock()

    destination = _job(client).to_trino()

    today = date.today().strftime("%Y%m%d")
    assert destination is not None
    assert re.fullmatch(
        rf"memory\.feast\.historical_{today}_[0-9a-f-]{{7}}", destination
    )
    client.execute_query.assert_called_once_with(
        query_text=f"CREATE TABLE {destination} AS (SELECT 1)"
    )


def test_persist_rejects_non_trino_storage() -> None:
    client = MagicMock()

    with pytest.raises(ValueError, match="not a `SavedDatasetTrinoStorage`"):
        _job(client).persist(storage=SavedDatasetFileStorage(path="data.parquet"))

    client.execute_query.assert_not_called()


def test_failing_to_drop_the_temp_table_is_logged_not_raised(
    caplog: pytest.LogCaptureFixture,
) -> None:
    client = MagicMock()
    client.execute_query.side_effect = [None, RuntimeError("trino is down")]

    _job(client, temp_table=TEMP_TABLE).to_trino(destination_table="memory.feast.out")

    assert f"Failed to drop temporary entity table {TEMP_TABLE}" in caplog.text


def test_entity_df_of_an_unsupported_type_is_rejected() -> None:
    with pytest.raises(InvalidEntityType):
        _upload_entity_df_and_get_entity_schema(
            client=MagicMock(), table_name=TEMP_TABLE, entity_df=[1], connector={}
        )
    with pytest.raises(InvalidEntityType):
        _get_entity_df_event_timestamp_range(
            entity_df=[1],
            entity_df_event_timestamp_col="event_timestamp",
            client=MagicMock(),
        )


def test_entity_df_timestamp_range_parses_string_timestamps_as_utc() -> None:
    entity_df = pd.DataFrame(
        {"event_timestamp": ["2025-01-02T00:00:00Z", "2025-01-01T00:00:00Z"]}
    )

    assert _get_entity_df_event_timestamp_range(
        entity_df=entity_df,
        entity_df_event_timestamp_col="event_timestamp",
        client=MagicMock(),
    ) == (
        datetime(2025, 1, 1, tzinfo=timezone.utc),
        datetime(2025, 1, 2, tzinfo=timezone.utc),
    )
