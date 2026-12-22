from unittest.mock import MagicMock, patch

import pandas as pd
from psycopg.types.json import Jsonb

from feast.infra.utils.postgres.connection_utils import df_to_postgres_table
from feast.infra.utils.postgres.postgres_config import PostgreSQLConfig


@patch("feast.infra.utils.postgres.connection_utils._get_conn")
def test_df_to_postgres_table_writes_dicts_as_jsonb(mock_get_conn):
    mock_cursor = MagicMock()
    mock_conn = mock_get_conn.return_value.__enter__.return_value
    mock_conn.cursor.return_value.__enter__.return_value = mock_cursor
    df = pd.DataFrame(
        {
            "driver_id": [1001],
            "driver_profile": [{"name": "driver_1001", "age": "30"}],
            "driver_config": ['{"max_distance_km": 50}'],
        }
    )

    df_to_postgres_table(
        PostgreSQLConfig(host="localhost", database="feast", user="u", password="p"),
        df,
        "drivers",
    )

    create_sql = mock_cursor.execute.call_args.args[0]
    assert '"driver_profile" jsonb' in create_sql
    [[driver_id, profile, config]] = mock_cursor.executemany.call_args.args[1]
    assert driver_id == 1001
    assert isinstance(profile, Jsonb)
    assert profile.obj == {"name": "driver_1001", "age": "30"}
    assert config == '{"max_distance_km": 50}'
