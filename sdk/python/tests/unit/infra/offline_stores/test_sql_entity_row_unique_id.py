"""The SQL point-in-time join templates identify each entity row by its join key
values and event timestamp. Rows whose values concatenate to the same string,
such as driver_id=1, customer_id=12 and driver_id=11, customer_id=2, must still
get their own feature values. Source rows that tie on the event (and created)
timestamp must not repeat an entity row, and source rows without a created
timestamp must not be lost."""

import re
from typing import Optional

import duckdb
import pytest

from feast.infra.offline_stores import offline_utils
from feast.infra.offline_stores.offline_utils import FeatureViewQueryContext

# Templates whose rendered query DuckDB can run.
DUCKDB_RUNNABLE_TEMPLATE_MODULES = [
    "feast.infra.offline_stores.redshift",
    "feast.infra.offline_stores.contrib.athena_offline_store.athena",
    "feast.infra.offline_stores.contrib.postgres_offline_store.postgres",
    "feast.infra.offline_stores.contrib.trino_offline_store.trino",
    "feast.infra.offline_stores.contrib.clickhouse_offline_store.clickhouse",
]

# Databases that put nulls first when they sort in descending order.
NULLS_FIRST_ON_DESC_MODULES = [
    "feast.infra.offline_stores.redshift",
    "feast.infra.offline_stores.contrib.postgres_offline_store.postgres",
]

# Templates that use SQL DuckDB does not support (ASOF ... MATCH_CONDITION,
# CREATE TEMP TABLE with backticks, Spark temp views, N1QL).
OTHER_TEMPLATE_MODULES = [
    "feast.infra.offline_stores.bigquery",
    "feast.infra.offline_stores.snowflake",
    "feast.infra.offline_stores.contrib.spark_offline_store.spark",
    "feast.infra.offline_stores.contrib.couchbase_offline_store.couchbase",
]


def _render(query_template: str, created_timestamp_column: Optional[str] = None) -> str:
    context = FeatureViewQueryContext(
        name="trips",
        ttl=0,
        entities=["driver_id", "customer_id"],
        features=["trips"],
        field_mapping={},
        timestamp_field="event_timestamp",
        created_timestamp_column=created_timestamp_column,
        table_subquery="(SELECT * FROM feature_table)",
        entity_selections=["driver_id AS driver_id", "customer_id AS customer_id"],
        min_event_timestamp=None,
        max_event_timestamp="2025-01-03T00:00:00",
        date_partition_column=None,
        timestamp_field_type=None,
    )
    return offline_utils.build_point_in_time_query(
        [context],
        left_table_query_string="entity_df",
        entity_df_event_timestamp_col="event_timestamp",
        entity_df_columns={
            "driver_id": None,
            "customer_id": None,
            "event_timestamp": None,
        }.keys(),
        query_template=query_template,
    )


@pytest.mark.parametrize("module_name", DUCKDB_RUNNABLE_TEMPLATE_MODULES)
def test_entity_rows_with_colliding_key_strings_keep_their_own_features(
    module_name,
):
    module = pytest.importorskip(module_name)
    con = duckdb.connect()
    # Athena and Trino parse the event timestamp bounds with this function.
    con.execute("CREATE MACRO from_iso8601_timestamp(s) AS CAST(s AS TIMESTAMP)")
    con.execute(
        "CREATE TABLE entity_df AS SELECT * FROM (VALUES "
        "(1, 12, TIMESTAMP '2025-01-02 00:00:00'), "
        "(11, 2, TIMESTAMP '2025-01-02 00:00:00')"
        ") AS t(driver_id, customer_id, event_timestamp)"
    )
    con.execute(
        "CREATE TABLE feature_table AS SELECT * FROM (VALUES "
        "(1, 12, TIMESTAMP '2025-01-01 00:00:00', 100), "
        "(11, 2, TIMESTAMP '2025-01-01 00:00:00', 200)"
        ") AS t(driver_id, customer_id, event_timestamp, trips)"
    )

    df = con.execute(_render(module.MULTIPLE_FEATURE_VIEW_POINT_IN_TIME_JOIN)).df()

    rows = sorted(zip(df["driver_id"], df["customer_id"], df["trips"]))
    assert rows == [(1, 12, 100), (11, 2, 200)]


@pytest.mark.parametrize("created_timestamp_column", [None, "created_ts"])
@pytest.mark.parametrize("module_name", DUCKDB_RUNNABLE_TEMPLATE_MODULES)
def test_source_rows_tied_on_timestamps_return_one_row_per_entity_row(
    module_name, created_timestamp_column
):
    module = pytest.importorskip(module_name)
    con = duckdb.connect()
    con.execute("CREATE MACRO from_iso8601_timestamp(s) AS CAST(s AS TIMESTAMP)")
    con.execute(
        "CREATE TABLE entity_df AS SELECT * FROM (VALUES "
        "(1, 12, TIMESTAMP '2025-01-02 00:00:00'), "
        "(11, 2, TIMESTAMP '2025-01-02 00:00:00')"
        ") AS t(driver_id, customer_id, event_timestamp)"
    )
    # driver 1 has two source rows with the same event and created timestamps.
    con.execute(
        "CREATE TABLE feature_table AS SELECT * FROM (VALUES "
        "(1, 12, TIMESTAMP '2025-01-01 00:00:00', TIMESTAMP '2025-01-01 06:00:00', 100), "
        "(1, 12, TIMESTAMP '2025-01-01 00:00:00', TIMESTAMP '2025-01-01 06:00:00', 150), "
        "(11, 2, TIMESTAMP '2025-01-01 00:00:00', TIMESTAMP '2025-01-01 06:00:00', 200)"
        ") AS t(driver_id, customer_id, event_timestamp, created_ts, trips)"
    )

    query = _render(
        module.MULTIPLE_FEATURE_VIEW_POINT_IN_TIME_JOIN, created_timestamp_column
    )
    df = con.execute(query).df()

    assert len(df) == 2
    rows = {
        (d, c): t for d, c, t in zip(df["driver_id"], df["customer_id"], df["trips"])
    }
    assert rows[(1, 12)] in (100, 150)
    assert rows[(11, 2)] == 200


@pytest.mark.parametrize("module_name", DUCKDB_RUNNABLE_TEMPLATE_MODULES)
def test_source_rows_without_created_timestamp_are_kept(module_name):
    module = pytest.importorskip(module_name)
    con = duckdb.connect()
    con.execute("CREATE MACRO from_iso8601_timestamp(s) AS CAST(s AS TIMESTAMP)")
    if module_name in NULLS_FIRST_ON_DESC_MODULES:
        con.execute("SET default_null_order = 'postgres'")
    con.execute(
        "CREATE TABLE entity_df AS SELECT * FROM (VALUES "
        "(1, 12, TIMESTAMP '2025-01-02 00:00:00'), "
        "(2, 12, TIMESTAMP '2025-01-02 00:00:00'), "
        "(3, 12, TIMESTAMP '2025-01-02 00:00:00')"
        ") AS t(driver_id, customer_id, event_timestamp)"
    )
    # driver 1 has one source row, without a created timestamp.
    # driver 2 has an older source row that does have one.
    # driver 3 has two source rows for the same event, and only one of them has it.
    con.execute(
        "CREATE TABLE feature_table AS SELECT * FROM (VALUES "
        "(1, 12, TIMESTAMP '2025-01-01 00:00:00', NULL, 100), "
        "(2, 12, TIMESTAMP '2024-12-01 00:00:00', TIMESTAMP '2024-12-01 06:00:00', 150), "
        "(2, 12, TIMESTAMP '2025-01-01 00:00:00', NULL, 200), "
        "(3, 12, TIMESTAMP '2025-01-01 00:00:00', NULL, 250), "
        "(3, 12, TIMESTAMP '2025-01-01 00:00:00', TIMESTAMP '2025-01-01 06:00:00', 300)"
        ") AS t(driver_id, customer_id, event_timestamp, created_ts, trips)"
    )

    query = _render(module.MULTIPLE_FEATURE_VIEW_POINT_IN_TIME_JOIN, "created_ts")
    df = con.execute(query).df().astype({"trips": "Int64"})

    rows = sorted(zip(df["driver_id"], df["trips"].fillna(-1)))
    assert rows == [(1, 100), (2, 200), (3, 300)]


@pytest.mark.parametrize(
    "module_name",
    [
        "feast.infra.offline_stores.bigquery",
        "feast.infra.offline_stores.snowflake",
        "feast.infra.offline_stores.contrib.spark_offline_store.spark",
    ],
)
def test_created_timestamp_is_not_a_join_key(module_name):
    """A null never equals a null in a join, so rows without a value would be lost."""
    module = pytest.importorskip(module_name)
    query = _render(module.MULTIPLE_FEATURE_VIEW_POINT_IN_TIME_JOIN, "created_ts")

    assert "created_ts" in query
    assert not re.search(r"USING\s*\([^)]*created_timestamp", query)
    # One row per event is still needed, or an entity row could be repeated.
    assert re.search(r"ROW_NUMBER\(\) ?OVER", query)


@pytest.mark.parametrize("module_name", OTHER_TEMPLATE_MODULES)
def test_entity_row_id_length_prefixes_each_join_key(module_name):
    module = pytest.importorskip(module_name)
    query = _render(module.MULTIPLE_FEATURE_VIEW_POINT_IN_TIME_JOIN)

    for entity in ("driver_id", "customer_id"):
        assert re.search(rf"LENGTH\((CAST|TOSTRING)\([^)]*\b{entity}\b", query)
