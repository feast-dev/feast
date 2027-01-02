"""
Utility functions for dataset creation and entity DataFrame construction.

These helpers are used by the FeatureStore SDK and gRPC handlers to build
entity DataFrames from inline input and to resolve storage backend classes.
"""

import importlib
from typing import (
    TYPE_CHECKING,
    Collection,
    Iterable,
    List,
    Optional,
    Set,
    Union,
)

from feast.types import String

if TYPE_CHECKING:
    from feast.feature_view import FeatureView
    from feast.on_demand_feature_view import OnDemandFeatureView


def coerce_value(val: str) -> Union[int, float, str]:
    """Try to coerce a string value to int or float, otherwise keep as string."""
    try:
        return int(val)
    except ValueError:
        pass
    try:
        return float(val)
    except ValueError:
        pass
    return val


def get_string_columns(
    feature_views: Iterable["FeatureView"],
    on_demand_feature_views: Iterable["OnDemandFeatureView"],
) -> Set[str]:
    """Names of the string join keys and request fields these views read."""
    names = {
        view.projection.join_key_map.get(column.name, column.name)
        for view in feature_views
        for column in view.entity_columns
        if column.dtype == String
    }
    for view in on_demand_feature_views:
        for source in view.source_request_sources.values():
            names.update(f.name for f in source.schema if f.dtype == String)
    return names


def build_saved_dataset_storage(
    storage_type: str, path: str, file_format: Optional[str] = None
):
    """Build a SavedDatasetStorage object from type string and path/table reference.

    Supports: file (default), bigquery, snowflake, redshift, spark, trino, athena.
    Unknown types fall back to file storage.
    """
    from feast.infra.offline_stores.file_source import SavedDatasetFileStorage

    storage_classes = {}
    for mod, cls_name, key in [
        (
            "feast.infra.offline_stores.bigquery_source",
            "SavedDatasetBigQueryStorage",
            "bigquery",
        ),
        (
            "feast.infra.offline_stores.snowflake_source",
            "SavedDatasetSnowflakeStorage",
            "snowflake",
        ),
        (
            "feast.infra.offline_stores.redshift_source",
            "SavedDatasetRedshiftStorage",
            "redshift",
        ),
        (
            "feast.infra.offline_stores.contrib.spark_offline_store.spark_source",
            "SavedDatasetSparkStorage",
            "spark",
        ),
        (
            "feast.infra.offline_stores.contrib.trino_offline_store.trino_source",
            "SavedDatasetTrinoStorage",
            "trino",
        ),
        (
            "feast.infra.offline_stores.contrib.athena_offline_store.athena_source",
            "SavedDatasetAthenaStorage",
            "athena",
        ),
        (
            "feast.infra.offline_stores.contrib.postgres_offline_store.postgres_source",
            "SavedDatasetPostgreSQLStorage",
            "postgres",
        ),
        (
            "feast.infra.offline_stores.contrib.clickhouse_offline_store.clickhouse_source",
            "SavedDatasetClickhouseStorage",
            "clickhouse",
        ),
        (
            "feast.infra.offline_stores.contrib.couchbase_offline_store.couchbase_source",
            "SavedDatasetCouchbaseColumnarStorage",
            "couchbase",
        ),
    ]:
        try:
            m = importlib.import_module(mod)
            storage_classes[key] = getattr(m, cls_name)
        except (ImportError, AttributeError):
            pass

    if storage_type == "bigquery" and "bigquery" in storage_classes:
        return storage_classes["bigquery"](table=path)
    elif storage_type == "snowflake" and "snowflake" in storage_classes:
        return storage_classes["snowflake"](table_ref=path)
    elif storage_type == "redshift" and "redshift" in storage_classes:
        return storage_classes["redshift"](table_ref=path)
    elif storage_type == "spark" and "spark" in storage_classes:
        return storage_classes["spark"](path=path, file_format=file_format or "parquet")
    elif storage_type == "trino" and "trino" in storage_classes:
        return storage_classes["trino"](table=path)
    elif storage_type == "athena" and "athena" in storage_classes:
        return storage_classes["athena"](table_ref=path)
    elif storage_type == "postgres" and "postgres" in storage_classes:
        return storage_classes["postgres"](table_ref=path)
    elif storage_type == "clickhouse" and "clickhouse" in storage_classes:
        return storage_classes["clickhouse"](table_ref=path)
    elif storage_type == "couchbase" and "couchbase" in storage_classes:
        parts = path.split(".", 2)
        database_ref = parts[0] if len(parts) > 0 else ""
        scope_ref = parts[1] if len(parts) > 1 else ""
        collection_ref = parts[2] if len(parts) > 2 else ""
        return storage_classes["couchbase"](
            database_ref=database_ref,
            scope_ref=scope_ref,
            collection_ref=collection_ref,
        )
    else:
        return SavedDatasetFileStorage(path=path)


def build_entity_df_from_inline(
    entity_keys: List[str],
    entity_values: str,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    extra_columns: Optional[str] = None,
    string_columns: Collection[str] = (),
):
    """Build a pandas DataFrame from inline entity key values and optional time range.

    Args:
        entity_keys: Column names for the entity keys (e.g., ["driver_id"]).
        entity_values: Comma or newline separated values string.
        start_date: Optional ISO start date for event_timestamp range.
        end_date: Optional ISO end date for event_timestamp range.
        extra_columns: Optional newline-separated "col=value" pairs to add as
            constant columns (used for ODFV request-data inputs).
        string_columns: Columns whose values stay strings even when they look
            like numbers, so that a string key such as "00123" is not read as 123.

    Returns:
        pandas DataFrame with entity columns and event_timestamp.

    Raises:
        ValueError: If no entity values could be parsed.
    """
    import pandas as pd

    def parse(column: str, val: str) -> Union[int, float, str]:
        return val if column in string_columns else coerce_value(val)

    values_str = entity_values.strip()
    rows: list = []

    if len(entity_keys) == 1:
        raw_vals = [
            v.strip() for v in values_str.replace("\n", ",").split(",") if v.strip()
        ]
        for val in raw_vals:
            rows.append({entity_keys[0]: parse(entity_keys[0], val)})
    else:
        lines = [line.strip() for line in values_str.split("\n") if line.strip()]
        for line in lines:
            parts = [v.strip() for v in line.split(",")]
            row = {}
            for i, key in enumerate(entity_keys):
                row[key] = parse(key, parts[i]) if i < len(parts) else None
            rows.append(row)

    if not rows:
        raise ValueError("No entity values could be parsed from the input.")

    entity_df = pd.DataFrame(rows)

    if start_date and end_date:
        start = pd.to_datetime(start_date)
        end = pd.to_datetime(end_date)
        n = len(entity_df)
        if n == 1:
            entity_df["event_timestamp"] = [end]
        else:
            timestamps = pd.date_range(start=start, end=end, periods=n)
            entity_df["event_timestamp"] = timestamps
    elif end_date:
        entity_df["event_timestamp"] = pd.to_datetime(end_date)
    else:
        entity_df["event_timestamp"] = pd.Timestamp.now(tz="UTC")

    if extra_columns:
        for col_line in extra_columns.strip().split("\n"):
            col_line = col_line.strip()
            if "=" in col_line:
                col_name, col_value = col_line.split("=", 1)
                col_name = col_name.strip()
                col_value = col_value.strip()
                if col_name:
                    entity_df[col_name] = parse(col_name, col_value)

    return entity_df
