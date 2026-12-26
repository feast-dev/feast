import contextlib
import json
import os
import uuid
import warnings
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from functools import reduce
from pathlib import Path
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    ContextManager,
    Dict,
    Iterator,
    List,
    Literal,
    Optional,
    Tuple,
    Union,
    cast,
)

import numpy as np
import pandas as pd
import pyarrow
from pydantic import ConfigDict, Field, StrictStr

from feast import OnDemandFeatureView
from feast.credentials import get_connection_config_override
from feast.data_source import DataSource
from feast.errors import EntitySQLEmptyResults, InvalidEntityType
from feast.feature_logging import LoggingConfig, LoggingSource
from feast.feature_view import DUMMY_ENTITY_ID, DUMMY_ENTITY_VAL, FeatureView
from feast.infra.offline_stores import offline_utils
from feast.infra.offline_stores.offline_store import (
    OfflineStore,
    RetrievalJob,
    RetrievalMetadata,
)
from feast.infra.offline_stores.offline_utils import get_timestamp_filter_sql
from feast.infra.offline_stores.snowflake_source import (
    SavedDatasetSnowflakeStorage,
    SnowflakeLoggingDestination,
    SnowflakeSource,
)
from feast.infra.registry.base_registry import BaseRegistry
from feast.infra.utils.snowflake.snowflake_utils import (
    GetSnowflakeConnection,
    execute_snowflake_statement,
    write_pandas,
    write_parquet,
)
from feast.monitoring.monitoring_utils import (
    MON_TABLE_FEATURE,
    MON_TABLE_FEATURE_SERVICE,
    MON_TABLE_FEATURE_VIEW,
    MON_TABLE_JOB,
    empty_categorical_metric,
    empty_numeric_metric,
    monitoring_table_meta,
    normalize_monitoring_row,
    opt_float,
)
from feast.repo_config import FeastConfigBaseModel, RepoConfig
from feast.saved_dataset import SavedDatasetStorage
from feast.types import (
    Array,
    Bool,
    Bytes,
    Float32,
    Float64,
    Int32,
    Int64,
    String,
    UnixTimestamp,
)
from feast.utils import compute_non_entity_date_range

try:
    from snowflake.connector import SnowflakeConnection
except ImportError as e:
    from feast.errors import FeastExtrasDependencyImportError

    raise FeastExtrasDependencyImportError("snowflake", str(e))

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

warnings.filterwarnings("ignore", category=DeprecationWarning)


def _get_snowflake_conn(config: "RepoConfig", data_source=None):
    """Get a Snowflake connection, optionally overriding config from data source's connection_ref."""
    override = get_connection_config_override(data_source) if data_source else None
    if override:
        from feast.infra.utils.snowflake.snowflake_utils import GetSnowflakeConnection

        patched_config = config.offline_store.model_copy()
        if "account" in override:
            patched_config.account = override["account"]
        if "user" in override or "username" in override:
            patched_config.user = override.get("user") or override.get("username")
        if "password" in override:
            patched_config.password = override["password"]
        if "database" in override:
            patched_config.database = override["database"]
        if "warehouse" in override:
            patched_config.warehouse = override["warehouse"]
        if "role" in override:
            patched_config.role = override["role"]
        if "schema" in override:
            patched_config.schema_ = override["schema"]
        if "authenticator" in override:
            patched_config.authenticator = override["authenticator"]
        if "private_key" in override:
            patched_config.private_key = override["private_key"]
        if "private_key_passphrase" in override:
            patched_config.private_key_passphrase = override["private_key_passphrase"]
        return GetSnowflakeConnection(patched_config)
    return GetSnowflakeConnection(config.offline_store)


class SnowflakeOfflineStoreConfig(FeastConfigBaseModel):
    """Offline store config for Snowflake"""

    type: Literal["snowflake.offline"] = "snowflake.offline"
    """ Offline store type selector """

    config_path: Optional[str] = os.path.expanduser("~/.snowsql/config")
    """ Snowflake snowsql config path -- absolute path required (Cant use ~)"""

    connection_name: Optional[str] = None
    """ Snowflake connector connection name -- typically defined in ~/.snowflake/connections.toml """

    account: Optional[str] = None
    """ Snowflake deployment identifier -- drop .snowflakecomputing.com """

    user: Optional[str] = None
    """ Snowflake user name """

    password: Optional[str] = None
    """ Snowflake password """

    role: Optional[str] = None
    """ Snowflake role name """

    warehouse: Optional[str] = None
    """ Snowflake warehouse name """

    authenticator: Optional[str] = None
    """ Snowflake authenticator name """

    private_key: Optional[str] = None
    """ Snowflake private key file path"""

    private_key_content: Optional[bytes] = None
    """ Snowflake private key stored as bytes"""

    private_key_passphrase: Optional[str] = None
    """ Snowflake private key file passphrase"""

    database: StrictStr
    """ Snowflake database name """

    schema_: Optional[str] = Field("PUBLIC", alias="schema")
    """ Snowflake schema name """

    storage_integration_name: Optional[str] = None
    """ Storage integration name in snowflake """

    blob_export_location: Optional[str] = None
    """ Location (in S3, Google storage or Azure storage) where data is offloaded """

    convert_timestamp_columns: Optional[bool] = None
    """ Convert timestamp columns on export to a Parquet-supported format """

    max_file_size: Optional[int] = None
    """ Upper size limit (in bytes) of each file that is offloaded. Default: 16777216"""
    model_config = ConfigDict(populate_by_name=True, extra="allow")


class SnowflakeOfflineStore(OfflineStore):
    @staticmethod
    def pull_latest_from_table_or_query(
        config: RepoConfig,
        data_source: DataSource,
        join_key_columns: List[str],
        feature_name_columns: List[str],
        timestamp_field: str,
        created_timestamp_column: Optional[str],
        start_date: datetime,
        end_date: datetime,
    ) -> RetrievalJob:
        assert isinstance(config.offline_store, SnowflakeOfflineStoreConfig)
        assert isinstance(data_source, SnowflakeSource)

        from_expression = data_source.get_table_query_string()
        if not data_source.database and not data_source.schema and data_source.table:
            from_expression = f'"{config.offline_store.database}"."{config.offline_store.schema_}".{from_expression}'
        if not data_source.database and data_source.schema and data_source.table:
            from_expression = f'"{config.offline_store.database}".{from_expression}'

        if join_key_columns:
            partition_by_join_key_string = '"' + '", "'.join(join_key_columns) + '"'
            partition_by_join_key_string = (
                "PARTITION BY " + partition_by_join_key_string
            )
        else:
            partition_by_join_key_string = ""

        timestamp_columns = [timestamp_field]
        if created_timestamp_column:
            timestamp_columns.append(created_timestamp_column)

        timestamp_desc_string = '"' + '" DESC, "'.join(timestamp_columns) + '" DESC'
        field_string = (
            '"'
            + '", "'.join(join_key_columns + feature_name_columns + timestamp_columns)
            + '"'
        )

        if config.offline_store.convert_timestamp_columns:
            select_fields = list(
                map(
                    lambda field_name: f'"{field_name}"',
                    join_key_columns + feature_name_columns,
                )
            )
            select_timestamps = list(
                map(
                    lambda field_name: (
                        f"TO_VARCHAR({field_name}, 'YYYY-MM-DD\"T\"HH24:MI:SS.FFTZH:TZM') AS {field_name}"
                    ),
                    timestamp_columns,
                )
            )
            inner_field_string = ", ".join(select_fields + select_timestamps)
        else:
            select_fields = list(
                map(
                    lambda field_name: f'"{field_name}"',
                    join_key_columns + feature_name_columns + timestamp_columns,
                )
            )
            inner_field_string = ", ".join(select_fields)

        with GetSnowflakeConnection(config.offline_store) as conn:
            snowflake_conn = conn

        start_date = start_date.astimezone(tz=timezone.utc)
        end_date = end_date.astimezone(tz=timezone.utc)

        query = f"""
            SELECT
                {field_string}
                {f''', TRIM({repr(DUMMY_ENTITY_VAL)}::VARIANT,'"') AS "{DUMMY_ENTITY_ID}"''' if not join_key_columns else ""}
            FROM (
                SELECT {inner_field_string},
                ROW_NUMBER() OVER({partition_by_join_key_string} ORDER BY {timestamp_desc_string}) AS "_feast_row"
                FROM {from_expression}
                WHERE "{timestamp_field}" BETWEEN TIMESTAMP '{start_date}' AND TIMESTAMP '{end_date}'
            )
            WHERE "_feast_row" = 1
            """

        return SnowflakeRetrievalJob(
            query=query,
            snowflake_conn=snowflake_conn,
            config=config,
            full_feature_names=False,
            on_demand_feature_views=None,
        )

    @staticmethod
    def pull_all_from_table_or_query(
        config: RepoConfig,
        data_source: DataSource,
        join_key_columns: List[str],
        feature_name_columns: List[str],
        timestamp_field: str,
        created_timestamp_column: Optional[str] = None,
        start_date: Optional[datetime] = None,
        end_date: Optional[datetime] = None,
    ) -> RetrievalJob:
        assert isinstance(config.offline_store, SnowflakeOfflineStoreConfig)
        assert isinstance(data_source, SnowflakeSource)

        from_expression = data_source.get_table_query_string()
        if not data_source.database and not data_source.schema and data_source.table:
            from_expression = f'"{config.offline_store.database}"."{config.offline_store.schema_}".{from_expression}'
        if not data_source.database and data_source.schema and data_source.table:
            from_expression = f'"{config.offline_store.database}".{from_expression}'

        timestamp_fields = [timestamp_field]
        if created_timestamp_column:
            timestamp_fields.append(created_timestamp_column)
        field_string = (
            '"'
            + '", "'.join(join_key_columns + feature_name_columns + timestamp_fields)
            + '"'
        )

        with GetSnowflakeConnection(config.offline_store) as conn:
            snowflake_conn = conn

        timestamp_filter = get_timestamp_filter_sql(
            start_date, end_date, timestamp_field, tz=timezone.utc
        )

        query = f"""
            SELECT {field_string}
            FROM {from_expression}
            WHERE {timestamp_filter}
        """

        return SnowflakeRetrievalJob(
            query=query,
            snowflake_conn=snowflake_conn,
            config=config,
            full_feature_names=False,
        )

    @staticmethod
    def get_historical_features(
        config: RepoConfig,
        feature_views: List[FeatureView],
        feature_refs: List[str],
        entity_df: Optional[Union[pd.DataFrame, str]],
        registry: BaseRegistry,
        project: str,
        full_feature_names: bool = False,
        **kwargs: Any,
    ) -> RetrievalJob:
        # supports_filter_by_created_timestamp stays False: the ASOF JOIN cannot
        # express a created_timestamp cutoff.
        assert isinstance(config.offline_store, SnowflakeOfflineStoreConfig)
        for fv in feature_views:
            assert isinstance(fv.batch_source, SnowflakeSource)

        with GetSnowflakeConnection(config.offline_store) as conn:
            snowflake_conn = conn

        if entity_df is None:
            return _get_historical_features_without_entity_df(
                config=config,
                snowflake_conn=snowflake_conn,
                feature_views=feature_views,
                feature_refs=feature_refs,
                registry=registry,
                project=project,
                full_feature_names=full_feature_names,
                start_date=kwargs.get("start_date"),
                end_date=kwargs.get("end_date"),
            )

        entity_schema = _get_entity_schema(entity_df, snowflake_conn, config)

        entity_df_event_timestamp_col = (
            offline_utils.infer_event_timestamp_from_entity_df(entity_schema)
        )

        entity_df_event_timestamp_range = _get_entity_df_event_timestamp_range(
            entity_df,
            entity_df_event_timestamp_col,
            snowflake_conn,
        )

        @contextlib.contextmanager
        def query_generator() -> Iterator[str]:
            table_name = offline_utils.get_temp_entity_table_name()

            _upload_entity_df(entity_df, snowflake_conn, config, table_name)

            expected_join_keys = offline_utils.get_expected_join_keys(
                project, feature_views, registry
            )

            offline_utils.assert_expected_columns_in_entity_df(
                entity_schema, expected_join_keys, entity_df_event_timestamp_col
            )

            uploaded_range = _get_uploaded_entity_df_event_timestamp_range(
                entity_df,
                table_name,
                entity_df_event_timestamp_col,
                snowflake_conn,
                entity_df_event_timestamp_range,
            )

            # Build a query context containing all information required to template the Snowflake SQL query
            query_context = offline_utils.get_feature_view_query_context(
                feature_refs,
                feature_views,
                registry,
                project,
                _pruning_timestamp_range(uploaded_range),
            )

            query_context = _fix_entity_selections_identifiers(query_context)

            # Generate the Snowflake SQL query from the query context
            query = offline_utils.build_point_in_time_query(
                query_context,
                left_table_query_string=table_name,
                entity_df_event_timestamp_col=entity_df_event_timestamp_col,
                entity_df_columns=entity_schema.keys(),
                query_template=MULTIPLE_FEATURE_VIEW_POINT_IN_TIME_JOIN,
                full_feature_names=full_feature_names,
            )

            yield query

        return SnowflakeRetrievalJob(
            query=query_generator,
            snowflake_conn=snowflake_conn,
            config=config,
            full_feature_names=full_feature_names,
            on_demand_feature_views=OnDemandFeatureView.get_requested_odfvs(
                feature_refs, project, registry
            ),
            feature_views=feature_views,
            metadata=RetrievalMetadata(
                features=feature_refs,
                keys=list(entity_schema.keys() - {entity_df_event_timestamp_col}),
                min_event_timestamp=entity_df_event_timestamp_range[0],
                max_event_timestamp=entity_df_event_timestamp_range[1],
            ),
        )

    @staticmethod
    def write_logged_features(
        config: RepoConfig,
        data: Union[pyarrow.Table, Path],
        source: LoggingSource,
        logging_config: LoggingConfig,
        registry: BaseRegistry,
    ):
        assert isinstance(logging_config.destination, SnowflakeLoggingDestination)

        with GetSnowflakeConnection(config.offline_store) as conn:
            snowflake_conn = conn

        if isinstance(data, Path):
            write_parquet(
                snowflake_conn,
                data,
                source.get_schema(registry),
                table_name=logging_config.destination.table_name,
                auto_create_table=True,
            )
        else:
            write_pandas(
                snowflake_conn,
                data.to_pandas(),
                table_name=logging_config.destination.table_name,
                auto_create_table=True,
            )

    @staticmethod
    def offline_write_batch(
        config: RepoConfig,
        feature_view: FeatureView,
        table: pyarrow.Table,
        progress: Optional[Callable[[int], Any]],
    ):
        assert isinstance(config.offline_store, SnowflakeOfflineStoreConfig)
        assert isinstance(feature_view.batch_source, SnowflakeSource)

        pa_schema, column_names = offline_utils.get_pyarrow_schema_from_batch_source(
            config, feature_view.batch_source
        )
        if column_names != table.column_names:
            raise ValueError(
                f"The input pyarrow table has schema {table.schema} with the incorrect columns {table.column_names}. "
                f"The schema is expected to be {pa_schema} with the columns (in this exact order) to be {column_names}."
            )

        if table.schema != pa_schema:
            table = offline_utils.cast_arrow_table_to_schema(table, pa_schema)

        with GetSnowflakeConnection(config.offline_store) as conn:
            snowflake_conn = conn

        write_pandas(
            snowflake_conn,
            table.to_pandas(),
            table_name=feature_view.batch_source.table,
            auto_create_table=True,
        )

    @staticmethod
    def compute_monitoring_metrics(
        config: RepoConfig,
        data_source: DataSource,
        feature_columns: List[Tuple[str, str]],
        timestamp_field: str,
        start_date: Optional[datetime] = None,
        end_date: Optional[datetime] = None,
        histogram_bins: int = 20,
        top_n: int = 10,
    ) -> List[Dict[str, Any]]:
        assert isinstance(config.offline_store, SnowflakeOfflineStoreConfig)
        assert isinstance(data_source, SnowflakeSource)

        from_expression = data_source.get_table_query_string()
        from_expression = _qualify_snowflake_from_expression(
            config, data_source, from_expression
        )
        ts_filter = (
            get_timestamp_filter_sql(
                start_date, end_date, timestamp_field, tz=timezone.utc
            )
            or "1=1"
        )

        numeric_features = [n for n, t in feature_columns if t == "numeric"]
        categorical_features = [n for n, t in feature_columns if t == "categorical"]
        results: List[Dict[str, Any]] = []

        with GetSnowflakeConnection(config.offline_store) as conn:
            if numeric_features:
                results.extend(
                    _snowflake_sql_numeric_stats(
                        conn,
                        from_expression,
                        numeric_features,
                        ts_filter,
                        histogram_bins,
                    )
                )

            for col_name in categorical_features:
                results.append(
                    _snowflake_sql_categorical_stats(
                        conn, from_expression, col_name, ts_filter, top_n
                    )
                )

        return results

    @staticmethod
    def get_monitoring_max_timestamp(
        config: RepoConfig,
        data_source: DataSource,
        timestamp_field: str,
    ) -> Optional[datetime]:
        assert isinstance(config.offline_store, SnowflakeOfflineStoreConfig)
        assert isinstance(data_source, SnowflakeSource)

        from_expression = data_source.get_table_query_string()
        from_expression = _qualify_snowflake_from_expression(
            config, data_source, from_expression
        )

        with GetSnowflakeConnection(config.offline_store) as conn:
            cursor = execute_snowflake_statement(
                conn,
                f'SELECT MAX("{timestamp_field}") FROM {from_expression} AS _src',
            )
            row = cursor.fetchone()

        if row is None or row[0] is None:
            return None
        val = row[0]
        if isinstance(val, pd.Timestamp):
            val = val.to_pydatetime()
        if isinstance(val, datetime):
            return val if val.tzinfo else val.replace(tzinfo=timezone.utc)
        return datetime.combine(val, datetime.min.time(), tzinfo=timezone.utc)

    @staticmethod
    def ensure_monitoring_tables(config: RepoConfig) -> None:
        assert isinstance(config.offline_store, SnowflakeOfflineStoreConfig)

        fq_feature = _snowflake_monitoring_table_fqn(config, MON_TABLE_FEATURE)
        fq_view = _snowflake_monitoring_table_fqn(config, MON_TABLE_FEATURE_VIEW)
        fq_service = _snowflake_monitoring_table_fqn(config, MON_TABLE_FEATURE_SERVICE)

        ddl_feature = f"""
            CREATE TABLE IF NOT EXISTS {fq_feature} (
                "project_id"        VARCHAR(255) NOT NULL,
                "feature_view_name" VARCHAR(255) NOT NULL,
                "feature_name"      VARCHAR(255) NOT NULL,
                "metric_date"       DATE         NOT NULL,
                "granularity"       VARCHAR(20)  NOT NULL DEFAULT 'daily',
                "data_source_type"  VARCHAR(50)  NOT NULL DEFAULT 'batch',
                "computed_at"       TIMESTAMP_TZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
                "max_event_timestamp" TIMESTAMP_TZ,
                "is_baseline"       BOOLEAN      NOT NULL DEFAULT FALSE,
                "feature_type"      VARCHAR(50)  NOT NULL,
                "row_count"         BIGINT,
                "null_count"        BIGINT,
                "null_rate"         DOUBLE,
                "mean"              DOUBLE,
                "stddev"            DOUBLE,
                "min_val"           DOUBLE,
                "max_val"           DOUBLE,
                "p50"               DOUBLE,
                "p75"               DOUBLE,
                "p90"               DOUBLE,
                "p95"               DOUBLE,
                "p99"               DOUBLE,
                "histogram"         VARIANT,
                PRIMARY KEY ("project_id", "feature_view_name", "feature_name",
                             "metric_date", "granularity", "data_source_type")
            )
        """
        ddl_view = f"""
            CREATE TABLE IF NOT EXISTS {fq_view} (
                "project_id"        VARCHAR(255) NOT NULL,
                "feature_view_name" VARCHAR(255) NOT NULL,
                "metric_date"       DATE         NOT NULL,
                "granularity"       VARCHAR(20)  NOT NULL DEFAULT 'daily',
                "data_source_type"  VARCHAR(50)  NOT NULL DEFAULT 'batch',
                "computed_at"       TIMESTAMP_TZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
                "max_event_timestamp" TIMESTAMP_TZ,
                "is_baseline"       BOOLEAN      NOT NULL DEFAULT FALSE,
                "total_row_count"   BIGINT,
                "total_features"    INTEGER,
                "features_with_nulls" INTEGER,
                "avg_null_rate"     DOUBLE,
                "max_null_rate"     DOUBLE,
                PRIMARY KEY ("project_id", "feature_view_name", "metric_date",
                             "granularity", "data_source_type")
            )
        """
        ddl_service = f"""
            CREATE TABLE IF NOT EXISTS {fq_service} (
                "project_id"           VARCHAR(255) NOT NULL,
                "feature_service_name" VARCHAR(255) NOT NULL,
                "metric_date"          DATE         NOT NULL,
                "granularity"          VARCHAR(20)  NOT NULL DEFAULT 'daily',
                "data_source_type"     VARCHAR(50)  NOT NULL DEFAULT 'batch',
                "computed_at"          TIMESTAMP_TZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
                "max_event_timestamp"  TIMESTAMP_TZ,
                "is_baseline"          BOOLEAN      NOT NULL DEFAULT FALSE,
                "total_feature_views"  INTEGER,
                "total_features"       INTEGER,
                "avg_null_rate"        DOUBLE,
                "max_null_rate"        DOUBLE,
                PRIMARY KEY ("project_id", "feature_service_name", "metric_date",
                             "granularity", "data_source_type")
            )
        """

        fq_job = _snowflake_monitoring_table_fqn(config, MON_TABLE_JOB)
        ddl_job = f"""
            CREATE TABLE IF NOT EXISTS {fq_job} (
                "job_id"            VARCHAR(36) NOT NULL,
                "project_id"        VARCHAR(255) NOT NULL,
                "feature_view_name" VARCHAR(255),
                "job_type"          VARCHAR(50) NOT NULL,
                "status"            VARCHAR(20) NOT NULL DEFAULT 'pending',
                "parameters"        VARCHAR,
                "metric_date"       DATE NOT NULL,
                "started_at"        TIMESTAMP_TZ,
                "completed_at"      TIMESTAMP_TZ,
                "error_message"     VARCHAR,
                "result_summary"    VARCHAR,
                PRIMARY KEY ("job_id")
            )
        """

        with GetSnowflakeConnection(config.offline_store) as conn:
            execute_snowflake_statement(conn, ddl_feature)
            execute_snowflake_statement(conn, ddl_view)
            execute_snowflake_statement(conn, ddl_service)
            execute_snowflake_statement(conn, ddl_job)
            for fq in (fq_feature, fq_view, fq_service):
                execute_snowflake_statement(
                    conn,
                    f'ALTER TABLE {fq} ADD COLUMN IF NOT EXISTS "max_event_timestamp" TIMESTAMP_TZ',
                )

    @staticmethod
    def save_monitoring_metrics(
        config: RepoConfig,
        metric_type: str,
        metrics: List[Dict[str, Any]],
    ) -> None:
        if not metrics:
            return
        assert isinstance(config.offline_store, SnowflakeOfflineStoreConfig)

        table, columns, pk_columns = monitoring_table_meta(metric_type)
        _snowflake_mon_merge_upsert(
            config.offline_store, table, columns, pk_columns, metrics
        )

    @staticmethod
    def query_monitoring_metrics(
        config: RepoConfig,
        project: str,
        metric_type: str,
        filters: Optional[Dict[str, Any]] = None,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
    ) -> List[Dict[str, Any]]:
        assert isinstance(config.offline_store, SnowflakeOfflineStoreConfig)

        _, columns, _ = monitoring_table_meta(metric_type)
        return _snowflake_mon_query(
            config.offline_store,
            metric_type,
            columns,
            project,
            filters,
            start_date,
            end_date,
        )

    @staticmethod
    def clear_monitoring_baseline(
        config: RepoConfig,
        project: str,
        feature_view_name: Optional[str] = None,
        feature_name: Optional[str] = None,
        data_source_type: Optional[str] = None,
    ) -> None:
        assert isinstance(config.offline_store, SnowflakeOfflineStoreConfig)

        fq_table = _snowflake_monitoring_table_fqn(config, MON_TABLE_FEATURE)
        conditions = [f'"project_id" = {_snowflake_sql_literal(project)}']
        if feature_view_name:
            conditions.append(
                f'"feature_view_name" = {_snowflake_sql_literal(feature_view_name)}'
            )
        if feature_name:
            conditions.append(
                f'"feature_name" = {_snowflake_sql_literal(feature_name)}'
            )
        if data_source_type:
            conditions.append(
                f'"data_source_type" = {_snowflake_sql_literal(data_source_type)}'
            )
        conditions.append('"is_baseline" = TRUE')

        sql = f'UPDATE {fq_table} SET "is_baseline" = FALSE WHERE ' + " AND ".join(
            conditions
        )

        with GetSnowflakeConnection(config.offline_store) as conn:
            execute_snowflake_statement(conn, sql)


class SnowflakeRetrievalJob(RetrievalJob):
    def __init__(
        self,
        query: Union[str, Callable[[], ContextManager[str]]],
        snowflake_conn: SnowflakeConnection,
        config: RepoConfig,
        full_feature_names: bool,
        on_demand_feature_views: Optional[List[OnDemandFeatureView]] = None,
        feature_views: Optional[List[FeatureView]] = None,
        metadata: Optional[RetrievalMetadata] = None,
    ):
        if feature_views is None:
            feature_views = []
        if not isinstance(query, str):
            self._query_generator = query
        else:

            @contextlib.contextmanager
            def query_generator() -> Iterator[str]:
                assert isinstance(query, str)
                yield query

            self._query_generator = query_generator

        self.snowflake_conn = snowflake_conn
        self.config = config
        self._full_feature_names = full_feature_names
        self._on_demand_feature_views = on_demand_feature_views or []
        self._feature_views = feature_views
        self._metadata = metadata
        self.export_path: Optional[str]
        if self.config.offline_store.blob_export_location:
            self.export_path = f"{self.config.offline_store.blob_export_location}/{self.config.project}/{uuid.uuid4()}"
        else:
            self.export_path = None

    @property
    def full_feature_names(self) -> bool:
        return self._full_feature_names

    @property
    def on_demand_feature_views(self) -> List[OnDemandFeatureView]:
        return self._on_demand_feature_views

    def _to_df_internal(self, timeout: Optional[int] = None) -> pd.DataFrame:
        df = execute_snowflake_statement(
            self.snowflake_conn, self.to_sql()
        ).fetch_pandas_all()

        for feature_view in self._feature_views:
            for feature in feature_view.features:
                if feature.dtype in [
                    Array(String),
                    Array(Bytes),
                    Array(Int32),
                    Array(Int64),
                    Array(UnixTimestamp),
                    Array(Float64),
                    Array(Float32),
                    Array(Bool),
                ]:
                    df[feature.name] = [
                        json.loads(x) if x else None for x in df[feature.name]
                    ]

        return df

    def _to_arrow_internal(self, timeout: Optional[int] = None) -> pyarrow.Table:
        return execute_snowflake_statement(
            self.snowflake_conn, self.to_sql()
        ).fetch_arrow_all(force_return_table=True)

    def to_sql(self) -> str:
        """
        Returns the SQL query that will be executed in Snowflake to build the historical feature table.
        """
        with self._query_generator() as query:
            return query

    def to_snowflake(
        self, table_name: str, allow_overwrite: bool = False, temporary: bool = False
    ) -> None:
        """Save dataset as a new Snowflake table"""
        if self.on_demand_feature_views:
            transformed_df = self.to_df()

            if allow_overwrite:
                query = f'DROP TABLE IF EXISTS "{table_name}"'
                execute_snowflake_statement(self.snowflake_conn, query)

            write_pandas(
                self.snowflake_conn,
                transformed_df,
                table_name,
                auto_create_table=True,
                create_temp_table=temporary,
            )

        else:
            query = f'CREATE {"OR REPLACE" if allow_overwrite else ""} {"TEMPORARY" if temporary else ""} TABLE {"IF NOT EXISTS" if not allow_overwrite else ""} "{table_name}" AS ({self.to_sql()});\n'
            execute_snowflake_statement(self.snowflake_conn, query)

        return None

    def to_arrow_batches(self) -> Iterator[pyarrow.Table]:
        table_name = "temp_arrow_batches_" + uuid.uuid4().hex

        self.to_snowflake(table_name=table_name, allow_overwrite=True, temporary=True)

        query = f'SELECT * FROM "{table_name}"'
        arrow_batches = execute_snowflake_statement(
            self.snowflake_conn, query
        ).fetch_arrow_batches()

        return arrow_batches

    def to_pandas_batches(self) -> Iterator[pd.DataFrame]:
        table_name = "temp_pandas_batches_" + uuid.uuid4().hex

        self.to_snowflake(table_name=table_name, allow_overwrite=True, temporary=True)

        query = f'SELECT * FROM "{table_name}"'
        arrow_batches = execute_snowflake_statement(
            self.snowflake_conn, query
        ).fetch_pandas_batches()

        return arrow_batches

    def to_spark_df(self, spark_session: "SparkSession") -> "DataFrame":
        """
        Method to convert snowflake query results to pyspark data frame.

        Args:
            spark_session: spark Session variable of current environment.

        Returns:
            spark_df: A pyspark dataframe.
        """

        try:
            from pyspark.sql import DataFrame
        except ImportError as e:
            from feast.errors import FeastExtrasDependencyImportError

            raise FeastExtrasDependencyImportError("spark", str(e))

        spark_session.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")

        # This can be improved by parallelizing the read of chunks
        pandas_batches = self.to_pandas_batches()

        spark_df = reduce(
            DataFrame.unionAll,
            [spark_session.createDataFrame(batch) for batch in pandas_batches],
        )
        return spark_df

    def persist(
        self,
        storage: SavedDatasetStorage,
        allow_overwrite: bool = False,
        timeout: Optional[int] = None,
    ):
        assert isinstance(storage, SavedDatasetSnowflakeStorage)

        self.to_snowflake(
            table_name=storage.snowflake_options.table, allow_overwrite=allow_overwrite
        )

    @property
    def metadata(self) -> Optional[RetrievalMetadata]:
        return self._metadata

    def supports_remote_storage_export(self) -> bool:
        return (
            self.config.offline_store.storage_integration_name
            and self.config.offline_store.blob_export_location
        )

    def to_remote_storage(self) -> List[str]:
        if not self.export_path:
            raise ValueError(
                "to_remote_storage() requires `blob_export_location` to be specified in config"
            )
        if not self.config.offline_store.storage_integration_name:
            raise ValueError(
                "to_remote_storage() requires `storage_integration_name` to be specified in config"
            )

        table = f"temporary_{uuid.uuid4().hex}"
        self.to_snowflake(table, temporary=True)

        query = f"""
            COPY INTO '{self.export_path}/{table}' FROM "{self.config.offline_store.database}"."{self.config.offline_store.schema_}"."{table}"\n
              STORAGE_INTEGRATION = {self.config.offline_store.storage_integration_name}\n
              FILE_FORMAT = (TYPE = PARQUET)
              DETAILED_OUTPUT = TRUE
              HEADER = TRUE
        """
        if (max_file_size := self.config.offline_store.max_file_size) is not None:
            query += f"\nMAX_FILE_SIZE = {max_file_size}"

        cursor = execute_snowflake_statement(self.snowflake_conn, query)
        # s3gov schema is used by Snowflake in AWS govcloud regions
        # remove gov portion from schema and pass it to online store upload
        native_export_path = self.export_path.replace("s3gov://", "s3://")
        return self._get_file_names_from_copy_into(cursor, native_export_path)

    def _get_file_names_from_copy_into(self, cursor, native_export_path) -> List[str]:
        file_name_column_index = [
            idx for idx, rm in enumerate(cursor.description) if rm.name == "FILE_NAME"
        ][0]
        return [
            f"{native_export_path}/{row[file_name_column_index]}"
            for row in cursor.fetchall()
        ]


# ------------------------------------------------------------------ #
#  Snowflake monitoring SQL push-down & storage helpers
# ------------------------------------------------------------------ #


def _escape_snowflake_sql_string(value: str) -> str:
    return value.replace("'", "''")


def _snowflake_sql_literal(val: Any) -> str:
    if val is None:
        return "NULL"
    if isinstance(val, bool):
        return "TRUE" if val else "FALSE"
    if isinstance(val, (int, float)) and not isinstance(val, bool):
        if isinstance(val, float) and (np.isnan(val) or np.isinf(val)):
            return "NULL"
        return str(val)
    if isinstance(val, Decimal):
        return str(val)
    if isinstance(val, date) and not isinstance(val, datetime):
        return f"DATE '{val.isoformat()}'"
    if isinstance(val, datetime):
        dt = val if val.tzinfo else val.replace(tzinfo=timezone.utc)
        return f"TIMESTAMP_TZ '{dt.isoformat()}'"
    if isinstance(val, str):
        return f"'{_escape_snowflake_sql_string(val)}'"
    return f"'{_escape_snowflake_sql_string(str(val))}'"


def _qualify_snowflake_from_expression(
    config: RepoConfig,
    data_source: SnowflakeSource,
    from_expression: str,
) -> str:
    if not data_source.database and not data_source.schema and data_source.table:
        return (
            f'"{config.offline_store.database}"."{config.offline_store.schema_}".'
            f"{from_expression}"
        )
    if not data_source.database and data_source.schema and data_source.table:
        return f'"{config.offline_store.database}".{from_expression}'
    return from_expression


def _snowflake_monitoring_table_fqn(
    config: RepoConfig,
    table_name: str,
) -> str:
    os = config.offline_store
    assert isinstance(os, SnowflakeOfflineStoreConfig)
    return f'"{os.database}"."{os.schema_}"."{table_name}"'


def _snowflake_sql_numeric_histogram(
    conn: SnowflakeConnection,
    from_expression: str,
    col_name: str,
    ts_filter: str,
    bins: int,
    min_val: float,
    max_val: float,
) -> Dict[str, Any]:
    q_col = f'"{col_name}"'

    if min_val == max_val:
        cursor = execute_snowflake_statement(
            conn,
            f"SELECT COUNT(*) FROM {from_expression} AS _src "
            f"WHERE {q_col} IS NOT NULL AND {ts_filter}",
        )
        row = cursor.fetchone()
        cnt = (row or (0,))[0]
        return {"bins": [min_val, max_val], "counts": [cnt], "bin_width": 0.0}

    upper = max_val + (max_val - min_val) * 1e-10
    bin_width = (max_val - min_val) / bins

    query = (
        f"SELECT WIDTH_BUCKET(CAST({q_col} AS DOUBLE), {min_val}, {upper}, {bins}) "
        f"AS bucket, COUNT(*) AS cnt "
        f"FROM {from_expression} AS _src "
        f"WHERE {q_col} IS NOT NULL AND {ts_filter} "
        f"GROUP BY bucket ORDER BY bucket"
    )

    cursor = execute_snowflake_statement(conn, query)
    rows = cursor.fetchall()

    counts = [0] * bins
    for bucket, cnt in rows:
        if bucket is not None and 1 <= int(bucket) <= bins:
            counts[int(bucket) - 1] = cnt

    bin_edges = [min_val + i * bin_width for i in range(bins + 1)]
    return {
        "bins": [float(b) for b in bin_edges],
        "counts": counts,
        "bin_width": float(bin_width),
    }


def _snowflake_sql_numeric_stats(
    conn: SnowflakeConnection,
    from_expression: str,
    feature_names: List[str],
    ts_filter: str,
    histogram_bins: int,
) -> List[Dict[str, Any]]:
    select_parts = ["COUNT(*)"]
    for col in feature_names:
        q = f'"{col}"'
        c = f"CAST({q} AS DOUBLE)"
        select_parts.extend(
            [
                f"COUNT({q})",
                f"AVG({c})",
                f"STDDEV_SAMP({c})",
                f"MIN({c})",
                f"MAX({c})",
                f"PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY {c})",
                f"PERCENTILE_CONT(0.75) WITHIN GROUP (ORDER BY {c})",
                f"PERCENTILE_CONT(0.90) WITHIN GROUP (ORDER BY {c})",
                f"PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY {c})",
                f"PERCENTILE_CONT(0.99) WITHIN GROUP (ORDER BY {c})",
            ]
        )

    query = (
        f"SELECT {', '.join(select_parts)} "
        f"FROM {from_expression} AS _src WHERE {ts_filter}"
    )

    cursor = execute_snowflake_statement(conn, query)
    row = cursor.fetchone()

    if row is None:
        return [empty_numeric_metric(n) for n in feature_names]

    row_count = row[0]
    results: List[Dict[str, Any]] = []

    for i, col in enumerate(feature_names):
        base = 1 + i * 10
        non_null = row[base] or 0
        null_count = row_count - non_null

        min_val = opt_float(row[base + 3])
        max_val = opt_float(row[base + 4])

        result: Dict[str, Any] = {
            "feature_name": col,
            "feature_type": "numeric",
            "row_count": row_count,
            "null_count": null_count,
            "null_rate": null_count / row_count if row_count > 0 else 0.0,
            "mean": opt_float(row[base + 1]),
            "stddev": opt_float(row[base + 2]),
            "min_val": min_val,
            "max_val": max_val,
            "p50": opt_float(row[base + 5]),
            "p75": opt_float(row[base + 6]),
            "p90": opt_float(row[base + 7]),
            "p95": opt_float(row[base + 8]),
            "p99": opt_float(row[base + 9]),
            "histogram": None,
        }

        if min_val is not None and max_val is not None and non_null > 0:
            result["histogram"] = _snowflake_sql_numeric_histogram(
                conn,
                from_expression,
                col,
                ts_filter,
                histogram_bins,
                min_val,
                max_val,
            )

        results.append(result)

    return results


def _snowflake_sql_categorical_stats(
    conn: SnowflakeConnection,
    from_expression: str,
    col_name: str,
    ts_filter: str,
    top_n: int,
) -> Dict[str, Any]:
    q_col = f'"{col_name}"'

    query = (
        f"WITH filtered AS ("
        f"  SELECT * FROM {from_expression} AS _src WHERE {ts_filter}"
        f") "
        f"SELECT "
        f"  (SELECT COUNT(*) FROM filtered) AS row_count, "
        f"  (SELECT COUNT(*) - COUNT({q_col}) FROM filtered) AS null_count, "
        f"  (SELECT COUNT(DISTINCT {q_col}) FROM filtered "
        f"   WHERE {q_col} IS NOT NULL) AS unique_count, "
        f"  TO_VARCHAR({q_col}) AS value, COUNT(*) AS cnt "
        f"FROM filtered WHERE {q_col} IS NOT NULL "
        f"GROUP BY {q_col} ORDER BY cnt DESC LIMIT {int(top_n)}"
    )

    cursor = execute_snowflake_statement(conn, query)
    rows = cursor.fetchall()

    if not rows:
        return empty_categorical_metric(col_name)

    row_count = rows[0][0]
    null_count = rows[0][1]
    unique_count = rows[0][2]

    top_entries = [{"value": r[3], "count": r[4]} for r in rows]
    top_total = sum(e["count"] for e in top_entries)
    other_count = (row_count - null_count) - top_total

    return {
        "feature_name": col_name,
        "feature_type": "categorical",
        "row_count": row_count,
        "null_count": null_count,
        "null_rate": null_count / row_count if row_count > 0 else 0.0,
        "mean": None,
        "stddev": None,
        "min_val": None,
        "max_val": None,
        "p50": None,
        "p75": None,
        "p90": None,
        "p95": None,
        "p99": None,
        "histogram": {
            "values": top_entries,
            "other_count": max(other_count, 0),
            "unique_count": unique_count,
        },
    }


def _snowflake_mon_merge_upsert(
    offline_store: SnowflakeOfflineStoreConfig,
    table: str,
    columns: List[str],
    pk_columns: List[str],
    rows: List[Dict[str, Any]],
) -> None:
    fq = f'"{offline_store.database}"."{offline_store.schema_}"."{table}"'
    non_pk = [c for c in columns if c not in pk_columns]

    with GetSnowflakeConnection(offline_store) as conn:
        for row in rows:
            select_parts: List[str] = []
            for col in columns:
                val = row.get(col)
                if col == "histogram":
                    if val is not None:
                        json_str = json.dumps(val)
                        select_parts.append(
                            f'PARSE_JSON({_snowflake_sql_literal(json_str)}) AS "{col}"'
                        )
                    else:
                        select_parts.append(f'NULL AS "{col}"')
                else:
                    select_parts.append(f'{_snowflake_sql_literal(val)} AS "{col}"')

            using = ", ".join(select_parts)
            on_parts = [f't."{pk}" = s."{pk}"' for pk in pk_columns]
            update_parts = [f't."{c}" = s."{c}"' for c in non_pk]
            insert_cols = ", ".join(f'"{c}"' for c in columns)
            insert_vals = ", ".join(f's."{c}"' for c in columns)

            sql = (
                f"MERGE INTO {fq} AS t "
                f"USING (SELECT {using}) AS s "
                f"ON {' AND '.join(on_parts)} "
                f"WHEN MATCHED THEN UPDATE SET {', '.join(update_parts)} "
                f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals})"
            )

            execute_snowflake_statement(conn, sql)


def _snowflake_mon_query(
    offline_store: SnowflakeOfflineStoreConfig,
    metric_type: str,
    columns: List[str],
    project: str,
    filters: Optional[Dict[str, Any]] = None,
    start_date: Optional[date] = None,
    end_date: Optional[date] = None,
) -> List[Dict[str, Any]]:
    table, _, _ = monitoring_table_meta(metric_type)
    fq = f'"{offline_store.database}"."{offline_store.schema_}"."{table}"'

    conditions: List[str] = []
    if project:
        conditions.append(f'"project_id" = {_snowflake_sql_literal(project)}')
    if filters:
        for key, value in filters.items():
            if value is not None:
                conditions.append(f'"{key}" = {_snowflake_sql_literal(value)}')

    if start_date:
        conditions.append(f'"metric_date" >= {_snowflake_sql_literal(start_date)}')
    if end_date:
        conditions.append(f'"metric_date" <= {_snowflake_sql_literal(end_date)}')

    col_list = ", ".join(f'"{c}"' for c in columns)
    where_clause = " AND ".join(conditions) if conditions else "TRUE"
    order_col = "metric_date" if "metric_date" in columns else "job_id"
    sql = f'SELECT {col_list} FROM {fq} WHERE {where_clause} ORDER BY "{order_col}" ASC'

    with GetSnowflakeConnection(offline_store) as conn:
        cursor = execute_snowflake_statement(conn, sql)
        rows = cursor.fetchall()

    results: List[Dict[str, Any]] = []
    for row in rows:
        record = dict(zip(columns, row))
        results.append(normalize_monitoring_row(record))

    return results


def _get_entity_schema(
    entity_df: Union[pd.DataFrame, str],
    snowflake_conn: SnowflakeConnection,
    config: RepoConfig,
) -> Dict[str, np.dtype]:
    if isinstance(entity_df, pd.DataFrame):
        return dict(zip(entity_df.columns, entity_df.dtypes))

    else:
        query = f"SELECT * FROM ({entity_df}) LIMIT 1"
        limited_entity_df = execute_snowflake_statement(
            snowflake_conn, query
        ).fetch_pandas_all()

        return dict(zip(limited_entity_df.columns, limited_entity_df.dtypes))


def _upload_entity_df(
    entity_df: Union[pd.DataFrame, str],
    snowflake_conn: SnowflakeConnection,
    config: RepoConfig,
    table_name: str,
) -> None:
    if isinstance(entity_df, pd.DataFrame):
        # Write the data from the DataFrame to the table
        # Known issues with following entity data types: BINARY
        write_pandas(
            snowflake_conn,
            entity_df,
            table_name,
            auto_create_table=True,
            create_temp_table=True,
        )

        return None
    elif isinstance(entity_df, str):
        # If the entity_df is a string (SQL query), create a Snowflake table out of it,
        query = f'CREATE TEMPORARY TABLE "{table_name}" AS ({entity_df})'
        execute_snowflake_statement(snowflake_conn, query)

        return None
    else:
        raise InvalidEntityType(type(entity_df))


def _get_historical_features_without_entity_df(
    config: RepoConfig,
    snowflake_conn: SnowflakeConnection,
    feature_views: List[FeatureView],
    feature_refs: List[str],
    registry: BaseRegistry,
    project: str,
    full_feature_names: bool,
    start_date: Optional[datetime],
    end_date: Optional[datetime],
) -> SnowflakeRetrievalJob:
    """
    Retrieves historical features for a time range instead of an entity dataframe.

    The left side of the point-in-time join is built from the entity keys observed
    in the feature view sources between start_date and end_date, each joined as of
    end_date, so every entity gets its latest feature values within the TTL.
    """
    start_date, end_date = compute_non_entity_date_range(
        feature_views,
        start_date=start_date,
        end_date=end_date,
    )

    query_context = offline_utils.get_feature_view_query_context(
        feature_refs,
        feature_views,
        registry,
        project,
        (start_date, end_date),
    )
    query_context = _fix_entity_selections_identifiers(query_context)

    entity_df_event_timestamp_col = offline_utils.DEFAULT_ENTITY_DF_EVENT_TIMESTAMP_COL
    join_keys = offline_utils.gather_all_entities(query_context)
    entity_df_columns = {
        column: None for column in join_keys + [entity_df_event_timestamp_col]
    }.keys()

    entity_query = _build_non_entity_left_table_query(
        query_context=query_context,
        join_keys=join_keys,
        start_date=start_date,
        end_date=end_date,
        entity_df_event_timestamp_col=entity_df_event_timestamp_col,
    )

    @contextlib.contextmanager
    def query_generator() -> Iterator[str]:
        table_name = offline_utils.get_temp_entity_table_name()

        _upload_entity_df(entity_query, snowflake_conn, config, table_name)

        yield offline_utils.build_point_in_time_query(
            query_context,
            left_table_query_string=table_name,
            entity_df_event_timestamp_col=entity_df_event_timestamp_col,
            entity_df_columns=entity_df_columns,
            query_template=MULTIPLE_FEATURE_VIEW_POINT_IN_TIME_JOIN,
            full_feature_names=full_feature_names,
        )

    return SnowflakeRetrievalJob(
        query=query_generator,
        snowflake_conn=snowflake_conn,
        config=config,
        full_feature_names=full_feature_names,
        on_demand_feature_views=OnDemandFeatureView.get_requested_odfvs(
            feature_refs, project, registry
        ),
        feature_views=feature_views,
        metadata=RetrievalMetadata(
            features=feature_refs,
            keys=join_keys,
            min_event_timestamp=start_date,
            max_event_timestamp=end_date,
        ),
    )


def _build_non_entity_left_table_query(
    query_context: List[offline_utils.FeatureViewQueryContext],
    join_keys: List[str],
    start_date: datetime,
    end_date: datetime,
    entity_df_event_timestamp_col: str,
) -> str:
    """
    Builds the query that stands in for the entity dataframe in non-entity mode.

    It selects the distinct join keys of every feature view with entities whose
    source has events between start_date and end_date, fills the join keys a
    feature view does not have with NULL, and sets the event timestamp of every
    row to end_date. Feature views without entities join on the timestamp alone,
    so they do not contribute rows. When no feature view has entities, the query
    returns a single row holding end_date.

    The entity selections of the query context must already be quoted with
    _fix_entity_selections_identifiers.
    """
    end_timestamp = _to_snowflake_timestamp_literal(end_date)

    entity_selects = []
    for context in query_context:
        if not context.entities:
            continue
        selections = dict(zip(context.entities, context.entity_selections))
        columns = ", ".join(
            selections.get(join_key, f'NULL AS "{join_key}"') for join_key in join_keys
        )
        timestamp_filter = get_timestamp_filter_sql(
            start_date, end_date, context.timestamp_field, tz=timezone.utc
        )
        entity_selects.append(
            f"SELECT DISTINCT {columns} "
            f"FROM {context.table_subquery} "
            f"WHERE {timestamp_filter}"
        )

    if not entity_selects:
        return f'SELECT {end_timestamp} AS "{entity_df_event_timestamp_col}"'

    entity_union = "\n    UNION\n    ".join(entity_selects)
    return f"""SELECT *, {end_timestamp} AS "{entity_df_event_timestamp_col}"
FROM (
    {entity_union}
)"""


def _to_snowflake_timestamp_literal(timestamp: datetime) -> str:
    return f"TIMESTAMP '{timestamp.astimezone(timezone.utc).isoformat()}'"


def _fix_entity_selections_identifiers(query_context) -> list:
    for i, qc in enumerate(query_context):
        for j, es in enumerate(qc.entity_selections):
            query_context[i].entity_selections[j] = f'"{es}"'.replace(" AS ", '" AS "')

    return query_context


def _get_entity_df_event_timestamp_range(
    entity_df: Union[pd.DataFrame, str],
    entity_df_event_timestamp_col: str,
    snowflake_conn: SnowflakeConnection,
) -> Tuple[datetime, datetime]:
    if isinstance(entity_df, pd.DataFrame):
        entity_df_event_timestamp = entity_df.loc[
            :, entity_df_event_timestamp_col
        ].infer_objects()
        if pd.api.types.is_string_dtype(entity_df_event_timestamp):
            entity_df_event_timestamp = pd.to_datetime(
                entity_df_event_timestamp, utc=True
            )
        entity_df_event_timestamp_range = (
            entity_df_event_timestamp.min().to_pydatetime(),
            entity_df_event_timestamp.max().to_pydatetime(),
        )
    elif isinstance(entity_df, str):
        entity_df_event_timestamp_range = _query_event_timestamp_range(
            f"({entity_df})", entity_df_event_timestamp_col, snowflake_conn, entity_df
        )
    else:
        raise InvalidEntityType(type(entity_df))

    return entity_df_event_timestamp_range


def _query_event_timestamp_range(
    from_expression: str,
    entity_df_event_timestamp_col: str,
    snowflake_conn: SnowflakeConnection,
    entity_df: str,
) -> Tuple[datetime, datetime]:
    query = f'SELECT MIN("{entity_df_event_timestamp_col}") AS "min_value", MAX("{entity_df_event_timestamp_col}") AS "max_value" FROM {from_expression}'
    results = execute_snowflake_statement(snowflake_conn, query).fetchall()

    timestamp_range = cast(Tuple[datetime, datetime], results[0])
    if timestamp_range[0] is None or timestamp_range[1] is None:
        raise EntitySQLEmptyResults(entity_df)
    return timestamp_range


def _get_uploaded_entity_df_event_timestamp_range(
    entity_df: Union[pd.DataFrame, str],
    table_name: str,
    entity_df_event_timestamp_col: str,
    snowflake_conn: SnowflakeConnection,
    entity_df_event_timestamp_range: Tuple[datetime, datetime],
) -> Tuple[datetime, datetime]:
    """Return the entity timestamp range of the uploaded entity table.

    A SQL entity_df is re-executed by _upload_entity_df, so it may return rows
    that were not there when entity_df_event_timestamp_range was measured.
    Measure the uploaded table instead. A DataFrame is uploaded as is, so its
    range is still accurate.
    """
    if isinstance(entity_df, str):
        return _query_event_timestamp_range(
            f'"{table_name}"',
            entity_df_event_timestamp_col,
            snowflake_conn,
            entity_df,
        )
    return entity_df_event_timestamp_range


def _pruning_timestamp_range(
    entity_df_event_timestamp_range: Tuple[datetime, datetime],
) -> Tuple[datetime, datetime]:
    """Adjust the entity timestamp range for feature-table pruning.

    The minimum is converted to UTC so that get_feature_view_query_context
    subtracts the TTL as elapsed time, matching the per-row TTL in SQL. Wall-clock
    subtraction on a ZoneInfo datetime is off by an hour across DST transitions.

    The maximum is padded by a millisecond because Python datetimes hold
    microseconds while the uploaded entity rows and feature table can hold
    nanoseconds. It is converted to UTC first: datetime arithmetic resets
    ``fold`` (PEP 495), so padding an ambiguous fall-back time in its own zone
    would move the bound an hour earlier.
    """
    min_ts, max_ts = entity_df_event_timestamp_range
    if min_ts.tzinfo is not None:
        min_ts = min_ts.astimezone(timezone.utc)
    if max_ts.tzinfo is not None:
        max_ts = max_ts.astimezone(timezone.utc)
    return min_ts, max_ts + timedelta(milliseconds=1)


MULTIPLE_FEATURE_VIEW_POINT_IN_TIME_JOIN = """
/*
 0. Compute a deterministic hash for the `left_table_query_string` that will be used throughout
 all the logic as the field to GROUP BY the data.
*/
WITH "entity_dataframe" AS (
    SELECT *,
        "{{entity_df_event_timestamp_col}}" AS "entity_timestamp"
        {% for featureview in featureviews %}
            {% if featureview.entities %}
            ,(
                {% for entity in featureview.entities %}
                    CAST(LENGTH(CAST("{{entity}}" AS VARCHAR)) AS VARCHAR) || ':' || CAST("{{entity}}" AS VARCHAR) ||
                {% endfor %}
                CAST("{{entity_df_event_timestamp_col}}" AS VARCHAR)
            ) AS "{{featureview.name}}__entity_row_unique_id"
            {% else %}
            ,CAST("{{entity_df_event_timestamp_col}}" AS VARCHAR) AS "{{featureview.name}}__entity_row_unique_id"
            {% endif %}
        {% endfor %}
    FROM "{{ left_table_query_string }}"
),

{% for featureview in featureviews %}

/*
 1. Only select the required columns with entities of the featureview.
*/

"{{ featureview.name }}__entity_dataframe" AS (
    SELECT
        {{ featureview.entities | map('tojson') | join(', ')}}{% if featureview.entities %},{% else %}{% endif %}
        "entity_timestamp",
        "{{featureview.name}}__entity_row_unique_id"
    FROM "entity_dataframe"
    GROUP BY
        {{ featureview.entities | map('tojson') | join(', ')}}{% if featureview.entities %},{% else %}{% endif %}
        "entity_timestamp",
        "{{featureview.name}}__entity_row_unique_id"
),

/*
2. Use subquery to prepare event_timestamp, created_timestamp, entity columns and feature columns.
*/

"{{ featureview.name }}__subquery" AS (
    SELECT
        "{{ featureview.timestamp_field }}" as "event_timestamp",
        {{'"' ~ featureview.created_timestamp_column ~ '" as "created_timestamp",' if featureview.created_timestamp_column else '' }}
        {{featureview.entity_selections | join(', ')}}{% if featureview.entity_selections %},{% else %}{% endif %}
        {% for feature in featureview.features %}
            "{{ feature }}" as {% if full_feature_names %}"{{ featureview.name }}__{{featureview.field_mapping.get(feature, feature)}}"{% else %}"{{ featureview.field_mapping.get(feature, feature) }}"{% endif %}{% if loop.last %}{% else %}, {% endif %}
        {% endfor %}
    FROM {{ featureview.table_subquery }}
    WHERE
        "{{ featureview.timestamp_field }}" <= TIMESTAMP '{{ featureview.max_event_timestamp }}'
    {% if featureview.ttl %}
        AND "{{ featureview.timestamp_field }}" >= TIMESTAMP '{{ featureview.min_event_timestamp }}'
    {% endif %}
),

/*
3. If the `created_timestamp_column` has been set, we need to
deduplicate the data first. This is done by calculating the
`MAX(created_at_timestamp)` for each event_timestamp and joining back on the subquery.
Otherwise, the ASOF JOIN can have unstable side effects
https://docs.snowflake.com/en/sql-reference/constructs/asof-join#expected-behavior-when-ties-exist-in-the-right-table
*/

{% if featureview.created_timestamp_column %}
"{{ featureview.name }}__dedup" AS (
    SELECT *
    FROM "{{ featureview.name }}__subquery"
    INNER JOIN (
        SELECT
            {{ featureview.entities | map('tojson') | join(', ')}}{% if featureview.entities %},{% else %}{% endif %}
            "event_timestamp",
            MAX("created_timestamp") AS "created_timestamp"
        FROM "{{ featureview.name }}__subquery"
        GROUP BY {{ featureview.entities | map('tojson') | join(', ')}}{% if featureview.entities %},{% else %}{% endif %} "event_timestamp"
        )
    USING({{ featureview.entities | map('tojson') | join(', ')}}{% if featureview.entities %},{% else %}{% endif %} "event_timestamp", "created_timestamp")
),
{% endif %}

/*
4. Make ASOF JOIN of deduplicated feature CTE on reduced entity dataframe.
*/

"{{ featureview.name }}__asof_join" AS (
    SELECT
        e.*,
        v.*
    FROM "{{ featureview.name }}__entity_dataframe" e
    ASOF JOIN {% if featureview.created_timestamp_column %}"{{ featureview.name }}__dedup"{% else %}"{{ featureview.name }}__subquery"{% endif %} v
    MATCH_CONDITION (e."entity_timestamp" >= v."event_timestamp")
    {% if featureview.entities %} USING({{ featureview.entities | map('tojson') | join(', ')}}) {% endif %}
),

/*
5. If TTL is configured filter the CTE to remove rows where the feature values are older than the configured ttl.
*/

"{{ featureview.name }}__ttl" AS (
    SELECT *
    FROM "{{ featureview.name }}__asof_join"
    {% if featureview.ttl == 0 %}{% else %}
    WHERE "event_timestamp" >= TIMESTAMPADD(second,-{{ featureview.ttl }},"entity_timestamp")
    {% endif %}
){% if loop.last %}{% else %}, {% endif %}

{% endfor %}
/*
 Join the outputs of multiple time travel joins to a single table.
 The entity_dataframe dataset being our source of truth here.
 */

SELECT "{{ final_output_feature_names | join('", "')}}"
FROM "entity_dataframe"
{% for featureview in featureviews %}
LEFT JOIN (
    SELECT
        "{{featureview.name}}__entity_row_unique_id"
        {% for feature in featureview.features %}
            ,{% if full_feature_names %}"{{ featureview.name }}__{{featureview.field_mapping.get(feature, feature)}}"{% else %}"{{ featureview.field_mapping.get(feature, feature) }}"{% endif %}
        {% endfor %}
    FROM "{{ featureview.name }}__ttl"
) "{{ featureview.name }}__ttl" USING ("{{featureview.name}}__entity_row_unique_id")
{% endfor %}
"""
