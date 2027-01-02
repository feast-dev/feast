from __future__ import annotations

from datetime import datetime, timedelta
from math import isfinite
from numbers import Integral, Real
from typing import Literal
from urllib.parse import quote

import pandas as pd
import pyarrow as pa
from pydantic import Field, SecretStr

from feast.data_source import DataSource
from feast.errors import (
    FeastEntityDFMissingColumnsError,
    FeastExtrasDependencyImportError,
    FeastOfflineStoreUnsupportedDataSource,
)
from feast.feature_view import DUMMY_ENTITY_ID, DUMMY_ENTITY_VAL, FeatureView
from feast.infra.offline_stores import offline_utils
from feast.infra.offline_stores.offline_store import (
    OfflineStore,
    RetrievalJob,
    RetrievalMetadata,
)
from feast.infra.registry.base_registry import BaseRegistry
from feast.on_demand_feature_view import OnDemandFeatureView
from feast.repo_config import FeastConfigBaseModel, RepoConfig
from feast.utils import (
    _get_requested_feature_views_to_features_dict,
    compute_non_entity_date_range,
    to_naive_utc,
)

from .doris_source import DorisSource, quote_identifier

# Doris may report physical column names for prepared statements. ConnectorX
# prepares queries for metadata even with protocol="text". Disable preparation
# for each outer SELECT so metadata and result columns use the same aliases.
_SELECT = "SELECT /*+ SET_VAR(enable_server_side_prepared_statement=false) */"


class DorisOfflineStoreConfig(FeastConfigBaseModel):
    """Connection to the MySQL-compatible frontend of Apache Doris."""

    type: Literal["doris"] = "doris"
    host: str
    port: int = Field(default=9030, ge=1, le=65535)
    database: str
    user: str
    password: SecretStr = SecretStr("")


def read_sql(config: RepoConfig, query: str) -> pa.Table:
    try:
        import connectorx
    except ImportError as exc:
        raise FeastExtrasDependencyImportError("doris", str(exc)) from exc

    store = config.offline_store
    if not isinstance(store, DorisOfflineStoreConfig):
        raise TypeError("DorisSource requires a Doris offline store")
    user = quote(store.user, safe="")
    password = quote(store.password.get_secret_value(), safe="")
    database = quote(store.database, safe="")
    # Force TCP. The MySQL driver otherwise probes @@socket on localhost,
    # a system variable Doris does not implement.
    uri = f"mysql://{user}:{password}@{store.host}:{store.port}/{database}?prefer_socket=false"
    table = connectorx.read_sql(uri, query, return_type="arrow", protocol="text")
    # Feast uses timestamps for date-valued features. Convert midnight dates
    # consistently for schema inference and for materialization.
    for index, field in enumerate(table.schema):
        if pa.types.is_date(field.type):
            table = table.set_column(
                index, field.name, table.column(index).cast(pa.timestamp("us"))
            )
    return table


def read_schema(config: RepoConfig, relation: str) -> pa.Schema:
    return read_sql(config, f"{_SELECT} * FROM {relation} AS src LIMIT 0").schema


class DorisRetrievalJob(RetrievalJob):
    def __init__(
        self,
        config: RepoConfig,
        query: str,
        *,
        full_feature_names: bool = False,
        on_demand_feature_views: list[OnDemandFeatureView] | None = None,
        metadata: RetrievalMetadata | None = None,
        entities: pa.Table | None = None,
    ) -> None:
        self._config = config
        self._query = query
        self._full_feature_names = full_feature_names
        self._on_demand_feature_views = on_demand_feature_views or []
        self._metadata = metadata
        self._entities = entities

    @property
    def full_feature_names(self) -> bool:
        return self._full_feature_names

    @property
    def on_demand_feature_views(self) -> list[OnDemandFeatureView]:
        return self._on_demand_feature_views

    @property
    def metadata(self) -> RetrievalMetadata | None:
        return self._metadata

    def to_sql(self) -> str:
        return self._query

    def _to_arrow_internal(self, timeout: int | None = None) -> pa.Table:
        result = read_sql(self._config, self._query)
        if self._entities is None:
            return result
        # Only keys and timestamps were sent to Doris. Restore all original
        # columns, including request features, without coercing their types.
        entities = self._entities.take(result.column("__feast_id"))
        for name in result.column_names:
            if name != "__feast_id":
                entities = entities.append_column(name, result.column(name))
        return entities

    def _to_df_internal(self, timeout: int | None = None) -> pd.DataFrame:
        return self._to_arrow_internal(timeout).to_pandas()


def _source(source: DataSource | None) -> DorisSource:
    if not isinstance(source, DorisSource):
        raise FeastOfflineStoreUnsupportedDataSource("doris", type(source).__name__)
    return source


def _timestamp(value: datetime) -> str:
    return f"CAST('{to_naive_utc(value):%Y-%m-%d %H:%M:%S.%f}' AS DATETIME(6))"


def _columns(names: list[str]) -> str:
    return ", ".join(quote_identifier(name) for name in names)


def _pull_query(
    source: DorisSource,
    keys: list[str],
    features: list[str],
    timestamp: str,
    created: str | None,
    start: datetime | None,
    end: datetime | None,
    *,
    latest: bool,
) -> str:
    times = [timestamp] + ([created] if created else [])
    fields = _columns(list(dict.fromkeys(keys + features + times)))
    filters = []
    if start is not None:
        filters.append(f"{quote_identifier(timestamp)} >= {_timestamp(start)}")
    if end is not None:
        filters.append(f"{quote_identifier(timestamp)} <= {_timestamp(end)}")
    where = " WHERE " + " AND ".join(filters) if filters else ""
    relation = f"FROM {source.get_table_query_string()} AS src{where}"
    if not latest:
        return f"{_SELECT} {fields} {relation}"

    partition = f"PARTITION BY {_columns(keys)} " if keys else ""
    order = ", ".join(f"{quote_identifier(t)} DESC" for t in times)
    dummy = "" if keys else f", '{DUMMY_ENTITY_VAL}' AS {DUMMY_ENTITY_ID}"
    return f"""
        {_SELECT} {fields}{dummy} FROM (
            SELECT {fields}, ROW_NUMBER() OVER ({partition}ORDER BY {order}) AS __feast_rank
            {relation}
        ) AS ranked WHERE __feast_rank = 1
    """


class DorisOfflineStore(OfflineStore):
    """Read features from Apache Doris through ConnectorX."""

    supports_filter_by_created_timestamp = True

    @staticmethod
    def pull_latest_from_table_or_query(
        config: RepoConfig,
        data_source: DataSource,
        join_key_columns: list[str],
        feature_name_columns: list[str],
        timestamp_field: str,
        created_timestamp_column: str | None,
        start_date: datetime,
        end_date: datetime,
    ) -> RetrievalJob:
        query = _pull_query(
            _source(data_source),
            join_key_columns,
            feature_name_columns,
            timestamp_field,
            created_timestamp_column,
            start_date,
            end_date,
            latest=True,
        )
        return DorisRetrievalJob(config, query)

    @staticmethod
    def pull_all_from_table_or_query(
        config: RepoConfig,
        data_source: DataSource,
        join_key_columns: list[str],
        feature_name_columns: list[str],
        timestamp_field: str,
        created_timestamp_column: str | None = None,
        start_date: datetime | None = None,
        end_date: datetime | None = None,
    ) -> RetrievalJob:
        query = _pull_query(
            _source(data_source),
            join_key_columns,
            feature_name_columns,
            timestamp_field,
            created_timestamp_column,
            start_date,
            end_date,
            latest=False,
        )
        return DorisRetrievalJob(config, query)

    @staticmethod
    def get_historical_features(
        config: RepoConfig,
        feature_views: list[FeatureView],
        feature_refs: list[str],
        entity_df: pd.DataFrame | str | None,
        registry: BaseRegistry,
        project: str,
        full_feature_names: bool = False,
        filter_by_created_timestamp: bool = False,
        start_date: datetime | None = None,
        end_date: datetime | None = None,
    ) -> RetrievalJob:
        odfvs = OnDemandFeatureView.get_requested_odfvs(feature_refs, project, registry)
        requested, _ = _get_requested_feature_views_to_features_dict(
            feature_refs, feature_views, odfvs
        )
        keys = offline_utils.get_expected_join_keys(
            project, feature_views, registry
        ) - {DUMMY_ENTITY_ID}
        if entity_df is None:
            start, end = compute_non_entity_date_range(
                feature_views, start_date, end_date
            )
            entity_df = _range_entities(feature_views, sorted(keys), start, end)
        if isinstance(entity_df, str):
            sql = entity_df.strip().removesuffix(";")
            frame = read_schema(config, f"({sql})").empty_table().to_pandas()
        else:
            frame = entity_df
        timestamp = offline_utils.infer_event_timestamp_from_entity_df(
            frame.dtypes.to_dict()
        )
        if missing := keys.difference(frame.columns):
            raise FeastEntityDFMissingColumnsError(keys, missing)

        metadata = RetrievalMetadata(
            features=feature_refs, keys=[c for c in frame.columns if c != timestamp]
        )
        entities = None
        if isinstance(entity_df, str):
            query = f"SELECT entities.*, ROW_NUMBER() OVER (ORDER BY {quote_identifier(timestamp)}) AS __feast_id FROM ({sql}) AS entities"
            output = list(frame.columns)
        else:
            entities = pa.Table.from_pandas(frame, preserve_index=False)
            times = pd.to_datetime(frame[timestamp], utc=True)
            metadata.min_event_timestamp = times.min()
            metadata.max_event_timestamp = times.max()
            query = _entity_query(frame, sorted(keys), timestamp, times)
            output = ["__feast_id"]

        # Rank each view separately so a many-to-many join cannot multiply
        # entity rows. The row id distinguishes identical keys and timestamps.
        for index, (view, features) in enumerate(requested.items()):
            query, names = _join_view(
                query,
                view,
                features,
                timestamp,
                index,
                full_feature_names,
                filter_by_created_timestamp,
            )
            output.extend(names)

        return DorisRetrievalJob(
            config,
            f"{_SELECT} {_columns(output)} FROM ({query}) AS joined",
            full_feature_names=full_feature_names,
            on_demand_feature_views=odfvs,
            metadata=metadata,
            entities=entities,
        )


def _range_entities(
    views: list[FeatureView], keys: list[str], start: datetime, end: datetime
) -> str:
    """Use distinct key/time pairs from every requested view as entity rows."""
    queries = []
    for view in views:
        source = _source(view.batch_source)
        physical = {v: k for k, v in source.field_mapping.items()}
        columns = {
            view.projection.join_key_map.get(key.name, key.name): physical.get(
                key.name, key.name
            )
            for key in view.entity_columns
            if key.name != DUMMY_ENTITY_ID
        }
        if columns.keys() != set(keys):
            raise ValueError(
                "Provide entity_df when Doris feature views have different join keys"
            )
        fields = [
            f"{quote_identifier(columns[k])} AS {quote_identifier(k)}" for k in keys
        ]
        ts = quote_identifier(
            physical.get(source.timestamp_field, source.timestamp_field)
        )
        fields.append(f"{ts} AS event_timestamp")
        queries.append(
            f"SELECT DISTINCT {', '.join(fields)} FROM {source.get_table_query_string()} AS src "
            f"WHERE {ts} BETWEEN {_timestamp(start)} AND {_timestamp(end)}"
        )
    if not queries:
        raise ValueError("Doris range retrieval requires at least one feature view")
    return " UNION ".join(queries)


def _join_view(
    query: str,
    view: FeatureView,
    features: list[str],
    timestamp: str,
    index: int,
    full_feature_names: bool,
    filter_by_created_timestamp: bool,
) -> tuple[str, list[str]]:
    source = _source(view.batch_source)
    physical = {v: k for k, v in source.field_mapping.items()}

    def column(name: str) -> str:
        return "f." + quote_identifier(physical.get(name, name))

    event = column(source.timestamp_field)
    cutoff = "e." + quote_identifier(timestamp)
    conditions = [f"{event} <= {cutoff}"]
    for key in view.entity_columns:
        if key.name != DUMMY_ENTITY_ID:
            alias = view.projection.join_key_map.get(key.name, key.name)
            conditions.append(f"{column(key.name)} = e.{quote_identifier(alias)}")
    if view.ttl:
        ttl_us = view.ttl // timedelta(microseconds=1)
        conditions.append(f"{event} >= MICROSECONDS_SUB({cutoff}, {ttl_us})")
    order = f"{event} DESC"
    if source.created_timestamp_column:
        created = column(source.created_timestamp_column)
        order += f", {created} DESC"
        if filter_by_created_timestamp:
            conditions.append(f"{created} <= {cutoff}")

    prefix = view.projection.name_alias or view.name
    selections = []
    output = []
    for feature in features:
        name = f"{prefix}__{feature}" if full_feature_names else feature
        output.append(name)
        selections.append(f"{column(feature)} AS {quote_identifier(name)}")

    query = f"""
        SELECT * FROM (
            SELECT e.*, {", ".join(selections)},
                   ROW_NUMBER() OVER (PARTITION BY e.__feast_id ORDER BY {order}) AS __feast_rank_{index}
            FROM ({query}) AS e
            LEFT JOIN {source.get_table_query_string()} AS f ON {" AND ".join(conditions)}
        ) AS ranked WHERE __feast_rank_{index} = 1
    """
    return query, output


def _key_literal(value: object) -> str:
    if pd.isna(value):
        return "NULL"
    if isinstance(value, str):
        # Hex avoids SQL-mode-dependent escaping of quotes and backslashes.
        return f"UNHEX('{value.encode().hex()}')"
    if isinstance(value, Integral):
        return str(int(value))
    if isinstance(value, Real) and isfinite(value):
        return str(float(value))
    raise TypeError(f"Unsupported Doris entity key type: {type(value).__name__}")


def _entity_query(
    frame: pd.DataFrame, keys: list[str], timestamp: str, times: pd.Series
) -> str:
    if frame.empty or times.isna().any():
        raise ValueError("Doris requires non-empty entity rows with valid timestamps")
    rows = []
    for i, row in enumerate(frame[keys].to_numpy(dtype=object)):
        fields = [
            f"CAST({i} AS BIGINT) AS __feast_id",
            f"{_timestamp(times.iloc[i])} AS {quote_identifier(timestamp)}",
        ]
        fields.extend(
            f"{_key_literal(v)} AS {quote_identifier(k)}" for k, v in zip(keys, row)
        )
        rows.append("SELECT " + ", ".join(fields))
    return " UNION ALL ".join(rows)
