import random
import string
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple, Union

import ibis
import numpy as np
import pandas as pd
import pyarrow
from ibis.expr import datatypes as dt
from ibis.expr.types import Table

from feast.data_source import DataSource
from feast.errors import (
    FeatureNameCollisionError,
    RequestDataOverriddenByFeatureError,
)
from feast.feature_logging import LoggingConfig, LoggingSource
from feast.feature_view import FeatureView
from feast.infra.offline_stores import offline_utils
from feast.infra.offline_stores.file_source import (
    FileLoggingDestination,
    FileSource,
)
from feast.infra.offline_stores.offline_store import (
    RetrievalJob,
    RetrievalMetadata,
)
from feast.infra.offline_stores.offline_utils import (
    get_pyarrow_schema_from_batch_source,
)
from feast.infra.registry.base_registry import BaseRegistry
from feast.on_demand_feature_view import OnDemandFeatureView
from feast.repo_config import RepoConfig
from feast.saved_dataset import SavedDatasetStorage


def read_mlflow_data_source(data_source: DataSource) -> Optional[Table]:
    """Shared helper for ibis-based offline stores to read from MlflowDatasetSource.

    Returns an ibis Table if ``data_source`` is an ``MlflowDatasetSource``,
    otherwise returns ``None`` so the caller can fall through to other readers.
    Gracefully returns ``None`` when the ``mlflow`` package is not installed.

    Delegates fully to ``data_source.to_arrow()`` which handles:
      - Auth (token resolution + ContextVar scoping)
      - Tracking URI (thread-safe global mutation)
      - Mode dispatch (GenAI vs Artifact)
      - Short-lived TTL caching
    """
    try:
        from feast.infra.data_sources.mlflow.mlflow_dataset_source import (
            MlflowDatasetSource,
        )
    except ImportError:
        return None

    if not isinstance(data_source, MlflowDatasetSource):
        return None

    arrow_table = data_source.to_arrow()
    return ibis.memtable(arrow_table)


def _get_entity_schema(entity_df: pd.DataFrame) -> Dict[str, np.dtype]:
    return dict(zip(entity_df.columns, entity_df.dtypes))


def resolve_local_path(uri: str, repo_path: Optional[str]) -> str:
    """Resolve a relative path against the feature repo. Remote URIs are unchanged."""
    if uri.startswith("file:///"):
        return uri[len("file://") :]
    if "://" in uri:
        return uri
    return FileSource.get_uri_for_file_path(repo_path=repo_path, uri=uri)


def _repo_path(config: RepoConfig) -> Optional[str]:
    """The feature repo path, or None (not "None") when the config has none."""
    return str(config.repo_path) if config.repo_path else None


def pull_latest_from_table_or_query_ibis(
    config: RepoConfig,
    data_source: DataSource,
    join_key_columns: List[str],
    feature_name_columns: List[str],
    timestamp_field: str,
    created_timestamp_column: Optional[str],
    start_date: datetime,
    end_date: datetime,
    data_source_reader: Callable[[DataSource, Optional[str]], Table],
    data_source_writer: Callable[[pyarrow.Table, DataSource, Optional[str]], None],
    staging_location: Optional[str] = None,
    staging_location_endpoint_override: Optional[str] = None,
) -> RetrievalJob:
    fields = join_key_columns + feature_name_columns + [timestamp_field]
    if created_timestamp_column:
        fields.append(created_timestamp_column)
    start_date = start_date.astimezone(tz=timezone.utc).replace(tzinfo=None)
    end_date = end_date.astimezone(tz=timezone.utc).replace(tzinfo=None)

    table = data_source_reader(data_source, _repo_path(config))

    table = table.select(*fields)

    # TODO get rid of this fix
    if "__log_date" in table.columns:
        table = table.drop("__log_date")

    table = table.filter(
        ibis.and_(
            _comparable_timestamp(table[timestamp_field]) >= ibis.literal(start_date),
            _comparable_timestamp(table[timestamp_field]) <= ibis.literal(end_date),
        )
    )

    table = deduplicate(
        table=table,
        group_by_cols=join_key_columns,
        event_timestamp_col=timestamp_field,
        created_timestamp_col=created_timestamp_column,
    )

    return IbisRetrievalJob(
        table=table,
        on_demand_feature_views=[],
        full_feature_names=False,
        metadata=None,
        data_source_writer=data_source_writer,
        staging_location=staging_location,
        staging_location_endpoint_override=staging_location_endpoint_override,
        repo_path=_repo_path(config),
    )


def _comparable_timestamp(column):
    """Cast a timestamp column for comparison with a window bound, keeping any zone.

    DuckDB 2 refuses to cast TIMESTAMPTZ_NS, which is what pandas writes by default, to a
    TIMESTAMP without a zone, and ibis reports that column's type as unknown.
    """
    column_type = column.type()
    if column_type.is_unknown():
        return column.cast(dt.Timestamp(timezone="UTC"))
    timezone = getattr(column_type, "timezone", None)
    return column.cast(dt.Timestamp(timezone=timezone) if timezone else "timestamp")


def _get_entity_df_event_timestamp_range(
    entity_df: pd.DataFrame, entity_df_event_timestamp_col: str
) -> Tuple[datetime, datetime]:
    entity_df_event_timestamp = entity_df.loc[
        :, entity_df_event_timestamp_col
    ].infer_objects()
    if pd.api.types.is_string_dtype(
        entity_df_event_timestamp
    ) or pd.api.types.is_object_dtype(entity_df_event_timestamp):
        entity_df_event_timestamp = pd.to_datetime(entity_df_event_timestamp, utc=True)
    entity_df_event_timestamp_range = (
        entity_df_event_timestamp.min().to_pydatetime(),
        entity_df_event_timestamp.max().to_pydatetime(),
    )

    return entity_df_event_timestamp_range


def _to_utc(entity_df: pd.DataFrame, event_timestamp_col):
    entity_df_event_timestamp = entity_df.loc[:, event_timestamp_col].infer_objects()

    if pd.api.types.is_string_dtype(
        entity_df_event_timestamp
    ) or pd.api.types.is_object_dtype(entity_df_event_timestamp):
        entity_df_event_timestamp = pd.to_datetime(entity_df_event_timestamp, utc=True)

    entity_df[event_timestamp_col] = entity_df_event_timestamp
    return entity_df


def _entity_row_id(entity_table: Table, columns: Iterable[str]):
    """Build an id that is the same only for rows with equal values in columns.

    Each value is length-prefixed so that different rows cannot concatenate to
    the same id (e.g. "1" + "11" and "11" + "1"), and a null value gets its own
    marker instead of turning the whole id into null.
    """
    r = ibis.literal("_")

    for e in columns:
        value = entity_table[e].cast("string")
        r = r.concat(
            value.isnull().ifelse(
                "N",
                value.length().cast("string").concat(":", value),
            )
        )

    return r


def _join_key_map(feature_view: FeatureView) -> Dict[str, str]:
    """Map each join key of the feature data to its column in the entity data.

    A projection's join_key_map may rename only some of the join keys; the
    others keep their own name.
    """
    return {
        column.name: feature_view.projection.join_key_map.get(column.name, column.name)
        for column in feature_view.entity_columns
    }


def _generate_row_id(
    entity_table: Table, feature_views: List[FeatureView], event_timestamp_col
) -> Table:
    all_entities = [event_timestamp_col]
    for fv in feature_views:
        all_entities.extend(_join_key_map(fv).values())

    entity_table = entity_table.mutate(
        entity_row_id=_entity_row_id(entity_table, set(all_entities))
    )

    return entity_table


def get_historical_features_ibis(
    config: RepoConfig,
    feature_views: List[FeatureView],
    feature_refs: List[str],
    entity_df: Union[pd.DataFrame, str],
    registry: BaseRegistry,
    project: str,
    data_source_reader: Callable[[DataSource, Optional[str]], Table],
    data_source_writer: Callable[[pyarrow.Table, DataSource, Optional[str]], None],
    full_feature_names: bool = False,
    staging_location: Optional[str] = None,
    staging_location_endpoint_override: Optional[str] = None,
    event_expire_timestamp_fn=None,
    filter_by_created_timestamp: bool = False,
) -> RetrievalJob:
    entity_schema = _get_entity_schema(
        entity_df=entity_df,
    )
    event_timestamp_col = offline_utils.infer_event_timestamp_from_entity_df(
        entity_schema=entity_schema,
    )

    # TODO get range with ibis
    timestamp_range = _get_entity_df_event_timestamp_range(
        entity_df, event_timestamp_col
    )

    entity_df = _to_utc(entity_df, event_timestamp_col)

    entity_table = ibis.memtable(entity_df)
    entity_table = _generate_row_id(entity_table, feature_views, event_timestamp_col)

    def read_fv(
        feature_view: FeatureView, feature_refs: List[str], full_feature_names: bool
    ) -> Tuple:
        if feature_view.batch_source is None:
            raise ValueError(
                f"Feature view '{feature_view.name}' has no batch_source and cannot be queried."
            )
        fv_table: Table = data_source_reader(
            feature_view.batch_source, _repo_path(config)
        )

        for old_name, new_name in feature_view.batch_source.field_mapping.items():
            if old_name in fv_table.columns:
                fv_table = fv_table.rename({new_name: old_name})

        timestamp_field = feature_view.batch_source.timestamp_field
        created_timestamp_column = feature_view.batch_source.created_timestamp_column

        # deduplicate() orders by created_timestamp_column whether or not the cutoff is
        # on, so this cannot be gated on it. Casting an already-UTC column is a no-op.
        utc_columns = [timestamp_field]
        if created_timestamp_column:
            utc_columns.append(created_timestamp_column)

        fv_table = fv_table.mutate(
            **{
                column: fv_table[column].cast(dt.Timestamp(timezone="UTC"))
                for column in utc_columns
            }
        )

        full_name_prefix = feature_view.projection.name_to_use()

        feature_refs = [
            fr.split(":")[1]
            for fr in feature_refs
            if fr.startswith(f"{full_name_prefix}:")
        ]

        # Use base name (without version) for column naming
        base_name_prefix = feature_view.projection.name_alias or feature_view.name

        if full_feature_names:
            fv_table = fv_table.rename(
                {f"{base_name_prefix}__{feature}": feature for feature in feature_refs}
            )

            feature_refs = [
                f"{base_name_prefix}__{feature}" for feature in feature_refs
            ]

        return (
            fv_table,
            timestamp_field,
            created_timestamp_column,
            _join_key_map(feature_view),
            feature_refs,
            feature_view.ttl,
        )

    res = point_in_time_join(
        entity_table=entity_table,
        feature_tables=[
            read_fv(feature_view, feature_refs, full_feature_names)
            for feature_view in feature_views
        ],
        event_timestamp_col=event_timestamp_col,
        event_expire_timestamp_fn=event_expire_timestamp_fn,
        filter_by_created_timestamp=filter_by_created_timestamp,
    )

    odfvs = OnDemandFeatureView.get_requested_odfvs(feature_refs, project, registry)

    # Which feature view owns each output column, in the order the join
    # processes the feature views. point_in_time_join keeps the first
    # contribution of a name, so this mirrors its winner.
    def _output_column(feature_view: FeatureView, feature: str) -> str:
        if not full_feature_names:
            return feature
        base_name_prefix = feature_view.projection.name_alias or feature_view.name
        return f"{base_name_prefix}__{feature}"

    column_owner: Dict[str, FeatureView] = {}
    for feature_view in feature_views:
        name_to_use = feature_view.projection.name_to_use()
        for ref in feature_refs:
            if not ref.startswith(f"{name_to_use}:"):
                continue
            column_owner.setdefault(
                _output_column(feature_view, ref.split(":")[1]), feature_view
            )

    # The joined table is what on-demand transforms read, so a fetched feature
    # that shares a name with a required request-data input would quietly feed
    # the transform the fetched value instead of the caller-supplied one
    # (request data lives in the entity dataframe, which the feature sides
    # overwrite). Reject the ambiguity rather than return a plausible-but-wrong
    # result.
    request_data_names = {
        name for odfv in odfvs for name in odfv.get_request_data_schema()
    }
    conflicting = request_data_names & set(column_owner)
    if conflicting:
        raise RequestDataOverriddenByFeatureError(
            conflicting_names=sorted(conflicting),
            on_demand_feature_views=[
                odfv.name
                for odfv in odfvs
                if request_data_names
                & set(odfv.get_request_data_schema())
                & conflicting
            ],
        )

    # A requested on-demand view reads its source features from the joined
    # table. If another feature view contributed a column with the same name,
    # the transform would silently compute from that other view's value, so
    # reject the implicit collision instead (explicit same-name refs are
    # already rejected by _validate_feature_refs).
    for odfv in odfvs:
        for projection in odfv.source_feature_view_projections.values():
            for feature in projection.features:
                column = (
                    f"{(projection.name_alias or projection.name)}__{feature.name}"
                    if full_feature_names
                    else feature.name
                )
                owner = column_owner.get(column)
                if owner is not None and owner.projection.name_to_use() != (
                    projection.name_to_use()
                ):
                    raise FeatureNameCollisionError(
                        [
                            f"{projection.name_to_use()}:{feature.name}",
                            f"{owner.projection.name_to_use()}:{feature.name}",
                        ],
                        full_feature_names,
                    )

    substrait_odfvs = [fv for fv in odfvs if fv.mode == "substrait"]
    for odfv in substrait_odfvs:
        res = odfv.transform_ibis(res, full_feature_names)
    return IbisRetrievalJob(
        res,
        [fv for fv in odfvs if fv.mode != "substrait"],
        full_feature_names,
        metadata=RetrievalMetadata(
            features=feature_refs,
            keys=list(set(entity_df.columns) - {event_timestamp_col}),
            min_event_timestamp=timestamp_range[0],
            max_event_timestamp=timestamp_range[1],
        ),
        data_source_writer=data_source_writer,
        staging_location=staging_location,
        staging_location_endpoint_override=staging_location_endpoint_override,
        repo_path=_repo_path(config),
    )


def pull_all_from_table_or_query_ibis(
    config: RepoConfig,
    data_source: DataSource,
    join_key_columns: List[str],
    feature_name_columns: List[str],
    timestamp_field: str,
    data_source_reader: Callable[[DataSource, Optional[str]], Table],
    data_source_writer: Callable[[pyarrow.Table, DataSource, Optional[str]], None],
    created_timestamp_column: Optional[str] = None,
    start_date: Optional[datetime] = None,
    end_date: Optional[datetime] = None,
    staging_location: Optional[str] = None,
    staging_location_endpoint_override: Optional[str] = None,
) -> RetrievalJob:
    timestamp_fields = [timestamp_field]
    if created_timestamp_column:
        timestamp_fields.append(created_timestamp_column)
    fields = join_key_columns + feature_name_columns + timestamp_fields
    if start_date:
        start_date = start_date.astimezone(tz=timezone.utc).replace(tzinfo=None)
    if end_date:
        end_date = end_date.astimezone(tz=timezone.utc).replace(tzinfo=None)

    table = data_source_reader(data_source, _repo_path(config))

    table = table.select(*fields)

    # TODO get rid of this fix
    if "__log_date" in table.columns:
        table = table.drop("__log_date")

    table = table.filter(
        ibis.and_(
            _comparable_timestamp(table[timestamp_field]) >= ibis.literal(start_date)
            if start_date
            else ibis.literal(True),
            _comparable_timestamp(table[timestamp_field]) <= ibis.literal(end_date)
            if end_date
            else ibis.literal(True),
        )
    )

    return IbisRetrievalJob(
        table=table,
        on_demand_feature_views=[],
        full_feature_names=False,
        metadata=None,
        data_source_writer=data_source_writer,
        staging_location=staging_location,
        staging_location_endpoint_override=staging_location_endpoint_override,
        repo_path=_repo_path(config),
    )


def write_logged_features_ibis(
    config: RepoConfig,
    data: Union[pyarrow.Table, Path],
    source: LoggingSource,
    logging_config: LoggingConfig,
    registry: BaseRegistry,
):
    destination = logging_config.destination
    assert isinstance(destination, FileLoggingDestination)

    table = ibis.read_parquet(data) if isinstance(data, Path) else ibis.memtable(data)

    if destination.partition_by:
        kwargs = {"partition_by": destination.partition_by}
    else:
        kwargs = {}

    # TODO always write to directory
    path = resolve_local_path(destination.path, _repo_path(config))
    if "://" not in path:
        Path(path).mkdir(parents=True, exist_ok=True)
    table.to_parquet(f"{path}/{uuid.uuid4().hex}-{{i}}.parquet", **kwargs)


def offline_write_batch_ibis(
    config: RepoConfig,
    feature_view: FeatureView,
    table: pyarrow.Table,
    progress: Optional[Callable[[int], Any]],
    data_source_writer: Callable[[pyarrow.Table, DataSource, Optional[str]], None],
):
    if feature_view.batch_source is None:
        raise ValueError(f"Feature view '{feature_view.name}' has no batch_source.")
    pa_schema, column_names = get_pyarrow_schema_from_batch_source(
        config, feature_view.batch_source
    )
    if column_names != table.column_names:
        raise ValueError(
            f"The input pyarrow table has schema {table.schema} with the incorrect columns {table.column_names}. "
            f"The schema is expected to be {pa_schema} with the columns (in this exact order) to be {column_names}."
        )

    data_source_writer(
        ibis.memtable(table), feature_view.batch_source, _repo_path(config)
    )


def deduplicate(
    table: Table,
    group_by_cols: List[str],
    event_timestamp_col: str,
    created_timestamp_col: Optional[str],
):
    order_by_fields = [ibis.desc(table[event_timestamp_col])]
    if created_timestamp_col:
        order_by_fields.append(ibis.desc(table[created_timestamp_col]))

    window = ibis.window(group_by=group_by_cols, order_by=order_by_fields, following=0)
    table = table.mutate(rn=ibis.row_number().over(window))

    return table.filter(table["rn"] == ibis.literal(0)).drop("rn")


def point_in_time_join(
    entity_table: Table,
    feature_tables: List[Tuple[Table, str, str, Dict[str, str], List[str], timedelta]],
    event_timestamp_col="event_timestamp",
    event_expire_timestamp_fn=None,
    filter_by_created_timestamp: bool = False,
):
    # TODO handle ttl
    all_entities = [event_timestamp_col]
    for (
        feature_table,
        timestamp_field,
        created_timestamp_field,
        join_key_map,
        _,
        _,
    ) in feature_tables:
        all_entities.extend(join_key_map.values())

    entity_table = entity_table.mutate(
        entity_row_id=_entity_row_id(entity_table, set(all_entities))
    )

    acc_table = entity_table

    # Track the columns we want to keep explicitly
    entity_columns = list(entity_table.columns)
    all_feature_cols: List[str] = []

    for (
        feature_table,
        timestamp_field,
        created_timestamp_field,
        join_key_map,
        feature_refs,
        ttl,
    ) in feature_tables:
        if ttl:
            if not event_expire_timestamp_fn:
                # Prefer epoch-second arithmetic over `timestamp + interval`.
                # ibis still emits sqlglot Interval(unit=<str>), which
                # sqlglot>=30.22 (mypyc) rejects during DuckDB SQL generation.
                ttl_seconds = int(ttl.total_seconds())
                feature_table = feature_table.mutate(
                    event_expire_timestamp=(
                        feature_table[timestamp_field].epoch_seconds() + ttl_seconds
                    ).as_timestamp("s")
                )
            else:
                alias = "".join(random.choices(string.ascii_uppercase, k=10))

                feature_table = feature_table.alias(alias).sql(
                    f"SELECT *, {event_expire_timestamp_fn(timestamp_field, ttl)} AS event_expire_timestamp FROM {alias}"
                )

        predicates = [
            feature_table[k] == entity_table[v] for k, v in join_key_map.items()
        ]

        predicates.append(
            feature_table[timestamp_field] <= entity_table[event_timestamp_col],
        )

        if filter_by_created_timestamp and created_timestamp_field:
            predicates.append(
                feature_table[created_timestamp_field]
                <= entity_table[event_timestamp_col],
            )

        if ttl:
            predicates.append(
                feature_table["event_expire_timestamp"]
                >= entity_table[event_timestamp_col]
            )

        # Select the columns used below from each side of the join, rather than
        # dropping the "_y" copies the join makes of clashing entity columns by
        # name: features, timestamps and created columns can end in "_y" too
        # (e.g. "pos_y").
        kept_columns = [timestamp_field]
        if created_timestamp_field:
            kept_columns.append(created_timestamp_field)
        kept_columns.extend(feature_refs)
        feature_table = feature_table.inner_join(
            entity_table, predicates, lname="", rname="{name}_y"
        ).select(
            entity_table["entity_row_id"],
            *[feature_table[c] for c in dict.fromkeys(kept_columns)],
        )

        feature_table = deduplicate(
            table=feature_table,
            group_by_cols=["entity_row_id"],
            event_timestamp_col=timestamp_field,
            created_timestamp_col=created_timestamp_field,
        )

        select_cols = ["entity_row_id"]
        select_cols.extend(feature_refs)
        feature_table = feature_table.select(select_cols)

        # Select each side's columns explicitly instead of relying on the join's
        # name resolution: a feature name that clashes with an entity column is
        # renamed to "{name}_yyyy" on the feature side, and the final select
        # below would then fail to find it. A feature ref that clashes with an
        # entity column wins (consistent with the inner join above, where the
        # entity's clashing copy is not selected), so the entity column it
        # shadows is not carried forward and the result cannot contain
        # duplicate column names. Columns accumulated by earlier feature tables
        # are re-selected from acc_table; refs new to this table come from
        # feature_table.
        shadowed = set(feature_refs) - set(all_feature_cols)
        # Exclude every name the accumulated table already carries (features
        # contributed by earlier joins AND the feature columns the current
        # table shadows), so the projection can never select one column twice
        # under different names: on a later join an entity column shadowed by
        # an earlier feature ref would otherwise be selected both as an entity
        # column and as the carried feature (duplicate name).
        entity_cols_out = [
            c
            for c in entity_columns
            if c != "entity_row_id" and c not in all_feature_cols and c not in shadowed
        ]
        current_new_cols = [
            c for c in dict.fromkeys(feature_refs) if c not in all_feature_cols
        ]
        # refs earlier feature tables contributed are kept as-is: when several
        # views contribute the same bare feature name (full_feature_names=False,
        # e.g. an on-demand view's source dependency and the view that owns it)
        # the first contribution wins and later ones are dropped, so the
        # requested name stays present in the result instead of disappearing
        # from both projections.
        carried_cols = list(all_feature_cols)
        acc_table = acc_table.left_join(
            feature_table,
            predicates=[feature_table.entity_row_id == acc_table.entity_row_id],
            lname="",
            rname="{name}_yyyy",
        ).select(
            *[acc_table[c] for c in entity_cols_out],
            acc_table["entity_row_id"],
            *[acc_table[c] for c in carried_cols],
            *[feature_table[c] for c in current_new_cols],
        )

        all_feature_cols.extend(current_new_cols)

    # Select only the columns we want: entity columns (minus entity_row_id,
    # minus any column a feature ref contributes) + all feature columns. The
    # feature refs are already deduplicated per table; deduplicate them across
    # tables too, so two feature views contributing the same bare feature name
    # (full_feature_names=False) keep the first contribution instead of
    # producing a duplicate column.
    entity_cols_out = [
        c
        for c in entity_columns
        if c != "entity_row_id" and c not in set(all_feature_cols)
    ]
    final_cols = entity_cols_out + list(dict.fromkeys(all_feature_cols))
    acc_table = acc_table.select(final_cols)

    return acc_table


def list_s3_files(path: str, endpoint_url: str) -> List[str]:
    import boto3

    s3 = boto3.client("s3", endpoint_url=endpoint_url)
    if path.startswith("s3://"):
        path = path[len("s3://") :]
    bucket, prefix = path.split("/", 1)
    # A single response holds at most 1,000 objects.
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix)
    files = [
        f"s3://{bucket}/{content['Key']}"
        for page in pages
        for content in page.get("Contents", [])
        if content["Key"].endswith("parquet")
    ]
    return files


class IbisRetrievalJob(RetrievalJob):
    def __init__(
        self,
        table,
        on_demand_feature_views,
        full_feature_names,
        metadata,
        data_source_writer,
        staging_location,
        staging_location_endpoint_override,
        repo_path,
    ) -> None:
        super().__init__()
        self.table = table
        self._on_demand_feature_views: List[OnDemandFeatureView] = (
            on_demand_feature_views
        )
        self._full_feature_names = full_feature_names
        self._metadata = metadata
        self.data_source_writer = data_source_writer
        self.staging_location = staging_location
        self.staging_location_endpoint_override = staging_location_endpoint_override
        self.repo_path = repo_path

    def _to_df_internal(self, timeout: Optional[int] = None) -> pd.DataFrame:
        return self.table.execute()

    def _to_arrow_internal(self, timeout: Optional[int] = None) -> pyarrow.Table:
        return self.table.to_pyarrow()

    @property
    def full_feature_names(self) -> bool:
        return self._full_feature_names

    @property
    def on_demand_feature_views(self) -> List[OnDemandFeatureView]:
        return self._on_demand_feature_views

    def persist(
        self,
        storage: SavedDatasetStorage,
        allow_overwrite: bool = False,
        timeout: Optional[int] = None,
    ):
        self.data_source_writer(
            self.table,
            storage.to_data_source(),
            self.repo_path,
            "overwrite",
            allow_overwrite,
        )

    @property
    def metadata(self) -> Optional[RetrievalMetadata]:
        return self._metadata

    def supports_remote_storage_export(self) -> bool:
        return self.staging_location is not None

    def to_remote_storage(self) -> List[str]:
        path = self.staging_location + f"/{str(uuid.uuid4())}"

        storage_options = (
            {"AWS_ENDPOINT_URL": self.staging_location_endpoint_override}
            if self.staging_location_endpoint_override
            else None
        )

        self.table.to_delta(path, storage_options=storage_options)

        return list_s3_files(path, self.staging_location_endpoint_override)
