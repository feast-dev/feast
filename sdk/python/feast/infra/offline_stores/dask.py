import contextlib
import json
import os
import shutil
import threading
import uuid
from datetime import date, datetime, timezone
from pathlib import Path
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    List,
    Literal,
    Optional,
    Set,
    Tuple,
    Union,
    cast,
)

import dask
import dask.dataframe as dd
import numpy as np
import pandas as pd
import pyarrow
import pyarrow.compute as pc
import pyarrow.dataset
import pyarrow.parquet as pq
import pytz
from pandas.api.types import is_integer_dtype, is_unsigned_integer_dtype
from pyarrow.fs import FileType

from feast.data_format import DeltaFormat
from feast.data_source import DataSource
from feast.errors import (
    FeastJoinKeysDuringMaterialization,
    SavedDatasetLocationAlreadyExists,
)
from feast.feature_logging import LoggingConfig, LoggingSource
from feast.feature_view import DUMMY_ENTITY_ID, DUMMY_ENTITY_VAL, FeatureView
from feast.infra.offline_stores.delta_utils import (
    get_delta_storage_options,
    is_delta_file_source,
)
from feast.infra.offline_stores.file_source import (
    FileLoggingDestination,
    FileSource,
    SavedDatasetFileStorage,
)
from feast.infra.offline_stores.offline_store import (
    OfflineStore,
    RetrievalJob,
    RetrievalMetadata,
)
from feast.infra.offline_stores.offline_utils import (
    DEFAULT_ENTITY_DF_EVENT_TIMESTAMP_COL,
    get_pyarrow_schema_from_batch_source,
)
from feast.infra.registry.base_registry import BaseRegistry
from feast.monitoring.monitoring_utils import (
    MONITORING_DIR,
    MONITORING_PARQUET_FILES,
    MONITORING_TIMESTAMP_FIELDS,
    monitoring_parquet_meta,
    normalize_monitoring_row,
    opt_float,
)
from feast.on_demand_feature_view import OnDemandFeatureView
from feast.repo_config import FeastConfigBaseModel, RepoConfig
from feast.saved_dataset import SavedDatasetStorage
from feast.utils import (
    _get_requested_feature_views_to_features_dict,
    _get_requested_on_demand_feature_views,
    compute_non_entity_date_range,
)

if TYPE_CHECKING:
    from deltalake import DeltaTable

# DaskRetrievalJob will cast string objects to string[pyarrow] from dask version 2023.7.1
# This is not the desired behavior for our use case, so we set the convert-string option to False
# See (https://github.com/dask/dask/issues/10881#issuecomment-1923327936)
dask.config.set({"dataframe.convert-string": False})


class DaskOfflineStoreConfig(FeastConfigBaseModel):
    """Offline store config for dask store"""

    type: Union[Literal["dask"], Literal["file"]] = "dask"
    """ Offline store type selector"""


# An append rewrites the whole file, so only one thread at a time may do it per file.
_append_locks: Dict[str, threading.Lock] = {}


def _copy_owner_and_mode(source: str, target: str) -> None:
    """Copies the owner and group where the system allows it, and the permissions."""
    if os.name == "posix":
        stat = os.stat(source)
        # Two calls, because most users may set the group but not the owner.
        for uid, gid in ((-1, stat.st_gid), (stat.st_uid, -1)):
            with contextlib.suppress(OSError):
                os.chown(target, uid, gid)
    shutil.copymode(source, target)


def _write_parquet(table: pyarrow.Table, path: str, filesystem: Any) -> None:
    """Writes a Parquet file. A local file is replaced in one step, so that readers
    never see half of it and a failed write leaves it unchanged."""
    if filesystem is not None or "://" in path:
        pq.write_table(table, path, filesystem=filesystem)
        return

    path = os.path.realpath(path)
    temp_path = f"{path}.{uuid.uuid4().hex}.tmp"
    try:
        pq.write_table(table, temp_path)
        _copy_owner_and_mode(path, temp_path)
        os.replace(temp_path, path)
    finally:
        Path(temp_path).unlink(missing_ok=True)


class DaskRetrievalJob(RetrievalJob):
    def __init__(
        self,
        evaluation_function: Callable,
        full_feature_names: bool,
        repo_path: str,
        on_demand_feature_views: Optional[List[OnDemandFeatureView]] = None,
        metadata: Optional[RetrievalMetadata] = None,
    ):
        """Initialize a lazy historical retrieval job"""

        # The evaluation function executes a stored procedure to compute a historical retrieval.
        self.evaluation_function = evaluation_function
        self._full_feature_names = full_feature_names
        self._on_demand_feature_views = on_demand_feature_views or []
        self._metadata = metadata
        self.repo_path = repo_path

    @property
    def full_feature_names(self) -> bool:
        return self._full_feature_names

    @property
    def on_demand_feature_views(self) -> List[OnDemandFeatureView]:
        return self._on_demand_feature_views

    def _to_df_internal(self, timeout: Optional[int] = None) -> pd.DataFrame:
        # Only execute the evaluation function to build the final historical retrieval dataframe at the last moment.
        df = self.evaluation_function().compute()
        df = df.reset_index(drop=True)
        return df

    def _to_arrow_internal(self, timeout: Optional[int] = None):
        # Only execute the evaluation function to build the final historical retrieval dataframe at the last moment.
        df = self.evaluation_function().compute()
        return pyarrow.Table.from_pandas(df)

    def persist(
        self,
        storage: SavedDatasetStorage,
        allow_overwrite: Optional[bool] = False,
        timeout: Optional[int] = None,
    ):
        assert isinstance(storage, SavedDatasetFileStorage)

        if isinstance(storage.file_options.file_format, DeltaFormat):
            raise NotImplementedError(
                f"The Dask offline store cannot persist a saved dataset to "
                f"'{storage.file_options.uri}' with file format DeltaFormat; "
                "only Parquet saved datasets are supported. Writing Parquet "
                "files under a DeltaFormat declaration would create a "
                "directory without a Delta transaction log, which the Dask "
                "reader rejects on retrieval. Persist with ParquetFormat "
                "storage instead. To serve a saved dataset from a Delta "
                "table, write the retrieval result with a Delta writer and "
                "register a FileSource with file_format=DeltaFormat pointing "
                "at it."
            )

        absolute_path = FileSource.get_uri_for_file_path(
            repo_path=self.repo_path, uri=storage.file_options.uri
        )

        filesystem, path = FileSource.create_filesystem_and_path(
            str(absolute_path),
            storage.file_options.s3_endpoint_override,
        )

        # Check the destination that is about to be written, which may be
        # relative to the repo or on a remote filesystem.
        if not allow_overwrite:
            if filesystem is None:
                exists = os.path.exists(path)
            else:
                exists = filesystem.get_file_info(path).type != FileType.NotFound
            if exists:
                raise SavedDatasetLocationAlreadyExists(
                    location=storage.file_options.uri
                )

        if path.endswith(".parquet"):
            pyarrow.parquet.write_table(
                self.to_arrow(), where=path, filesystem=filesystem
            )
        else:
            # otherwise assume destination is directory
            pyarrow.parquet.write_to_dataset(
                self.to_arrow(), root_path=path, filesystem=filesystem
            )

    @property
    def metadata(self) -> Optional[RetrievalMetadata]:
        return self._metadata

    def supports_remote_storage_export(self) -> bool:
        return False


class DaskOfflineStore(OfflineStore):
    supports_filter_by_created_timestamp = True

    @staticmethod
    def get_historical_features(
        config: RepoConfig,
        feature_views: List[FeatureView],
        feature_refs: List[str],
        entity_df: Optional[Union[pd.DataFrame, dd.DataFrame, str]],
        registry: BaseRegistry,
        project: str,
        full_feature_names: bool = False,
        filter_by_created_timestamp: bool = False,
        **kwargs,
    ) -> RetrievalJob:
        assert isinstance(config.offline_store, DaskOfflineStoreConfig)
        for fv in feature_views:
            assert isinstance(fv.batch_source, FileSource)

        non_entity_mode = entity_df is None

        if non_entity_mode:
            start_date, end_date = compute_non_entity_date_range(
                feature_views,
                start_date=kwargs.get("start_date"),
                end_date=kwargs.get("end_date"),
            )
            entity_df = pd.DataFrame(
                {DEFAULT_ENTITY_DF_EVENT_TIMESTAMP_COL: [end_date]}
            )
        else:
            if not isinstance(entity_df, pd.DataFrame) and not isinstance(
                entity_df, dd.DataFrame
            ):
                raise ValueError(
                    f"Please provide an entity_df of type pd.DataFrame or dask.dataframe.DataFrame instead of type {type(entity_df)}"
                )
        entity_df_event_timestamp_col = DEFAULT_ENTITY_DF_EVENT_TIMESTAMP_COL  # local modifiable copy of global variable
        if entity_df_event_timestamp_col not in entity_df.columns:
            datetime_columns = entity_df.select_dtypes(
                include=["datetime", "datetimetz"]
            ).columns
            if len(datetime_columns) == 1:
                print(
                    f"Using {datetime_columns[0]} as the event timestamp. To specify a column explicitly, please name it {DEFAULT_ENTITY_DF_EVENT_TIMESTAMP_COL}."
                )
                entity_df_event_timestamp_col = datetime_columns[0]
            else:
                raise ValueError(
                    f"Please provide an entity_df with a column named {DEFAULT_ENTITY_DF_EVENT_TIMESTAMP_COL} representing the time of events."
                )
        (
            feature_views_to_features,
            on_demand_feature_views_to_features,
        ) = _get_requested_feature_views_to_features_dict(
            feature_refs,
            feature_views,
            _get_requested_on_demand_feature_views(
                feature_refs, config.project, registry
            ),
        )

        entity_df_event_timestamp_range = (
            (start_date, end_date)
            if non_entity_mode
            else _get_entity_df_event_timestamp_range(
                entity_df, entity_df_event_timestamp_col
            )
        )

        # Create lazy function that is only called from the RetrievalJob object
        def evaluate_historical_retrieval():
            # Create a copy of entity_df to prevent modifying the original
            entity_df_with_features = entity_df.copy()

            entity_df_event_timestamp_col_type = entity_df_with_features.dtypes[
                entity_df_event_timestamp_col
            ]

            # TODO: need to figure out why the value of entity_df_event_timestamp_col_type.tz is pytz.UTC
            if (
                not hasattr(entity_df_event_timestamp_col_type, "tz")
                or entity_df_event_timestamp_col_type.tz != pytz.UTC
            ):
                # Make sure all event timestamp fields are tz-aware. We default tz-naive fields to UTC
                entity_df_with_features[entity_df_event_timestamp_col] = (
                    entity_df_with_features[entity_df_event_timestamp_col].apply(
                        lambda x: (
                            x
                            if x.tzinfo is not None
                            else x.replace(tzinfo=timezone.utc)
                        )
                    )
                )

                # Convert event timestamp column to datetime and normalize time zone to UTC
                # This is necessary to avoid issues with pd.merge_asof
                if isinstance(entity_df_with_features, dd.DataFrame):
                    entity_df_with_features[entity_df_event_timestamp_col] = (
                        dd.to_datetime(
                            entity_df_with_features[entity_df_event_timestamp_col],
                            utc=True,
                        )
                    )
                else:
                    entity_df_with_features[entity_df_event_timestamp_col] = (
                        pd.to_datetime(
                            entity_df_with_features[entity_df_event_timestamp_col],
                            utc=True,
                        )
                    )

            # Sort event timestamp values
            entity_df_with_features = entity_df_with_features.sort_values(
                entity_df_event_timestamp_col
            )

            all_join_keys: List[str] = []

            # Without an entity_df there are no entity rows to add features to. Each
            # feature view starts from this request row and gets a row for each of its
            # own entities, and these results are then joined on the entity keys.
            request_df = entity_df_with_features
            non_entity_df: Optional[dd.DataFrame] = None

            # Load feature view data from sources and join them incrementally
            for feature_view, features in feature_views_to_features.items():
                source = cast(FileSource, feature_view.batch_source)
                delta_source = isinstance(source.file_format, DeltaFormat)
                timestamp_field = source.timestamp_field
                created_timestamp_column = source.created_timestamp_column

                # Build a list of entity columns to join on (from the right table)
                join_keys = []

                for entity_column in feature_view.entity_columns:
                    join_key = feature_view.projection.join_key_map.get(
                        entity_column.name, entity_column.name
                    )
                    join_keys.append(join_key)

                right_entity_key_columns = [
                    timestamp_field,
                    created_timestamp_column,
                ] + join_keys
                right_entity_key_columns = [c for c in right_entity_key_columns if c]

                shared_join_keys = [key for key in join_keys if key in all_join_keys]
                all_join_keys = list(set(all_join_keys + join_keys))
                if non_entity_mode:
                    entity_df_with_features = request_df.copy()

                df_to_join = _read_datasource(source, config.repo_path)

                df_to_join, timestamp_field, created_timestamp_column = _field_mapping(
                    df_to_join,
                    feature_view,
                    features,
                    right_entity_key_columns,
                    entity_df_event_timestamp_col,
                    timestamp_field,
                    created_timestamp_column,
                    full_feature_names,
                    delta_source=delta_source,
                )

                # Keep the source timestamps separate from request data.
                # Otherwise the merge suffixes the source columns, so the TTL
                # filter, the cutoff and deduplication read the entity columns
                # instead.
                if timestamp_field in entity_df_with_features.columns:
                    source_timestamp_field = _unused_column_name(
                        timestamp_field, entity_df_with_features, df_to_join, features
                    )
                    df_to_join = df_to_join.rename(
                        columns={timestamp_field: source_timestamp_field}
                    )
                    timestamp_field = source_timestamp_field
                if (
                    created_timestamp_column
                    and created_timestamp_column in entity_df_with_features.columns
                ):
                    source_created_timestamp_column = _unused_column_name(
                        created_timestamp_column,
                        entity_df_with_features,
                        df_to_join,
                        features,
                    )
                    df_to_join = df_to_join.rename(
                        columns={
                            created_timestamp_column: source_created_timestamp_column
                        }
                    )
                    created_timestamp_column = source_created_timestamp_column

                if delta_source:
                    # A source row without an event time cannot match a point-in-time
                    # request. Keep genuine unmatched rows from the later left join.
                    df_to_join = df_to_join[~df_to_join[timestamp_field].isna()]

                # In non-entity mode, if the synthetic entity_df lacks join keys, cross join to build a snapshot
                # of all entities as-of the requested timestamp, then rely on TTL and deduplication to select
                # the appropriate latest rows per entity.
                current_join_keys = join_keys
                if non_entity_mode:
                    current_join_keys = []

                # Snapshot before the merge blends the two sides together.
                entity_df_columns = list(entity_df_with_features.columns)

                df_to_join = _merge(
                    entity_df_with_features, df_to_join, current_join_keys
                )

                df_to_join = _normalize_timestamp(
                    df_to_join,
                    timestamp_field,
                    created_timestamp_column,
                    delta_source=delta_source,
                )

                df_to_join = _filter_ttl(
                    df_to_join,
                    feature_view,
                    entity_df_event_timestamp_col,
                    timestamp_field,
                    preserved_columns=(
                        set(entity_df_columns) | set(join_keys)
                        if not non_entity_mode
                        else None
                    ),
                    request_columns=(
                        list(dict.fromkeys([*join_keys, entity_df_event_timestamp_col]))
                        if not non_entity_mode
                        else None
                    ),
                    delta_source=delta_source,
                )

                if filter_by_created_timestamp and created_timestamp_column:
                    df_to_join = _apply_created_timestamp_cutoff(
                        df_to_join,
                        timestamp_field,
                        created_timestamp_column,
                        entity_df_event_timestamp_col,
                        # Join keys too: in non-entity mode they come from the
                        # feature view side.
                        set(entity_df_columns) | set(join_keys),
                    )

                df_to_join = _drop_duplicates(
                    df_to_join,
                    join_keys if non_entity_mode else all_join_keys,
                    timestamp_field,
                    created_timestamp_column,
                    entity_df_event_timestamp_col,
                    delta_source=delta_source,
                )

                entity_df_with_features = _drop_columns(
                    df_to_join, features, timestamp_field, created_timestamp_column
                )

                if non_entity_mode:
                    if non_entity_df is not None:
                        entity_df_with_features = dd.merge(
                            non_entity_df,
                            entity_df_with_features,
                            on=[entity_df_event_timestamp_col, *shared_join_keys],
                            how="outer",
                        ).persist()
                    non_entity_df = entity_df_with_features

                # Ensure that we delete dataframes to free up memory
                del df_to_join

            return entity_df_with_features.persist()

        job = DaskRetrievalJob(
            evaluation_function=evaluate_historical_retrieval,
            full_feature_names=full_feature_names,
            on_demand_feature_views=OnDemandFeatureView.get_requested_odfvs(
                feature_refs, project, registry
            ),
            metadata=RetrievalMetadata(
                features=feature_refs,
                keys=list(set(entity_df.columns) - {entity_df_event_timestamp_col}),
                min_event_timestamp=entity_df_event_timestamp_range[0],
                max_event_timestamp=entity_df_event_timestamp_range[1],
            ),
            repo_path=str(config.repo_path),
        )
        return job

    @staticmethod
    def pull_latest_from_table_or_query(
        config: RepoConfig,
        data_source: DataSource,
        join_key_columns: List[str],
        feature_name_columns: List[str],
        timestamp_field: str,
        created_timestamp_column: Optional[str],
        start_date: Optional[datetime] = None,
        end_date: Optional[datetime] = None,
    ) -> RetrievalJob:
        assert isinstance(config.offline_store, DaskOfflineStoreConfig)
        assert isinstance(data_source, FileSource)

        def evaluate_func():
            df = DaskOfflineStore.evaluate_offline_job(
                config=config,
                data_source=data_source,
                join_key_columns=join_key_columns,
                timestamp_field=timestamp_field,
                created_timestamp_column=created_timestamp_column,
                start_date=start_date,
                end_date=end_date,
            )
            ts_columns = (
                [timestamp_field, created_timestamp_column]
                if created_timestamp_column
                else [timestamp_field]
            )
            columns_to_extract = set(
                join_key_columns + feature_name_columns + ts_columns
            )
            if join_key_columns:
                df = df.drop_duplicates(
                    join_key_columns, keep="last", ignore_index=True
                )
            else:
                df[DUMMY_ENTITY_ID] = DUMMY_ENTITY_VAL
                columns_to_extract.add(DUMMY_ENTITY_ID)

            if feature_name_columns:
                df = df[list(columns_to_extract)]

            return df.persist()

        # When materializing a single feature view, we don't need full feature names. On demand transforms aren't materialized
        return DaskRetrievalJob(
            evaluation_function=evaluate_func,
            full_feature_names=False,
            repo_path=str(config.repo_path),
        )

    @staticmethod
    def evaluate_offline_job(
        config: RepoConfig,
        data_source: FileSource,
        join_key_columns: List[str],
        timestamp_field: str,
        created_timestamp_column: Optional[str] = None,
        start_date: Optional[datetime] = None,
        end_date: Optional[datetime] = None,
    ) -> dd.DataFrame:
        # Create lazy function that is only called from the RetrievalJob object
        source_df = _read_datasource(data_source, config.repo_path)

        # Validate join keys against source columns BEFORE calling _normalize_timestamp.
        # _normalize_timestamp ends with df.persist() which initialises Dask's global
        # ThreadPoolExecutor.  When the process subsequently exits (e.g. after raising
        # FeastJoinKeysDuringMaterialization), Python's atexit handler calls
        # ThreadPoolExecutor.shutdown(wait=True) which can block indefinitely, hanging
        # the subprocess and preventing the parent from reading its output.
        # df.columns is derived from schema metadata — no row reads needed.
        source_columns = set(source_df.columns)
        if not set(join_key_columns).issubset(source_columns):
            raise FeastJoinKeysDuringMaterialization(
                data_source.path, set(join_key_columns), source_columns
            )

        delta_source = isinstance(data_source.file_format, DeltaFormat)
        source_df = _normalize_timestamp(
            source_df,
            timestamp_field,
            created_timestamp_column,
            delta_source=delta_source,
        )
        if delta_source:
            start_date = _utc_if_naive(start_date)
            end_date = _utc_if_naive(end_date)

        # try-catch block is added to deal with this issue https://github.com/dask/dask/issues/8939.
        # TODO(kevjumba): remove try catch when fix is merged upstream in Dask.
        # Sort by both columns at once: sort_values is not stable, so a separate
        # sort by created_timestamp_column would not reliably break ties.
        sort_columns = [timestamp_field]
        if created_timestamp_column:
            sort_columns.append(created_timestamp_column)

        if delta_source:
            source_df = _sort_delta_timestamps(
                source_df, sort_columns, na_position="last"
            )
        else:
            try:
                source_df = source_df.sort_values(by=sort_columns)
            except ZeroDivisionError:
                # Use 1 partition when every row has the same timestamp.
                source_df = source_df.sort_values(by=sort_columns, npartitions=1)

        # TODO: The old implementation is inclusive of start_date and exclusive of end_date.
        # Which is inconsistent with other offline stores.
        if start_date or end_date:
            if start_date and end_date:
                source_df = source_df[
                    source_df[timestamp_field].between(
                        start_date, end_date, inclusive="both"
                    )
                ]
            elif start_date:
                source_df = source_df[source_df[timestamp_field] >= start_date]
            elif end_date:
                source_df = source_df[source_df[timestamp_field] <= end_date]

        source_df = source_df.persist()
        return source_df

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
        assert isinstance(config.offline_store, DaskOfflineStoreConfig)
        assert isinstance(data_source, FileSource)

        def evaluate_func():
            df = DaskOfflineStore.evaluate_offline_job(
                config=config,
                data_source=data_source,
                join_key_columns=join_key_columns,
                timestamp_field=timestamp_field,
                created_timestamp_column=created_timestamp_column,
                start_date=start_date,
                end_date=end_date,
            )
            ts_columns = (
                [timestamp_field, created_timestamp_column]
                if created_timestamp_column
                else [timestamp_field]
            )
            columns_to_extract = set(
                join_key_columns + feature_name_columns + ts_columns
            )
            if not join_key_columns:
                df[DUMMY_ENTITY_ID] = DUMMY_ENTITY_VAL
                columns_to_extract.add(DUMMY_ENTITY_ID)
            # TODO: Decides if we want to field mapping for pull_latest_from_table_or_query
            # This is default for other offline store.
            if feature_name_columns:
                df = df[list(columns_to_extract)]

            return df.persist()

        # When materializing a single feature view, we don't need full feature names. On demand transforms aren't materialized
        return DaskRetrievalJob(
            evaluation_function=evaluate_func,
            full_feature_names=False,
            repo_path=str(config.repo_path),
        )

    @staticmethod
    def write_logged_features(
        config: RepoConfig,
        data: Union[pyarrow.Table, Path],
        source: LoggingSource,
        logging_config: LoggingConfig,
        registry: BaseRegistry,
    ):
        assert isinstance(config.offline_store, DaskOfflineStoreConfig)
        destination = logging_config.destination
        assert isinstance(destination, FileLoggingDestination)

        if isinstance(data, Path):
            # Since this code will be mostly used from Go-created thread, it's better to avoid producing new threads
            data = pyarrow.parquet.read_table(data, use_threads=False, pre_buffer=False)

        if config.repo_path is not None and not Path(destination.path).is_absolute():
            absolute_path = config.repo_path / destination.path
        else:
            absolute_path = Path(destination.path)

        filesystem, path = FileSource.create_filesystem_and_path(
            str(absolute_path),
            destination.s3_endpoint_override,
        )

        pyarrow.dataset.write_dataset(
            data,
            base_dir=path,
            basename_template=f"{uuid.uuid4().hex}-{{i}}.parquet",
            partitioning=destination.partition_by,
            filesystem=filesystem,
            use_threads=False,
            format=pyarrow.dataset.ParquetFileFormat(),
            existing_data_behavior="overwrite_or_ignore",
        )

    @staticmethod
    def offline_write_batch(
        config: RepoConfig,
        feature_view: FeatureView,
        table: pyarrow.Table,
        progress: Optional[Callable[[int], Any]],
    ):
        assert isinstance(config.offline_store, DaskOfflineStoreConfig)
        assert isinstance(feature_view.batch_source, FileSource)

        if isinstance(feature_view.batch_source.file_format, DeltaFormat):
            raise NotImplementedError(
                f"The Dask offline store cannot write to file source "
                f"'{feature_view.batch_source.name}' with file format "
                "DeltaFormat; only Parquet writes are supported. The Parquet "
                "writer does not commit to the Delta transaction log."
            )

        pa_schema, column_names = get_pyarrow_schema_from_batch_source(
            config, feature_view.batch_source
        )
        if column_names != table.column_names:
            raise ValueError(
                f"The input pyarrow table has schema {table.schema} with the incorrect columns {table.column_names}. "
                f"The schema is expected to be {pa_schema} with the columns (in this exact order) to be {column_names}."
            )

        file_options = feature_view.batch_source.file_options

        absolute_path = FileSource.get_uri_for_file_path(
            repo_path=config.repo_path, uri=file_options.uri
        )

        filesystem, path = FileSource.create_filesystem_and_path(
            str(absolute_path), file_options.s3_endpoint_override
        )
        with _append_locks.setdefault(os.path.realpath(path), threading.Lock()):
            prev_table = pyarrow.parquet.read_table(
                path, filesystem=filesystem, memory_map=True
            )
            if table.schema != prev_table.schema:
                table = table.cast(prev_table.schema)
            new_table = pyarrow.concat_tables([table, prev_table])
            _write_parquet(new_table, path, filesystem)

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
        assert isinstance(config.offline_store, DaskOfflineStoreConfig)
        assert isinstance(data_source, FileSource)

        table = _dask_read_batch_arrow(data_source, config.repo_path)
        if table is None:
            # Nothing written to the source yet: no metrics to compute.
            return []
        table = _dask_filter_arrow_by_timestamp(
            table,
            timestamp_field,
            start_date,
            end_date,
            delta_source=isinstance(data_source.file_format, DeltaFormat),
        )

        results: List[Dict[str, Any]] = []
        for name, ftype in feature_columns:
            if name not in table.column_names:
                continue
            col = table[name]
            if ftype == "numeric":
                m = _dask_compute_numeric_metrics(col, histogram_bins)
            elif ftype == "categorical":
                m = _dask_compute_categorical_metrics(col, top_n)
            else:
                continue
            m["feature_name"] = name
            results.append(m)
        return results

    @staticmethod
    def get_monitoring_max_timestamp(
        config: RepoConfig,
        data_source: DataSource,
        timestamp_field: str,
    ) -> Optional[datetime]:
        assert isinstance(config.offline_store, DaskOfflineStoreConfig)
        assert isinstance(data_source, FileSource)

        absolute_path = FileSource.get_uri_for_file_path(
            repo_path=config.repo_path,
            uri=data_source.file_options.uri,
        )
        if _is_delta_source(data_source):
            from deltalake.exceptions import TableNotFoundError

            try:
                delta_table = _read_delta_table(data_source, absolute_path)
            except TableNotFoundError:
                # Nothing written to the source yet: no data to monitor.
                return None
            t = delta_table.to_pyarrow_table(columns=[timestamp_field])
        else:
            filesystem, path = FileSource.create_filesystem_and_path(
                str(absolute_path),
                data_source.file_options.s3_endpoint_override,
                resolved_credentials=data_source.resolve_credentials(),
            )
            try:
                t = pq.read_table(
                    path, filesystem=filesystem, columns=[timestamp_field]
                )
            except FileNotFoundError:
                # Nothing written to the source yet: no data to monitor.
                return None
        if t.num_rows == 0:
            return None
        arr = t[timestamp_field]
        mx = pc.max(arr)  # type: ignore[attr-defined]
        val = mx.as_py()
        if val is None:
            return None
        if isinstance(val, datetime):
            return val if val.tzinfo else val.replace(tzinfo=timezone.utc)
        if isinstance(val, date):
            return datetime.combine(val, datetime.min.time(), tzinfo=timezone.utc)
        return None

    @staticmethod
    def ensure_monitoring_tables(config: RepoConfig) -> None:
        assert isinstance(config.offline_store, DaskOfflineStoreConfig)
        base = os.path.join(_dask_monitoring_base(config), MONITORING_DIR)
        os.makedirs(base, exist_ok=True)

        tables = [
            monitoring_parquet_meta(t)
            for t in ("feature", "feature_view", "feature_service", "job")
        ]
        for fname, columns, _ in tables:
            fpath = _dask_monitoring_path(config, fname)
            if not os.path.isfile(fpath):
                os.makedirs(os.path.dirname(fpath), exist_ok=True)
                pd.DataFrame(columns=columns).to_parquet(fpath, index=False)

    @staticmethod
    def save_monitoring_metrics(
        config: RepoConfig,
        metric_type: str,
        metrics: List[Dict[str, Any]],
    ) -> None:
        if not metrics:
            return
        assert isinstance(config.offline_store, DaskOfflineStoreConfig)

        fname, columns, pk = _dask_mon_table_meta(metric_type)
        path = _dask_monitoring_path(config, fname)
        _dask_parquet_upsert(path, columns, pk, metrics)

    @staticmethod
    def query_monitoring_metrics(
        config: RepoConfig,
        project: str,
        metric_type: str,
        filters: Optional[Dict[str, Any]] = None,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
    ) -> List[Dict[str, Any]]:
        assert isinstance(config.offline_store, DaskOfflineStoreConfig)

        fname, columns, _ = _dask_mon_table_meta(metric_type)
        path = _dask_monitoring_path(config, fname)
        return _dask_parquet_query(
            path, columns, project, filters, start_date, end_date
        )

    @staticmethod
    def clear_monitoring_baseline(
        config: RepoConfig,
        project: str,
        feature_view_name: Optional[str] = None,
        feature_name: Optional[str] = None,
        data_source_type: Optional[str] = None,
    ) -> None:
        assert isinstance(config.offline_store, DaskOfflineStoreConfig)

        path = _dask_monitoring_path(config, MONITORING_PARQUET_FILES["feature"])
        tab = _dask_read_parquet_if_exists(path)
        if tab is None or tab.num_rows == 0:
            return

        df = tab.to_pandas()
        mask = df["project_id"] == project
        if feature_view_name is not None:
            mask = mask & (df["feature_view_name"] == feature_view_name)
        if feature_name is not None:
            mask = mask & (df["feature_name"] == feature_name)
        if data_source_type is not None:
            mask = mask & (df["data_source_type"] == data_source_type)
        mask = mask & (df["is_baseline"].isin([True, 1]))
        df.loc[mask, "is_baseline"] = False
        pq.write_table(pyarrow.Table.from_pandas(df, preserve_index=False), path)


def _dask_monitoring_base(config: RepoConfig) -> str:
    base = config.repo_path
    return str(base) if base else "."


def _dask_monitoring_path(config: RepoConfig, filename: str) -> str:
    return os.path.join(_dask_monitoring_base(config), MONITORING_DIR, filename)


def _dask_mon_table_meta(metric_type: str):
    return monitoring_parquet_meta(metric_type)


def _dask_read_parquet_if_exists(path: str) -> Optional[pyarrow.Table]:
    if not os.path.isfile(path):
        return None
    return pq.read_table(path)


def _dask_read_batch_arrow(
    data_source: FileSource, repo_path: Optional[Path]
) -> Optional[pyarrow.Table]:
    absolute_path = FileSource.get_uri_for_file_path(
        repo_path=repo_path,
        uri=data_source.file_options.uri,
    )
    if _is_delta_source(data_source):
        from deltalake.exceptions import TableNotFoundError

        try:
            delta_table = _read_delta_table(data_source, absolute_path)
        except TableNotFoundError:
            # Nothing written to the source yet: no data to monitor.
            return None
        return delta_table.to_pyarrow_table()
    filesystem, path = FileSource.create_filesystem_and_path(
        str(absolute_path),
        data_source.file_options.s3_endpoint_override,
        resolved_credentials=data_source.resolve_credentials(),
    )
    return pq.read_table(path, filesystem=filesystem)


def _utc_if_naive(value: Optional[datetime]) -> Optional[datetime]:
    if value is not None and value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value


def _dask_filter_arrow_by_timestamp(
    table: pyarrow.Table,
    timestamp_field: str,
    start_date: Optional[datetime],
    end_date: Optional[datetime],
    *,
    delta_source: bool = False,
) -> pyarrow.Table:
    if start_date is None and end_date is None:
        return table
    arr = table[timestamp_field]
    if delta_source and pyarrow.types.is_timestamp(arr.type):
        # Match retrieval and max-timestamp semantics: naive timestamps are UTC.
        if arr.type.tz is None:
            arr = pc.assume_timezone(arr, "UTC")  # type: ignore[attr-defined]
        start_date = _utc_if_naive(start_date)
        end_date = _utc_if_naive(end_date)
    mask = None
    if start_date is not None:
        mask = pc.greater_equal(arr, pyarrow.scalar(start_date))  # type: ignore[attr-defined]
    if end_date is not None:
        m2 = pc.less_equal(arr, pyarrow.scalar(end_date))  # type: ignore[attr-defined]
        mask = m2 if mask is None else pc.and_(mask, m2)  # type: ignore[attr-defined]
    return table.filter(mask)


def _dask_compute_numeric_metrics(
    column: pyarrow.ChunkedArray, histogram_bins: int
) -> Dict[str, Any]:
    total = len(column)
    null_count = column.null_count
    result: Dict[str, Any] = {
        "feature_type": "numeric",
        "row_count": total,
        "null_count": null_count,
        "null_rate": null_count / total if total > 0 else 0.0,
        "mean": None,
        "stddev": None,
        "min_val": None,
        "max_val": None,
        "p50": None,
        "p75": None,
        "p90": None,
        "p95": None,
        "p99": None,
        "histogram": None,
    }

    valid = pc.drop_null(column)  # type: ignore[attr-defined]
    if len(valid) == 0:
        return result

    float_array = pc.cast(valid, pyarrow.float64())
    result["mean"] = opt_float(pc.mean(float_array).as_py())  # type: ignore[attr-defined]
    result["stddev"] = opt_float(pc.stddev(float_array, ddof=1).as_py())  # type: ignore[attr-defined]

    min_max = pc.min_max(float_array)  # type: ignore[attr-defined]
    result["min_val"] = min_max["min"].as_py()
    result["max_val"] = min_max["max"].as_py()

    quantiles = pc.quantile(float_array, q=[0.50, 0.75, 0.90, 0.95, 0.99])  # type: ignore[attr-defined]
    q_values = quantiles.to_pylist()
    result["p50"] = q_values[0]
    result["p75"] = q_values[1]
    result["p90"] = q_values[2]
    result["p95"] = q_values[3]
    result["p99"] = q_values[4]

    np_array = float_array.to_numpy()
    counts, bin_edges = np.histogram(np_array, bins=histogram_bins)
    result["histogram"] = {
        "bins": bin_edges.tolist(),
        "counts": counts.tolist(),
        "bin_width": float(bin_edges[1] - bin_edges[0]) if len(bin_edges) > 1 else 0,
    }

    return result


def _dask_compute_categorical_metrics(
    column: pyarrow.ChunkedArray, top_n: int
) -> Dict[str, Any]:
    total = len(column)
    null_count = column.null_count
    result: Dict[str, Any] = {
        "feature_type": "categorical",
        "row_count": total,
        "null_count": null_count,
        "null_rate": null_count / total if total > 0 else 0.0,
        "mean": None,
        "stddev": None,
        "min_val": None,
        "max_val": None,
        "p50": None,
        "p75": None,
        "p90": None,
        "p95": None,
        "p99": None,
        "histogram": None,
    }

    valid = pc.drop_null(column)  # type: ignore[attr-defined]
    if len(valid) == 0:
        return result

    value_counts = pc.value_counts(valid)  # type: ignore[attr-defined]
    entries = [
        {"value": vc["values"].as_py(), "count": vc["counts"].as_py()}
        for vc in value_counts
    ]
    entries.sort(key=lambda x: x["count"], reverse=True)

    unique_count = len(entries)
    top_entries = entries[:top_n]
    other_count = sum(e["count"] for e in entries[top_n:])

    result["histogram"] = {
        "values": top_entries,
        "other_count": other_count,
        "unique_count": unique_count,
    }

    return result


def _dask_parquet_upsert(
    path: str,
    columns: List[str],
    pk_cols: List[str],
    new_rows: List[Dict[str, Any]],
) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)

    prepared: List[Dict[str, Any]] = []
    for row in new_rows:
        r = dict(row)
        if (
            "histogram" in r
            and r["histogram"] is not None
            and not isinstance(r["histogram"], str)
        ):
            r["histogram"] = json.dumps(r["histogram"])
        prepared.append(r)

    new_df = pd.DataFrame(prepared, columns=columns)
    existing = _dask_read_parquet_if_exists(path)
    if existing is not None:
        old_df = existing.to_pandas()
        combined = pd.concat([old_df, new_df], ignore_index=True)
    else:
        combined = new_df

    combined = combined.drop_duplicates(subset=pk_cols, keep="last")
    table = pyarrow.Table.from_pandas(combined, preserve_index=False)
    pq.write_table(table, path)


def _dask_parquet_query(
    path: str,
    columns: List[str],
    project: str,
    filters: Optional[Dict[str, Any]],
    start_date: Optional[date],
    end_date: Optional[date],
) -> List[Dict[str, Any]]:
    tab = _dask_read_parquet_if_exists(path)
    if tab is None or tab.num_rows == 0:
        return []

    df = tab.to_pandas()
    if project:
        df = df[df["project_id"] == project]
    if filters:
        for key, value in filters.items():
            if value is not None:
                df = df[df[key] == value]
    if "metric_date" in df.columns:
        if start_date is not None:
            df = df[df["metric_date"] >= start_date]
        if end_date is not None:
            df = df[df["metric_date"] <= end_date]
        df = df.sort_values("metric_date", ascending=True)
    else:
        df = df.sort_values("job_id", ascending=True)

    results = []
    for _, row in df.iterrows():
        record = {c: row.get(c) for c in columns}
        normalize_monitoring_row(record)
        for key in MONITORING_TIMESTAMP_FIELDS:
            val = record.get(key)
            if (
                val is not None
                and not isinstance(val, str)
                and hasattr(val, "isoformat")
            ):
                record[key] = val.isoformat()
        results.append(record)

    return results


def _get_entity_df_event_timestamp_range(
    entity_df: Union[pd.DataFrame, str],
    entity_df_event_timestamp_col: str,
) -> Tuple[datetime, datetime]:
    if not isinstance(entity_df, pd.DataFrame):
        raise ValueError(
            f"Please provide an entity_df of type {type(pd.DataFrame)} instead of type {type(entity_df)}"
        )

    entity_df_event_timestamp = entity_df.loc[
        :, entity_df_event_timestamp_col
    ].infer_objects()
    if pd.api.types.is_string_dtype(entity_df_event_timestamp):
        entity_df_event_timestamp = pd.to_datetime(entity_df_event_timestamp, utc=True)

    return (
        entity_df_event_timestamp.min().to_pydatetime(),
        entity_df_event_timestamp.max().to_pydatetime(),
    )


def _is_delta_source(data_source: FileSource) -> bool:
    return is_delta_file_source(data_source, "Dask offline store")


def _read_delta_table(data_source: FileSource, path: str) -> "DeltaTable":
    from deltalake import DeltaTable

    return DeltaTable(
        path, storage_options=get_delta_storage_options(data_source) or None
    )


def _delta_pandas_dtype(
    data_type: pyarrow.DataType,
) -> Optional[pd.api.extensions.ExtensionDtype]:
    # NumPy promotes a nullable integer column to float64, which rounds large
    # values and gives it a different dtype from a null-free fragment.
    if pyarrow.types.is_integer(data_type):
        prefix = "UInt" if pyarrow.types.is_unsigned_integer(data_type) else "Int"
        return pd.api.types.pandas_dtype(f"{prefix}{data_type.bit_width}")
    if pyarrow.types.is_boolean(data_type):
        return pd.BooleanDtype()
    return None


def _read_delta_fragment(
    fragment: pyarrow.dataset.Fragment,
    schema: pyarrow.Schema,
    columns: Optional[List[str]] = None,
) -> pd.DataFrame:
    return fragment.to_table(schema=schema, columns=columns).to_pandas(
        types_mapper=_delta_pandas_dtype
    )


def _read_datasource(
    data_source: FileSource, repo_path: Optional[Path]
) -> dd.DataFrame:
    path = FileSource.get_uri_for_file_path(
        repo_path=repo_path,
        uri=data_source.file_options.uri,
    )
    if _is_delta_source(data_source):
        # Delta supplies the snapshot schema and partition expressions and
        # rejects reader features it cannot honor. Read data only in Dask tasks.
        from deltalake.exceptions import TableNotFoundError

        try:
            delta_table = _read_delta_table(data_source, path)
        except TableNotFoundError as exc:
            # Covers both genuinely missing tables and the legacy
            # saved-dataset directories written as plain Parquet while
            # declaring DeltaFormat, which older Feast versions accepted.
            raise TableNotFoundError(
                f"Delta source '{path}' has no Delta transaction log "
                "(_delta_log), so it cannot be read as a Delta table: "
                "directories that only contain Parquet files are not Delta "
                "tables. If this is a saved dataset written by an earlier "
                "Feast version that ignored the DeltaFormat declaration and "
                "wrote plain Parquet, re-create the saved dataset with "
                "ParquetFormat storage, or register the directory as a "
                "ParquetFormat FileSource to read the existing Parquet files "
                "directly."
            ) from exc
        dataset = delta_table.to_pyarrow_dataset()
        fragments = list(dataset.get_fragments())
        meta = dataset.schema.empty_table().to_pandas(types_mapper=_delta_pandas_dtype)
        if not fragments:
            return dd.from_pandas(meta, npartitions=1)
        return dd.from_map(
            _read_delta_fragment, fragments, schema=dataset.schema, meta=meta
        )

    storage_options: Optional[dict] = None
    resolved_creds = data_source.resolve_credentials()

    if resolved_creds:
        storage_options = {
            "key": resolved_creds.get("AWS_ACCESS_KEY_ID", ""),
            "secret": resolved_creds.get("AWS_SECRET_ACCESS_KEY", ""),
        }
        endpoint = data_source.file_options.s3_endpoint_override
        if endpoint:
            storage_options["client_kwargs"] = {"endpoint_url": endpoint}
        session_token = resolved_creds.get("AWS_SESSION_TOKEN")
        if session_token:
            storage_options["token"] = session_token
    elif data_source.file_options.s3_endpoint_override:
        storage_options = {
            "client_kwargs": {
                "endpoint_url": data_source.file_options.s3_endpoint_override
            }
        }

    return dd.read_parquet(path, storage_options=storage_options)


def _run_dask_field_mapping(
    table: dd.DataFrame,
    field_mapping: Dict[str, str],
):
    if field_mapping:
        # run field mapping in the forward direction
        table = table.rename(columns=field_mapping)
        table = table.persist()

    return table


def _field_mapping(
    df_to_join: dd.DataFrame,
    feature_view: FeatureView,
    features: List[str],
    right_entity_key_columns: List[str],
    entity_df_event_timestamp_col: str,
    timestamp_field: str,
    created_timestamp_column: str,
    full_feature_names: bool,
    *,
    delta_source: bool,
) -> Tuple[dd.DataFrame, str, str]:
    # Rename columns by the field mapping dictionary if it exists
    if (
        feature_view.batch_source is not None
        and feature_view.batch_source.field_mapping
    ):
        df_to_join = _run_dask_field_mapping(
            df_to_join, feature_view.batch_source.field_mapping
        )
    # Rename entity columns by the join_key_map dictionary if it exists
    if feature_view.projection.join_key_map:
        df_to_join = _run_dask_field_mapping(
            df_to_join, feature_view.projection.join_key_map
        )

    # Build a list of all the features we should select from this source
    feature_names = []
    columns_map = {}
    for feature in features:
        # Modify the separator for feature refs in column names to double underscore. We are using
        # double underscore as separator for consistency with other databases like BigQuery,
        # where there are very few characters available for use as separators
        if full_feature_names:
            formatted_feature_name = (
                f"{feature_view.projection.name_to_use()}__{feature}"
            )
        else:
            formatted_feature_name = feature
        # Add the feature name to the list of columns
        feature_names.append(formatted_feature_name)
        columns_map[feature] = formatted_feature_name

    if delta_source:
        # Keep an independent copy for time filtering when a source timestamp
        # is also requested as a feature, whether or not it is prefixed.
        aliases = {}
        for column in dict.fromkeys((timestamp_field, created_timestamp_column)):
            if column and column in columns_map:
                alias = _unused_column_name(
                    column, df_to_join, df_to_join, feature_names
                )
                df_to_join = df_to_join.assign(**{alias: df_to_join[column]})
                aliases[column] = alias
        timestamp_field = aliases.get(timestamp_field, timestamp_field)
        created_timestamp_column = aliases.get(
            created_timestamp_column, created_timestamp_column
        )
        right_entity_key_columns = [
            aliases.get(column, column) for column in right_entity_key_columns
        ]

    # Ensure that the source dataframe feature column includes the feature view name as a prefix
    df_to_join = _run_dask_field_mapping(df_to_join, columns_map)

    # Select only the columns we need to join from the feature dataframe
    columns_to_join = right_entity_key_columns + feature_names
    if delta_source:
        columns_to_join = list(dict.fromkeys(columns_to_join))
    df_to_join = df_to_join[columns_to_join]
    df_to_join = df_to_join.persist()

    # Make sure to not have duplicated columns
    if not delta_source and entity_df_event_timestamp_col == timestamp_field:
        df_to_join = _run_dask_field_mapping(
            df_to_join,
            {timestamp_field: f"__{timestamp_field}"},
        )
        timestamp_field = f"__{timestamp_field}"

    return df_to_join.persist(), timestamp_field, created_timestamp_column


def _unused_column_name(
    column: str,
    entity_df_with_features: dd.DataFrame,
    df_to_join: dd.DataFrame,
    features: List[str],
) -> str:
    """Return a temporary name for a source column that collides with request data."""
    existing_columns = (
        set(entity_df_with_features.columns) | set(df_to_join.columns) | set(features)
    )
    name = f"__{column}"
    while name in existing_columns:
        name = f"_{name}"
    return name


def _merge(
    entity_df_with_features: dd.DataFrame,
    df_to_join: dd.DataFrame,
    join_keys: List[str],
) -> dd.DataFrame:
    # tmp join keys needed for cross join with null join table view
    tmp_join_keys = []
    if not join_keys:
        entity_df_with_features["__tmp"] = 1
        df_to_join["__tmp"] = 1
        tmp_join_keys = ["__tmp"]

    # Get only data with requested entities
    df_to_join = dd.merge(
        entity_df_with_features,
        df_to_join,
        left_on=join_keys or tmp_join_keys,
        right_on=join_keys or tmp_join_keys,
        suffixes=("", "__"),
        how="left",
    )

    if tmp_join_keys:
        df_to_join = df_to_join.drop(tmp_join_keys, axis=1).persist()
    else:
        df_to_join = df_to_join.persist()

    return df_to_join


def _normalize_timestamp(
    df_to_join: dd.DataFrame,
    timestamp_field: str,
    created_timestamp_column: Optional[str] = None,
    *,
    delta_source: bool = False,
) -> dd.DataFrame:
    if delta_source:
        # Unlike element-wise apply, this also normalizes empty partitions.
        return df_to_join.assign(
            **{
                column: dd.to_datetime(df_to_join[column], utc=True)
                for column in dict.fromkeys((timestamp_field, created_timestamp_column))
                if column
            }
        ).persist()

    df_to_join_types = df_to_join.dtypes
    timestamp_field_type = df_to_join_types[timestamp_field]

    if created_timestamp_column:
        created_timestamp_column_type = df_to_join_types[created_timestamp_column]

    # TODO: need to figure out why the value of timestamp_field_type.tz is pytz.UTC
    if not hasattr(timestamp_field_type, "tz") or timestamp_field_type.tz != pytz.UTC:
        # if you are querying for the event timestamp field, we have to deduplicate
        if len(df_to_join[timestamp_field].shape) > 1:
            df_to_join, dups = _df_column_uniquify(df_to_join)
            df_to_join = df_to_join.drop(columns=dups)

        # Make sure all timestamp fields are tz-aware. We default tz-naive fields to UTC
        df_to_join[timestamp_field] = df_to_join[timestamp_field].apply(
            lambda x: x if x.tzinfo else x.replace(tzinfo=timezone.utc),
            meta=(timestamp_field, "datetime64[ns, UTC]"),
        )

    # TODO: need to figure out why the value of created_timestamp_column_type.tz is pytz.UTC
    if created_timestamp_column and (
        not hasattr(created_timestamp_column_type, "tz")
        or created_timestamp_column_type.tz != pytz.UTC
    ):
        if len(df_to_join[created_timestamp_column].shape) > 1:
            # if you are querying for the created timestamp field, we have to deduplicate
            df_to_join, dups = _df_column_uniquify(df_to_join)
            df_to_join = df_to_join.drop(columns=dups)

        df_to_join[created_timestamp_column] = df_to_join[
            created_timestamp_column
        ].apply(
            lambda x: x if x.tzinfo else x.replace(tzinfo=timezone.utc),
            meta=(timestamp_field, "datetime64[ns, UTC]"),
        )

    return df_to_join.persist()


def _filter_ttl(
    df_to_join: dd.DataFrame,
    feature_view: FeatureView,
    entity_df_event_timestamp_col: str,
    timestamp_field: str,
    preserved_columns: Optional[Set[str]] = None,
    request_columns: Optional[List[str]] = None,
    *,
    delta_source: bool = False,
) -> dd.DataFrame:
    within_time_range = (
        df_to_join[timestamp_field] <= df_to_join[entity_df_event_timestamp_col]
    )
    if feature_view.ttl and feature_view.ttl.total_seconds() != 0:
        within_time_range = within_time_range & (
            df_to_join[timestamp_field]
            >= df_to_join[entity_df_event_timestamp_col] - feature_view.ttl
        )
    valid = within_time_range
    if preserved_columns is not None:
        # A missing source row is already a valid left-join result, unless
        # it came from the synthetic request for a non-entity snapshot.
        valid = df_to_join[timestamp_field].isna() | valid

    if preserved_columns is None:
        # Non-entity snapshots only contain entities with an eligible source row.
        return df_to_join[valid].persist()

    # Keep eligible candidates as-is.  Besides avoiding unnecessary work, this
    # preserves plain integer dtypes when every request has a match.
    eligible = df_to_join[valid]
    request_columns = request_columns or [entity_df_event_timestamp_col]
    requests = df_to_join[request_columns].drop_duplicates()
    matched_requests = eligible[request_columns].drop_duplicates()
    missing_requests = requests.merge(
        matched_requests, on=request_columns, how="left", indicator=True
    )
    missing_requests = missing_requests[missing_requests["_merge"] == "left_only"]
    missing_requests = missing_requests.drop(columns=["_merge"])

    # If every request has an eligible candidate, return the filtered frame
    # unchanged so plain integer feature columns keep their original dtype.
    if missing_requests.head(1, npartitions=-1).empty:
        return eligible.persist()

    # Re-add one null-feature row only for requests that lost every candidate.
    # Keep this in the original frame so Dask's timestamp dtypes and divisions
    # remain intact while the later deduplication sorts candidates.
    marked = df_to_join.assign(__ttl_valid=valid).merge(
        missing_requests.assign(__ttl_missing=True),
        on=request_columns,
        how="left",
    )
    ttl_missing = marked["__ttl_missing"].fillna(False)
    marked = marked[marked["__ttl_valid"] | ttl_missing]
    return (
        marked.assign(
            **{
                column: marked[column]
                .astype(
                    "UInt64"
                    if is_unsigned_integer_dtype(marked[column].dtype)
                    else "Int64"
                )
                .mask(ttl_missing, other=pd.NA)
                if is_integer_dtype(marked[column].dtype)
                and not (
                    delta_source
                    and isinstance(
                        marked[column].dtype, pd.api.extensions.ExtensionDtype
                    )
                )
                else marked[column].mask(ttl_missing, other=pd.NA)
                for column in marked.columns
                if column not in preserved_columns
                and column not in {"__ttl_valid", "__ttl_missing"}
            }
        )
        .drop(columns=["__ttl_valid", "__ttl_missing"])
        .persist()
    )


def _apply_created_timestamp_cutoff(
    df_to_join: dd.DataFrame,
    timestamp_field: str,
    created_timestamp_column: str,
    entity_df_event_timestamp_col: str,
    preserved_columns: Set[str],
) -> dd.DataFrame:
    # Versions created after the entity timestamp. The isna() term leaves rows with a
    # null source timestamp untouched, matching _filter_ttl.
    too_new = ~df_to_join[timestamp_field].isna() & ~(
        df_to_join[created_timestamp_column]
        <= df_to_join[entity_df_event_timestamp_col]
    )

    # Blank instead of drop, so the entity row survives when every candidate is too new.
    # _drop_duplicates then prefers a real match (nulls sort first, keep="last").
    # Single assign, left lazy: a per-column loop is super-linear to optimize.
    return df_to_join.assign(
        **{
            column: df_to_join[column].mask(too_new)
            for column in df_to_join.columns
            if column not in preserved_columns
        }
    )


def _sort_delta_timestamps(
    frame: dd.DataFrame,
    sort_columns: List[str],
    *,
    na_position: Literal["first", "last"],
) -> dd.DataFrame:
    # Dask uses the first sort column to calculate partition boundaries. A
    # partition of only NaTs can make that calculation fail or lose rows. Use
    # a non-null numeric key for partitioning, then the original timestamps
    # to order any ties (including timestamps rounded to the same float).
    event_time = frame[sort_columns[0]]
    order = event_time.astype("int64").astype("float64")
    if na_position == "last":
        order = order.mask(event_time.isna(), float(2**63))
    key = _unused_column_name("delta_timestamp_sort", frame, frame, [])
    return (
        frame.assign(**{key: order})
        .sort_values(by=[key, *sort_columns], na_position=na_position)
        .drop(columns=key)
    )


def _drop_duplicates(
    df_to_join: dd.DataFrame,
    all_join_keys: List[str],
    timestamp_field: str,
    created_timestamp_column: str,
    entity_df_event_timestamp_col: str,
    *,
    delta_source: bool = False,
) -> dd.DataFrame:
    column_order = df_to_join.columns

    # try-catch block is added to deal with this issue https://github.com/dask/dask/issues/8939.
    # TODO(kevjumba): remove try catch when fix is merged upstream in Dask.
    # Sort by both columns at once: sort_values is not stable, so a separate
    # sort by created_timestamp_column would not reliably break ties.
    sort_columns = [timestamp_field]
    if created_timestamp_column:
        sort_columns.append(created_timestamp_column)

    if delta_source:
        df_to_join = _sort_delta_timestamps(
            df_to_join, sort_columns, na_position="first"
        ).persist()
    else:
        try:
            df_to_join = df_to_join.sort_values(by=sort_columns, na_position="first")
            df_to_join = df_to_join.persist()
        except ZeroDivisionError:
            # Use 1 partition when every row has the same timestamp.
            df_to_join = df_to_join[column_order].sort_values(
                by=sort_columns, na_position="first", npartitions=1
            )
            df_to_join = df_to_join.persist()

    df_to_join = df_to_join.drop_duplicates(
        all_join_keys + [entity_df_event_timestamp_col],
        keep="last",
        ignore_index=True,
    )

    return df_to_join.persist()


def _drop_columns(
    df_to_join: dd.DataFrame,
    features: List[str],
    timestamp_field: str,
    created_timestamp_column: str,
) -> dd.DataFrame:
    entity_df_with_features = df_to_join
    timestamp_columns = [
        timestamp_field,
        created_timestamp_column,
    ]
    for column in timestamp_columns:
        if column and column not in features:
            entity_df_with_features = entity_df_with_features.drop(
                [column], axis=1
            ).persist()

    return entity_df_with_features


def _df_column_uniquify(df: dd.DataFrame) -> Tuple[dd.DataFrame, List[str]]:
    df_columns = df.columns
    new_columns = []
    duplicate_cols = []
    for item in df_columns:
        counter = 0
        newitem = item
        while newitem in new_columns:
            counter += 1
            newitem = "{}_{}".format(item, counter)
            if counter > 0:
                duplicate_cols.append(newitem)
        new_columns.append(newitem)
    df.columns = new_columns
    return df, duplicate_cols
