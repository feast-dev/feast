"""Offline store for Hugging Face Datasets and Hub repositories."""

import warnings
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, List, Literal, Optional, Union

import pandas as pd
import pyarrow

from feast.data_source import DataSource
from feast.feature_view import FeatureView
from feast.infra.offline_stores.contrib.huggingface_offline_store.huggingface_source import (
    HuggingFaceSource,
    load_huggingface_dataset,
)
from feast.infra.offline_stores.offline_store import (
    OfflineStore,
    RetrievalJob,
    RetrievalMetadata,
)
from feast.infra.registry.base_registry import BaseRegistry
from feast.on_demand_feature_view import OnDemandFeatureView
from feast.repo_config import FeastConfigBaseModel, RepoConfig
from feast.saved_dataset import SavedDatasetStorage
from feast.utils import (
    _get_requested_feature_views_to_features_dict,
    _get_requested_on_demand_feature_views,
    compute_non_entity_date_range,
)


def _utc_timestamp(value: datetime) -> pd.Timestamp:
    timestamp = pd.Timestamp(value)
    if timestamp.tzinfo is None:
        return timestamp.tz_localize("UTC")
    return timestamp.tz_convert("UTC")


class HuggingFaceOfflineStoreConfig(FeastConfigBaseModel):
    """Configuration for the Hugging Face Datasets offline store."""

    type: Literal[
        "hf_datasets",
        "feast.infra.offline_stores.contrib.huggingface_offline_store.huggingface.HuggingFaceOfflineStore",
    ] = "feast.infra.offline_stores.contrib.huggingface_offline_store.huggingface.HuggingFaceOfflineStore"
    dataset_cache_dir: Optional[str] = None


class HuggingFaceRetrievalJob(RetrievalJob):
    """Lazy pandas and Arrow retrieval result for the Hugging Face store."""

    def __init__(
        self,
        evaluation_function: Callable[[], pd.DataFrame],
        full_feature_names: bool,
        repo_path: Optional[Union[str, Path]],
        on_demand_feature_views: Optional[List[OnDemandFeatureView]] = None,
        metadata: Optional[RetrievalMetadata] = None,
    ):
        self.evaluation_function = evaluation_function
        self._full_feature_names = full_feature_names
        self.repo_path = str(repo_path) if repo_path is not None else "."
        self._on_demand_feature_views = on_demand_feature_views or []
        self._metadata = metadata

    @property
    def full_feature_names(self) -> bool:
        return self._full_feature_names

    @property
    def on_demand_feature_views(self) -> List[OnDemandFeatureView]:
        return self._on_demand_feature_views

    @property
    def metadata(self) -> Optional[RetrievalMetadata]:
        return self._metadata

    def _to_df_internal(self, timeout: Optional[int] = None) -> pd.DataFrame:
        return self.evaluation_function().reset_index(drop=True)

    def _to_arrow_internal(self, timeout: Optional[int] = None) -> pyarrow.Table:
        return pyarrow.Table.from_pandas(
            self._to_df_internal(timeout), preserve_index=False
        )

    def persist(
        self,
        storage: SavedDatasetStorage,
        allow_overwrite: bool = False,
        timeout: Optional[int] = None,
    ) -> None:
        raise NotImplementedError(
            "HuggingFaceRetrievalJob does not support SavedDataset persistence."
        )


class HuggingFaceOfflineStore(OfflineStore):
    """Load Hub dataset splits with ``datasets`` and execute Feast joins locally.

    This contrib implementation loads each selected split into pandas. It is
    intended for local and moderate-sized datasets, not distributed workloads.
    """

    supports_filter_by_created_timestamp = True

    @staticmethod
    def get_historical_features(
        config: RepoConfig,
        feature_views: List[FeatureView],
        feature_refs: List[str],
        entity_df: Optional[Union[pd.DataFrame, str]],
        registry: BaseRegistry,
        project: str,
        full_feature_names: bool = False,
        filter_by_created_timestamp: bool = False,
        **kwargs: Any,
    ) -> RetrievalJob:
        warnings.warn(
            "HuggingFaceOfflineStore is a contrib integration in alpha development.",
            RuntimeWarning,
            stacklevel=2,
        )
        if isinstance(entity_df, str):
            raise ValueError(
                "HuggingFaceOfflineStore requires entity_df as a pandas DataFrame."
            )

        non_entity_mode = entity_df is None
        if non_entity_mode:
            if not feature_views:
                raise ValueError("At least one feature view is required.")
            start_date, end_date = compute_non_entity_date_range(
                feature_views,
                start_date=kwargs.get("start_date"),
                end_date=kwargs.get("end_date"),
            )
            first_source = feature_views[0].batch_source
            if not isinstance(first_source, HuggingFaceSource):
                raise ValueError("HuggingFaceOfflineStore requires HuggingFaceSource.")
            first_data = load_huggingface_dataset(first_source, config).to_pandas()
            if first_source.field_mapping:
                first_data = first_data.rename(columns=first_source.field_mapping)
            if feature_views[0].projection.join_key_map:
                first_data = first_data.rename(
                    columns=feature_views[0].projection.join_key_map
                )
            first_data = first_data[
                pd.to_datetime(first_data[first_source.timestamp_field], utc=True)
                <= _utc_timestamp(end_date)
            ]
            first_keys = [
                feature_views[0].projection.join_key_map.get(ec.name, ec.name)
                for ec in feature_views[0].entity_columns
            ]
            snapshot = first_data[first_keys].drop_duplicates()
            snapshot["event_timestamp"] = pd.Timestamp(end_date)
            entity_df = snapshot

        if not isinstance(entity_df, pd.DataFrame):
            raise ValueError("entity_df must be a pandas DataFrame or None.")
        if "event_timestamp" not in entity_df.columns:
            raise ValueError("entity_df must contain an event_timestamp column.")

        on_demand = _get_requested_on_demand_feature_views(
            feature_refs, config.project, registry
        )
        requested, _ = _get_requested_feature_views_to_features_dict(
            feature_refs, feature_views, on_demand
        )
        left = entity_df.copy().reset_index(drop=True)
        left["__hf_entity_row_id"] = range(len(left))
        entity_timestamp = pd.to_datetime(left["event_timestamp"], utc=True)
        left["event_timestamp"] = entity_timestamp

        def evaluate() -> pd.DataFrame:
            result = left.copy()
            for feature_view, requested_features in requested.items():
                source = feature_view.batch_source
                if not isinstance(source, HuggingFaceSource):
                    raise ValueError(
                        "HuggingFaceOfflineStore requires HuggingFaceSource."
                    )
                frame = load_huggingface_dataset(source, config).to_pandas()
                if source.field_mapping:
                    frame = frame.rename(columns=source.field_mapping)
                if feature_view.projection.join_key_map:
                    frame = frame.rename(columns=feature_view.projection.join_key_map)

                join_keys = [
                    feature_view.projection.join_key_map.get(ec.name, ec.name)
                    for ec in feature_view.entity_columns
                ]
                missing = [key for key in join_keys if key not in frame.columns]
                if missing:
                    raise ValueError(
                        f"Dataset {source.dataset_path!r} is missing join key columns: {missing}"
                    )

                source_ts = "__hf_source_event_timestamp"
                source_created = "__hf_source_created_timestamp"
                features = [
                    f"{feature_view.projection.name_to_use()}__{name}"
                    if full_feature_names
                    else name
                    for name in requested_features
                ]
                rename = {source.timestamp_field: source_ts}
                if source.created_timestamp_column:
                    rename[source.created_timestamp_column] = source_created
                selected = list(dict.fromkeys(join_keys + [source.timestamp_field]))
                if source.created_timestamp_column:
                    selected.append(source.created_timestamp_column)
                selected.extend(requested_features)
                frame = frame[list(dict.fromkeys(selected))].rename(columns=rename)
                frame[source_ts] = pd.to_datetime(frame[source_ts], utc=True)
                if source.created_timestamp_column:
                    frame[source_created] = pd.to_datetime(
                        frame[source_created], utc=True
                    )

                right = frame.rename(columns=dict(zip(requested_features, features)))
                request_cols = ["__hf_entity_row_id", "event_timestamp"] + join_keys
                if join_keys:
                    # pandas matches null join keys to each other. Exclude those
                    # entity rows so missing keys cannot acquire source values.
                    requests = result[request_cols].dropna(subset=join_keys)
                    candidates = requests.merge(
                        right, on=join_keys, how="left", sort=False
                    )
                else:
                    candidates = (
                        result[request_cols]
                        .assign(__hf_cross_join=1)
                        .merge(
                            right.assign(__hf_cross_join=1),
                            on="__hf_cross_join",
                            how="left",
                            sort=False,
                        )
                        .drop(columns="__hf_cross_join")
                    )
                eligible = candidates[source_ts].notna() & (
                    candidates[source_ts] <= candidates["event_timestamp"]
                )
                if feature_view.ttl and feature_view.ttl.total_seconds() > 0:
                    eligible &= candidates[source_ts] >= (
                        candidates["event_timestamp"] - feature_view.ttl
                    )
                if filter_by_created_timestamp and source.created_timestamp_column:
                    eligible &= (
                        candidates[source_created] <= candidates["event_timestamp"]
                    )
                candidates = candidates[eligible]
                order = [source_ts]
                if source.created_timestamp_column:
                    order.append(source_created)
                candidates = candidates.sort_values(order, kind="mergesort")
                candidates = candidates.drop_duplicates(
                    "__hf_entity_row_id", keep="last"
                )
                feature_values = candidates.set_index("__hf_entity_row_id")[features]
                for column in features:
                    result[column] = result["__hf_entity_row_id"].map(
                        feature_values[column]
                    )

            return result.drop(columns=["__hf_entity_row_id"])

        timestamps = pd.to_datetime(entity_df["event_timestamp"], utc=True)
        return HuggingFaceRetrievalJob(
            evaluation_function=evaluate,
            full_feature_names=full_feature_names,
            repo_path=config.repo_path,
            on_demand_feature_views=OnDemandFeatureView.get_requested_odfvs(
                feature_refs, project, registry
            ),
            metadata=RetrievalMetadata(
                features=feature_refs,
                keys=[
                    column
                    for column in entity_df.columns
                    if column != "event_timestamp"
                ],
                min_event_timestamp=timestamps.min().to_pydatetime(),
                max_event_timestamp=timestamps.max().to_pydatetime(),
            ),
        )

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
        warnings.warn(
            "HuggingFaceOfflineStore is a contrib integration in alpha development.",
            RuntimeWarning,
            stacklevel=2,
        )
        if not isinstance(data_source, HuggingFaceSource):
            raise ValueError("HuggingFaceOfflineStore requires HuggingFaceSource.")

        def evaluate() -> pd.DataFrame:
            frame = load_huggingface_dataset(data_source, config).to_pandas()
            if data_source.field_mapping:
                frame = frame.rename(columns=data_source.field_mapping)
            if start_date is not None:
                frame = frame[
                    pd.to_datetime(frame[timestamp_field], utc=True)
                    >= _utc_timestamp(start_date)
                ]
            if end_date is not None:
                frame = frame[
                    pd.to_datetime(frame[timestamp_field], utc=True)
                    <= _utc_timestamp(end_date)
                ]
            sort_columns = [timestamp_field]
            if created_timestamp_column:
                sort_columns.append(created_timestamp_column)
            frame = frame.sort_values(sort_columns, kind="mergesort")
            output_join_keys = join_key_columns
            if output_join_keys:
                frame = frame.drop_duplicates(output_join_keys, keep="last")
            else:
                from feast.feature_view import DUMMY_ENTITY_ID, DUMMY_ENTITY_VAL

                frame[DUMMY_ENTITY_ID] = DUMMY_ENTITY_VAL
                output_join_keys = [DUMMY_ENTITY_ID]
            columns = list(
                dict.fromkeys(
                    output_join_keys
                    + feature_name_columns
                    + [timestamp_field]
                    + ([created_timestamp_column] if created_timestamp_column else [])
                )
            )
            return frame[columns].reset_index(drop=True)

        return HuggingFaceRetrievalJob(
            evaluation_function=evaluate,
            full_feature_names=False,
            repo_path=config.repo_path,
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
        if not isinstance(data_source, HuggingFaceSource):
            raise ValueError("HuggingFaceOfflineStore requires HuggingFaceSource.")

        def evaluate() -> pd.DataFrame:
            frame = load_huggingface_dataset(data_source, config).to_pandas()
            if data_source.field_mapping:
                frame = frame.rename(columns=data_source.field_mapping)
            timestamps = pd.to_datetime(frame[timestamp_field], utc=True)
            if start_date is not None:
                frame = frame[timestamps >= _utc_timestamp(start_date)]
            if end_date is not None:
                frame = frame[timestamps <= _utc_timestamp(end_date)]
            columns = list(
                dict.fromkeys(
                    join_key_columns
                    + feature_name_columns
                    + [timestamp_field]
                    + ([created_timestamp_column] if created_timestamp_column else [])
                )
            )
            return frame[columns].reset_index(drop=True)

        return HuggingFaceRetrievalJob(
            evaluation_function=evaluate,
            full_feature_names=False,
            repo_path=config.repo_path,
        )
