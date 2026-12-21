"""Offline store backed by Parquet files on the Hugging Face Hub."""

import warnings
from datetime import datetime
from typing import List, Literal, Optional, Union

import dask.dataframe as dd
import pandas as pd

from feast.data_source import DataSource
from feast.feature_view import FeatureView
from feast.infra.offline_stores.dask import DaskOfflineStore, DaskOfflineStoreConfig
from feast.infra.offline_stores.offline_store import RetrievalJob
from feast.infra.registry.base_registry import BaseRegistry
from feast.repo_config import RepoConfig


class HuggingFaceOfflineStoreConfig(DaskOfflineStoreConfig):
    """Configuration for the Hugging Face Hub backed Dask offline store."""

    type: Literal[  # type: ignore[assignment]
        "huggingface",
        "feast.infra.offline_stores.contrib.huggingface_offline_store.huggingface.HuggingFaceOfflineStore",
    ] = (
        "feast.infra.offline_stores.contrib.huggingface_offline_store.huggingface.HuggingFaceOfflineStore"
    )


class HuggingFaceOfflineStore(DaskOfflineStore):
    """Use Dask retrieval over Parquet files stored in Hugging Face dataset repos.

    Dataset access uses the Hugging Face Hub's ``hf://`` filesystem. Authentication
    follows the standard Hugging Face Hub login/token environment configuration.
    """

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
        warnings.warn(
            "HuggingFaceOfflineStore is a contrib integration in alpha development.",
            RuntimeWarning,
            stacklevel=2,
        )
        return DaskOfflineStore.get_historical_features(
            config,
            feature_views,
            feature_refs,
            entity_df,
            registry,
            project,
            full_feature_names,
            filter_by_created_timestamp,
            **kwargs,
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
        return DaskOfflineStore.pull_latest_from_table_or_query(
            config,
            data_source,
            join_key_columns,
            feature_name_columns,
            timestamp_field,
            created_timestamp_column,
            start_date,
            end_date,
        )
