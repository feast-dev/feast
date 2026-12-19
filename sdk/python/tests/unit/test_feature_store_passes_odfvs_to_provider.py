from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import pandas as pd
import pytest

from feast import Entity, FeatureStore, FeatureView, Field, FileSource, RepoConfig
from feast.infra.offline_stores.dask import DaskOfflineStoreConfig
from feast.infra.offline_stores.offline_store import RetrievalJob
from feast.infra.online_stores.sqlite import SqliteOnlineStoreConfig
from feast.on_demand_feature_view import on_demand_feature_view
from feast.types import Float64
from feast.value_type import ValueType

driver = Entity(name="driver", join_keys=["driver_id"], value_type=ValueType.INT64)

driver_stats = FeatureView(
    name="driver_stats",
    entities=[driver],
    ttl=timedelta(days=1),
    schema=[Field(name="conv_rate", dtype=Float64)],
    source=FileSource(path="driver_stats.parquet", timestamp_field="event_timestamp"),
)


@on_demand_feature_view(
    sources=[driver_stats],
    schema=[Field(name="conv_rate_plus_one", dtype=Float64)],
    mode="pandas",
)
def driver_stats_plus_one(inputs: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame({"conv_rate_plus_one": inputs["conv_rate"] + 1})


class _CapturingProvider:
    def __init__(self):
        self.calls = []

    def get_historical_features(
        self,
        config,
        feature_views,
        feature_refs,
        entity_df,
        registry,
        project,
        full_feature_names,
        on_demand_feature_views=None,
        **kwargs,
    ):
        self.calls.append(on_demand_feature_views)
        return RetrievalJob()


class _LegacyProvider:
    """A provider written against the signature without ``on_demand_feature_views``."""

    def __init__(self):
        self.call_count = 0

    def get_historical_features(
        self,
        config,
        feature_views,
        feature_refs,
        entity_df,
        registry,
        project,
        full_feature_names,
    ):
        self.call_count += 1
        return RetrievalJob()


class _KwargsOnlyProvider:
    """A provider that accepts extra arguments only through ``**kwargs``."""

    def __init__(self):
        self.calls = []

    def get_historical_features(
        self,
        config,
        feature_views,
        feature_refs,
        entity_df,
        registry,
        project,
        full_feature_names,
        **kwargs,
    ):
        self.calls.append(kwargs.get("on_demand_feature_views"))
        return RetrievalJob()


@pytest.fixture
def store(tmp_path):
    fs = FeatureStore(
        config=RepoConfig(
            project="odfvs_to_provider",
            registry=str(tmp_path / "registry.db"),
            provider="local",
            entity_key_serialization_version=3,
            offline_store=DaskOfflineStoreConfig(),
            online_store=SqliteOnlineStoreConfig(path=str(tmp_path / "online.db")),
        )
    )
    fs.apply([driver, driver_stats, driver_stats_plus_one])
    return fs


def _entity_df():
    return pd.DataFrame(
        {
            "driver_id": [1001],
            "event_timestamp": [datetime(2024, 1, 1, tzinfo=timezone.utc)],
        }
    )


def test_feature_store_passes_on_demand_feature_views_to_provider(store):
    provider = _CapturingProvider()

    with patch.object(FeatureStore, "_get_provider", return_value=provider):
        store.get_historical_features(
            entity_df=_entity_df(),
            features=["driver_stats_plus_one:conv_rate_plus_one"],
        )

    assert len(provider.calls) == 1
    assert [odfv.name for odfv in provider.calls[0]] == ["driver_stats_plus_one"]


def test_feature_store_does_not_pass_on_demand_feature_views_when_none_requested(
    store,
):
    provider = _CapturingProvider()

    with patch.object(FeatureStore, "_get_provider", return_value=provider):
        store.get_historical_features(
            entity_df=_entity_df(), features=["driver_stats:conv_rate"]
        )

    assert provider.calls == [None]


def test_provider_without_on_demand_feature_views_argument_still_works(store):
    provider = _LegacyProvider()

    with patch.object(FeatureStore, "_get_provider", return_value=provider):
        store.get_historical_features(
            entity_df=_entity_df(), features=["driver_stats:conv_rate"]
        )

    assert provider.call_count == 1


def test_provider_without_on_demand_feature_views_argument_handles_odfv_request(
    store,
):
    provider = _LegacyProvider()

    with patch.object(FeatureStore, "_get_provider", return_value=provider):
        store.get_historical_features(
            entity_df=_entity_df(),
            features=["driver_stats_plus_one:conv_rate_plus_one"],
        )

    assert provider.call_count == 1


def test_provider_with_only_kwargs_receives_on_demand_feature_views(store):
    provider = _KwargsOnlyProvider()

    with patch.object(FeatureStore, "_get_provider", return_value=provider):
        store.get_historical_features(
            entity_df=_entity_df(),
            features=["driver_stats_plus_one:conv_rate_plus_one"],
        )

    assert len(provider.calls) == 1
    assert [odfv.name for odfv in provider.calls[0]] == ["driver_stats_plus_one"]
