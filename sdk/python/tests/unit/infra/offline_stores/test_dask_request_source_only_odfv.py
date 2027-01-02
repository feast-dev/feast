from datetime import datetime, timedelta

import numpy as np
import pandas as pd
import pytest

from feast import (
    Entity,
    FeatureStore,
    FeatureView,
    Field,
    FileSource,
    RepoConfig,
    RequestSource,
)
from feast.infra.offline_stores.dask import DaskOfflineStoreConfig
from feast.infra.online_stores.sqlite import SqliteOnlineStoreConfig
from feast.on_demand_feature_view import on_demand_feature_view
from feast.types import Float64, Int64
from feast.value_type import ValueType

NOW = datetime(2026, 1, 2)


@pytest.fixture
def store(tmp_path):
    path = str(tmp_path / "driver_stats.parquet")
    pd.DataFrame(
        {
            "driver_id": [1, 2],
            "trips": [5, 7],
            "event_timestamp": [NOW - timedelta(hours=1)] * 2,
        }
    ).to_parquet(path)

    driver = Entity(name="driver", join_keys=["driver_id"], value_type=ValueType.INT64)
    driver_stats = FeatureView(
        name="driver_stats",
        entities=[driver],
        ttl=timedelta(days=1),
        schema=[
            Field(name="driver_id", dtype=Int64),
            Field(name="trips", dtype=Int64),
        ],
        source=FileSource(path=path, timestamp_field="event_timestamp"),
    )
    transaction = RequestSource(
        name="transaction", schema=[Field(name="amount", dtype=Float64)]
    )

    @on_demand_feature_view(
        sources=[transaction],
        schema=[Field(name="log_amount", dtype=Float64)],
        mode="pandas",
    )
    def amount_features(inputs: pd.DataFrame) -> pd.DataFrame:
        return pd.DataFrame({"log_amount": np.log1p(inputs["amount"])})

    store = FeatureStore(
        config=RepoConfig(
            project="dask_request_source_only_odfv",
            registry=str(tmp_path / "registry.db"),
            provider="local",
            offline_store=DaskOfflineStoreConfig(),
            online_store=SqliteOnlineStoreConfig(path=str(tmp_path / "online.db")),
            entity_key_serialization_version=3,
        )
    )
    store.apply([driver, driver_stats, amount_features])
    return store


def _entity_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "driver_id": [1, 2],
            "amount": [10.0, 99.0],
            "event_timestamp": [NOW] * 2,
        }
    )


def test_historical_retrieval_with_only_request_source_odfv(store):
    df = store.get_historical_features(
        entity_df=_entity_df(), features=["amount_features:log_amount"]
    ).to_df()

    assert df["log_amount"].tolist() == pytest.approx([np.log1p(10.0), np.log1p(99.0)])


def test_historical_retrieval_with_only_request_source_odfv_to_arrow(store):
    table = store.get_historical_features(
        entity_df=_entity_df(), features=["amount_features:log_amount"]
    ).to_arrow()

    assert table.column("log_amount").to_pylist() == pytest.approx(
        [np.log1p(10.0), np.log1p(99.0)]
    )


def test_historical_retrieval_with_request_source_odfv_and_feature_view(store):
    df = store.get_historical_features(
        entity_df=_entity_df(),
        features=["driver_stats:trips", "amount_features:log_amount"],
    ).to_df()

    df = df.sort_values("driver_id")
    assert df["trips"].tolist() == [5, 7]
    assert df["log_amount"].tolist() == pytest.approx([np.log1p(10.0), np.log1p(99.0)])
