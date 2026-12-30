from datetime import datetime, timedelta
from pathlib import Path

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
from feast.infra.offline_stores.file_source import SavedDatasetFileStorage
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
            "conv_rate": [0.1, 0.2],
            "acc_rate": [0.5, 0.6],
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
            Field(name="conv_rate", dtype=Float64),
            Field(name="acc_rate", dtype=Float64),
        ],
        source=FileSource(path=path, timestamp_field="event_timestamp"),
    )
    request_source = RequestSource(
        name="request_source", schema=[Field(name="val_to_add", dtype=Int64)]
    )

    @on_demand_feature_view(
        sources=[driver_stats, request_source],
        schema=[Field(name="conv_rate_plus_val", dtype=Float64)],
        mode="pandas",
    )
    def conv_rate_plus_val(inputs: pd.DataFrame) -> pd.DataFrame:
        df = pd.DataFrame()
        df["conv_rate_plus_val"] = inputs["conv_rate"] + inputs["val_to_add"]
        return df

    store = FeatureStore(
        config=RepoConfig(
            project="test_odfv_input_columns",
            registry=str(tmp_path / "registry.db"),
            provider="local",
            online_store=SqliteOnlineStoreConfig(path=str(tmp_path / "online.db")),
            entity_key_serialization_version=3,
        )
    )
    store.apply([driver, driver_stats, conv_rate_plus_val])
    return store


def _entity_df(**extra_columns) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "driver_id": [1, 2],
            "event_timestamp": [NOW] * 2,
            "val_to_add": [1, 2],
            **extra_columns,
        }
    )


@pytest.mark.parametrize("full_feature_names", [False, True])
def test_unrequested_odfv_inputs_are_not_returned(store, full_feature_names):
    df = store.get_historical_features(
        entity_df=_entity_df(),
        features=["conv_rate_plus_val:conv_rate_plus_val"],
        full_feature_names=full_feature_names,
    ).to_df()

    feature = (
        "conv_rate_plus_val__conv_rate_plus_val"
        if full_feature_names
        else "conv_rate_plus_val"
    )
    assert sorted(df.columns) == sorted(
        ["driver_id", "event_timestamp", "val_to_add", feature]
    )
    assert sorted(df[feature].tolist()) == pytest.approx([1.1, 2.2])


def test_requested_odfv_input_is_still_returned(store):
    df = store.get_historical_features(
        entity_df=_entity_df(),
        features=[
            "driver_stats:conv_rate",
            "conv_rate_plus_val:conv_rate_plus_val",
        ],
    ).to_df()

    assert "conv_rate" in df.columns
    assert "conv_rate_plus_val" in df.columns
    assert "acc_rate" not in df.columns


def test_entity_df_column_with_odfv_input_name_is_kept(store):
    df = store.get_historical_features(
        entity_df=_entity_df(acc_rate=[9.0, 9.0]),
        features=["conv_rate_plus_val:conv_rate_plus_val"],
    ).to_df()

    assert df["acc_rate"].tolist() == [9.0, 9.0]
    assert "conv_rate" not in df.columns


def test_to_arrow_drops_unrequested_odfv_inputs(store):
    table = store.get_historical_features(
        entity_df=_entity_df(),
        features=["conv_rate_plus_val:conv_rate_plus_val"],
    ).to_arrow()

    assert "conv_rate" not in table.column_names
    assert "acc_rate" not in table.column_names
    assert "conv_rate_plus_val" in table.column_names


@pytest.mark.parametrize("full_feature_names", [False, True])
def test_saved_dataset_has_only_the_requested_features(
    store: FeatureStore, tmp_path: Path, full_feature_names: bool
) -> None:
    features = ["driver_stats:conv_rate", "conv_rate_plus_val:conv_rate_plus_val"]
    job = store.get_historical_features(
        entity_df=_entity_df(),
        features=features,
        full_feature_names=full_feature_names,
    )
    # The job must not depend on what the caller does with the list afterwards.
    requested, features[:] = list(features), ["driver_stats:acc_rate"]
    dataset = store.create_saved_dataset(
        from_=job,
        name="training_data",
        storage=SavedDatasetFileStorage(path=str(tmp_path / "training_data.parquet")),
    )

    expected = job.to_df().drop(columns="val_to_add")
    for saved_dataset in (dataset, store.get_saved_dataset("training_data")):
        df = saved_dataset.to_df()
        pd.testing.assert_frame_equal(df[expected.columns], expected)
        assert len(df.columns) == len(expected.columns)
        assert saved_dataset.features == requested
