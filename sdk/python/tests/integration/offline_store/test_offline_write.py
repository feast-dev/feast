import json
import random
from datetime import timedelta

import numpy as np
import pandas as pd
import pytest

from feast import FeatureView, Field
from feast.types import Float32, Int32, Json, Map, String, Struct
from feast.utils import _utc_now
from tests.universal.feature_repos.repo_configuration import (
    construct_universal_feature_views,
)
from tests.universal.feature_repos.universal.entities import driver


@pytest.mark.integration
@pytest.mark.universal_offline_stores
def test_reorder_columns(environment, universal_data_sources):
    """Tests that a dataframe with columns in the wrong order is reordered."""
    if not environment.data_source_creator.supports_offline_writes:
        pytest.skip("The offline store does not write to this creator's sources")
    store = environment.feature_store
    _, _, data_sources = universal_data_sources
    feature_views = construct_universal_feature_views(data_sources)
    driver_fv = feature_views.driver
    store.apply([driver(), driver_fv])

    now = _utc_now()
    ts = pd.Timestamp(now).round("ms")

    # This dataframe has columns in the wrong order.
    df_to_write = pd.DataFrame.from_dict(
        {
            "avg_daily_trips": [random.randint(0, 10), random.randint(0, 10)],
            "created": [ts, ts],
            "conv_rate": [random.random(), random.random()],
            "event_timestamp": [ts, ts],
            "acc_rate": [random.random(), random.random()],
            "driver_id": [1001, 1001],
            "driver_metadata": [
                {"vehicle_type": "sedan", "rating": "4.5"},
                {"vehicle_type": "suv", "rating": "3.8"},
            ],
            "driver_config": [
                json.dumps({"max_distance_km": 100, "preferred_zones": ["north"]}),
                json.dumps({"max_distance_km": 50, "preferred_zones": ["south"]}),
            ],
            "driver_profile": [
                {"name": "driver_1001", "age": "30"},
                {"name": "driver_1001", "age": "30"},
            ],
        },
    )

    store.write_to_offline_store(
        driver_fv.name, df_to_write, allow_registry_cache=False
    )


@pytest.mark.integration
@pytest.mark.universal_offline_stores
def test_writing_incorrect_schema_fails(environment, universal_data_sources):
    """Tests that writing a dataframe with an incorrect schema fails."""
    store = environment.feature_store
    _, _, data_sources = universal_data_sources
    feature_views = construct_universal_feature_views(data_sources)
    driver_fv = feature_views.driver
    store.apply([driver(), driver_fv])

    now = _utc_now()
    ts = pd.Timestamp(now).round("ms")

    expected_df = pd.DataFrame.from_dict(
        {
            "event_timestamp": [ts - timedelta(hours=3), ts],
            "driver_id": [1001, 1002],
            "conv_rate": [random.random(), random.random()],
            "incorrect_schema": [random.randint(0, 10), random.randint(0, 10)],
            "created": [ts, ts],
        },
    )
    expected_missing = [
        "acc_rate",
        "avg_daily_trips",
        "driver_config",
        "driver_metadata",
        "driver_profile",
    ]
    expected_extra = ["incorrect_schema"]

    with pytest.raises(ValueError, match="missing_expected_columns") as excinfo:
        store.write_to_offline_store(
            driver_fv.name, expected_df, allow_registry_cache=False
        )

    error_message = str(excinfo.value)
    assert f"missing_expected_columns: {expected_missing}" in error_message
    assert f"extra_unexpected_columns: {expected_extra}" in error_message


@pytest.mark.integration
@pytest.mark.universal_offline_stores
def test_writing_consecutively_to_offline_store(environment, universal_data_sources):
    if not environment.data_source_creator.supports_offline_writes:
        pytest.skip("The offline store does not write to this creator's sources")
    store = environment.feature_store
    _, _, data_sources = universal_data_sources
    driver_entity = driver()
    driver_stats = FeatureView(
        name="driver_stats",
        entities=[driver_entity],
        schema=[
            Field(name="avg_daily_trips", dtype=Int32),
            Field(name="conv_rate", dtype=Float32),
            Field(name="acc_rate", dtype=Float32),
            Field(name="driver_metadata", dtype=Map),
            Field(name="driver_config", dtype=Json),
            Field(
                name="driver_profile",
                dtype=Struct({"name": String, "age": String}),
            ),
        ],
        source=data_sources.driver,
        ttl=timedelta(
            minutes=10
        ),  # This is to make sure all offline store data is out of date since get_historical_features() only searches backwards for a ttl window.
    )

    now = _utc_now()
    ts = pd.Timestamp(now, unit="ns")

    entity_df = pd.DataFrame.from_dict(
        {
            "driver_id": [1001, 1001],
            "event_timestamp": [ts + timedelta(hours=3), ts + timedelta(hours=4)],
        }
    )

    store.apply([driver_entity, driver_stats])
    # Refresh registry after apply to ensure subsequent reads see the new feature view
    store.refresh_registry()
    df = store.get_historical_features(
        entity_df=entity_df,
        features=[
            "driver_stats:conv_rate",
            "driver_stats:acc_rate",
            "driver_stats:avg_daily_trips",
        ],
        full_feature_names=False,
    ).to_df()

    assert df["conv_rate"].isnull().all()
    assert df["acc_rate"].isnull().all()
    assert df["avg_daily_trips"].isnull().all()

    first_df = pd.DataFrame.from_dict(
        {
            "event_timestamp": [ts + timedelta(hours=3), ts + timedelta(hours=4)],
            "driver_id": [1001, 1001],
            "conv_rate": [random.random(), random.random()],
            "acc_rate": [random.random(), random.random()],
            "avg_daily_trips": [random.randint(0, 10), random.randint(0, 10)],
            "created": [ts, ts],
            "driver_metadata": [
                {"vehicle_type": "sedan", "rating": "4.5"},
                {"vehicle_type": "suv", "rating": "3.8"},
            ],
            "driver_config": [
                json.dumps({"max_distance_km": 100, "preferred_zones": ["north"]}),
                json.dumps({"max_distance_km": 50, "preferred_zones": ["south"]}),
            ],
            "driver_profile": [
                {"name": "driver_1001", "age": "30"},
                {"name": "driver_1001", "age": "35"},
            ],
        },
    )
    first_df = first_df.astype({"conv_rate": "float32", "acc_rate": "float32"})
    store.write_to_offline_store(
        driver_stats.name, first_df, allow_registry_cache=False
    )

    after_write_df: pd.DataFrame = store.get_historical_features(
        entity_df=entity_df,
        features=[
            "driver_stats:conv_rate",
            "driver_stats:acc_rate",
            "driver_stats:avg_daily_trips",
        ],
        full_feature_names=False,
    ).to_df()
    after_write_df = after_write_df.sort_values("event_timestamp").reset_index(
        drop=True
    )

    print(f"After: {after_write_df}\nFirst: {first_df}")
    print(
        f"After: {after_write_df['conv_rate'].reset_index(drop=True)}\nFirst: {first_df['conv_rate'].reset_index(drop=True)}"
    )

    assert len(after_write_df) == len(first_df)
    for field in ["conv_rate", "acc_rate", "avg_daily_trips"]:
        assert np.equal(
            after_write_df[field].reset_index(drop=True),
            first_df[field].reset_index(drop=True),
        ).all(), (
            f"Field: {field}\n"
            f"After: {after_write_df[field].reset_index(drop=True)}\n"
            f"First: {first_df[field].reset_index(drop=True)}"
        )

    second_df = pd.DataFrame.from_dict(
        {
            "event_timestamp": [ts + timedelta(hours=5), ts + timedelta(hours=6)],
            "driver_id": [1001, 1001],
            "conv_rate": [random.random(), random.random()],
            "acc_rate": [random.random(), random.random()],
            "avg_daily_trips": [random.randint(0, 10), random.randint(0, 10)],
            "created": [ts, ts],
            "driver_metadata": [
                {"vehicle_type": "truck", "rating": "4.0"},
                {"vehicle_type": "sedan", "rating": "4.2"},
            ],
            "driver_config": [
                json.dumps({"max_distance_km": 150, "preferred_zones": ["east"]}),
                json.dumps({"max_distance_km": 200, "preferred_zones": ["west"]}),
            ],
            "driver_profile": [
                {"name": "driver_1001", "age": "31"},
                {"name": "driver_1001", "age": "36"},
            ],
        },
    )
    second_df = second_df.astype({"conv_rate": "float32", "acc_rate": "float32"})

    store.write_to_offline_store(
        driver_stats.name, second_df, allow_registry_cache=False
    )

    entity_df = pd.DataFrame.from_dict(
        {
            "driver_id": [1001, 1001, 1001, 1001],
            "event_timestamp": [
                ts + timedelta(hours=3),
                ts + timedelta(hours=4),
                ts + timedelta(hours=5),
                ts + timedelta(hours=6),
            ],
        }
    )

    after_write_df = store.get_historical_features(
        entity_df=entity_df,
        features=[
            "driver_stats:conv_rate",
            "driver_stats:acc_rate",
            "driver_stats:avg_daily_trips",
        ],
        full_feature_names=False,
    ).to_df()
    after_write_df = after_write_df.sort_values("event_timestamp").reset_index(
        drop=True
    )
    expected_df = pd.concat([first_df, second_df])
    assert len(after_write_df) == len(expected_df)
    for field in ["conv_rate", "acc_rate", "avg_daily_trips"]:
        assert np.equal(
            after_write_df[field].reset_index(drop=True),
            expected_df[field].reset_index(drop=True),
        ).all(), (
            f"Field: {field}\n"
            f"After: {after_write_df[field].reset_index(drop=True)}\n"
            f"First: {expected_df[field].reset_index(drop=True)}"
        )
