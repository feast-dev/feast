from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List

import pandas as pd
import pytest

from feast import Entity, FeatureStore, FeatureView, Field, FileSource, RepoConfig
from feast.errors import FeatureNameCollisionError
from feast.infra.online_stores.sqlite import SqliteOnlineStoreConfig
from feast.on_demand_feature_view import on_demand_feature_view
from feast.types import Int64
from feast.utils import _validate_feature_refs
from feast.value_type import ValueType

NOW = datetime(2026, 1, 2, tzinfo=timezone.utc)
ENTITY_DF = pd.DataFrame({"driver_id": [1, 2], "event_timestamp": [NOW] * 2})


def test_feature_name_collision_on_historical_retrieval():
    # _validate_feature_refs is the function that checks for colliding feature names
    # check when feature names collide and 'full_feature_names=False'
    with pytest.raises(FeatureNameCollisionError) as error:
        _validate_feature_refs(
            feature_refs=[
                "driver_stats:conv_rate",
                "driver_stats:avg_daily_trips",
                "customer_profile:current_balance",
                "customer_profile:avg_passenger_count",
                "customer_profile:lifetime_trip_count",
                "customer_profile:avg_daily_trips",
            ],
            full_feature_names=False,
        )

    expected_error_message = (
        "Duplicate features named avg_daily_trips found.\n"
        "The request reads customer_profile:avg_daily_trips, driver_stats:avg_daily_trips. "
        "To resolve this collision, either use the full feature name by setting "
        "'full_feature_names=True', or ensure that the features in question have different names. "
        "On demand feature views read every feature of their sources. To read fewer, select them, "
        "e.g. sources=[driver_stats[['trips']]]."
    )
    assert str(error.value) == expected_error_message

    # check when feature names collide and 'full_feature_names=True'
    with pytest.raises(FeatureNameCollisionError) as error:
        _validate_feature_refs(
            feature_refs=[
                "driver_stats:conv_rate",
                "driver_stats:avg_daily_trips",
                "driver_stats:avg_daily_trips",
                "customer_profile:current_balance",
                "customer_profile:avg_passenger_count",
                "customer_profile:lifetime_trip_count",
                "customer_profile:avg_daily_trips",
            ],
            full_feature_names=True,
        )

    expected_error_message = (
        "Duplicate features named driver_stats__avg_daily_trips found.\n"
        "To resolve this collision, please ensure that the feature views or their own features "
        "have different names. If you're intentionally joining the same feature view twice on "
        "different sets of entities, please rename one of the feature views with '.with_name'."
    )
    assert str(error.value) == expected_error_message


@pytest.fixture
def store(tmp_path: Path) -> FeatureStore:
    driver = Entity(name="driver_id", value_type=ValueType.INT64)
    feature_views = []
    for name, trips in (("daily_stats", [10, 20]), ("weekly_stats", [70, 80])):
        path = str(tmp_path / f"{name}.parquet")
        ENTITY_DF.assign(trips=trips, hours=[7, 8]).to_parquet(path)
        feature_views.append(
            FeatureView(
                name=name,
                entities=[driver],
                ttl=timedelta(days=1),
                schema=[
                    Field(name="driver_id", dtype=Int64),
                    Field(name="trips", dtype=Int64),
                    Field(name="hours", dtype=Int64),
                ],
                source=FileSource(path=path, timestamp_field="event_timestamp"),
            )
        )
    daily_stats, weekly_stats = feature_views

    @on_demand_feature_view(
        sources=[weekly_stats],
        schema=[Field(name="double_trips", dtype=Int64)],
        mode="pandas",
    )
    def weekly_double(inputs: pd.DataFrame) -> pd.DataFrame:
        return pd.DataFrame({"double_trips": inputs["trips"] * 2})

    @on_demand_feature_view(
        sources=[daily_stats[["trips"]], weekly_stats[["trips"]]],
        schema=[Field(name="extra_trips", dtype=Int64)],
        mode="python",
    )
    def weekly_extra(inputs: Dict[str, Any]) -> Dict[str, Any]:
        pairs = zip(inputs["weekly_stats__trips"], inputs["daily_stats__trips"])
        return {"extra_trips": [weekly - daily for weekly, daily in pairs]}

    @on_demand_feature_view(
        sources=[weekly_stats[["hours"]]],
        schema=[Field(name="hours", dtype=Int64)],
        mode="pandas",
    )
    def more_hours(inputs: pd.DataFrame) -> pd.DataFrame:
        return pd.DataFrame({"hours": inputs["hours"] + 1})

    @on_demand_feature_view(
        entities=[driver],
        sources=[weekly_stats],
        schema=[Field(name="triple_trips", dtype=Int64)],
        mode="pandas",
        write_to_online_store=True,
    )
    def stored(inputs: pd.DataFrame) -> pd.DataFrame:
        return pd.DataFrame({"triple_trips": inputs["trips"] * 3})

    store = FeatureStore(
        config=RepoConfig(
            project="test_feature_validation",
            registry=str(tmp_path / "registry.db"),
            provider="local",
            online_store=SqliteOnlineStoreConfig(path=str(tmp_path / "online.db")),
            entity_key_serialization_version=3,
        )
    )
    store.apply(
        [driver, *feature_views, weekly_double, weekly_extra, more_hours, stored]
    )
    store.materialize(NOW - timedelta(days=1), NOW)
    return store


def _get_online_features(
    store: FeatureStore, features: List[str], full_feature_names: bool = False
) -> Dict[str, List[Any]]:
    return store.get_online_features(
        features,
        [{"driver_id": 1}, {"driver_id": 2}],
        full_feature_names=full_feature_names,
    ).to_dict()


def _get_historical_features(
    store: FeatureStore, features: List[str], full_feature_names: bool = False
) -> Dict[str, List[Any]]:
    df = store.get_historical_features(
        ENTITY_DF, features, full_feature_names=full_feature_names
    ).to_df()
    return df.sort_values("driver_id").drop(columns="event_timestamp").to_dict("list")


@pytest.mark.parametrize("retrieve", [_get_online_features, _get_historical_features])
@pytest.mark.parametrize(
    "features, full_name_values",
    [
        (
            ["daily_stats:trips", "weekly_double:double_trips"],
            {
                "daily_stats__trips": [10, 20],
                "weekly_double__double_trips": [140, 160],
            },
        ),
        (["weekly_extra:extra_trips"], {"weekly_extra__extra_trips": [60, 60]}),
    ],
    ids=["requested_feature", "two_sources"],
)
def test_on_demand_feature_view_inputs_must_not_collide(
    store: FeatureStore,
    retrieve: Callable[..., Dict[str, List[Any]]],
    features: List[str],
    full_name_values: Dict[str, List[int]],
) -> None:
    with pytest.raises(
        FeatureNameCollisionError, match="reads daily_stats:trips, weekly_stats:trips"
    ):
        retrieve(store, features)

    result = retrieve(store, features, full_feature_names=True)
    assert result == {"driver_id": [1, 2], **full_name_values}


@pytest.mark.parametrize(
    "features, values",
    [
        (
            ["weekly_stats:trips", "weekly_double:double_trips"],
            {"trips": [70, 80], "double_trips": [140, 160]},
        ),
        (
            ["daily_stats:trips", "more_hours:hours"],
            {"trips": [10, 20], "hours": [8, 9]},
        ),
        (
            ["daily_stats:trips", "stored:triple_trips"],
            {"trips": [10, 20], "triple_trips": [210, 240]},
        ),
    ],
    ids=["requested_input", "selected_input", "stored_view"],
)
def test_on_demand_feature_view_without_collision(
    store: FeatureStore, features: List[str], values: Dict[str, List[int]]
) -> None:
    result = _get_online_features(store, features)
    assert result == {"driver_id": [1, 2], **values}
