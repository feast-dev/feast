import os
import re
import tempfile
from datetime import datetime, timedelta

import pandas as pd
import pyarrow as pa
import pytest

from feast import (
    Entity,
    FeatureService,
    FeatureStore,
    FeatureView,
    FileSource,
    RepoConfig,
    RequestSource,
)
from feast.driver_test_data import create_driver_hourly_stats_df
from feast.field import Field
from feast.infra.online_stores.sqlite import SqliteOnlineStoreConfig
from feast.on_demand_feature_view import on_demand_feature_view
from feast.repo_config import RegistryConfig
from feast.types import (
    Array,
    Bool,
    Float32,
    Float64,
    Int64,
    String,
)


def test_pandas_transformation():
    with tempfile.TemporaryDirectory() as data_dir:
        store = FeatureStore(
            config=RepoConfig(
                project="test_on_demand_python_transformation",
                registry=os.path.join(data_dir, "registry.db"),
                provider="local",
                entity_key_serialization_version=3,
                online_store=SqliteOnlineStoreConfig(
                    path=os.path.join(data_dir, "online.db")
                ),
            )
        )

        # Generate test data.
        end_date = datetime.now().replace(microsecond=0, second=0, minute=0)
        start_date = end_date - timedelta(days=15)

        driver_entities = [1001, 1002, 1003, 1004, 1005]
        driver_df = create_driver_hourly_stats_df(driver_entities, start_date, end_date)
        driver_stats_path = os.path.join(data_dir, "driver_stats.parquet")
        driver_df.to_parquet(path=driver_stats_path, allow_truncated_timestamps=True)

        driver = Entity(name="driver", join_keys=["driver_id"])

        driver_stats_source = FileSource(
            name="driver_hourly_stats_source",
            path=driver_stats_path,
            timestamp_field="event_timestamp",
            created_timestamp_column="created",
        )

        driver_stats_fv = FeatureView(
            name="driver_hourly_stats",
            entities=[driver],
            ttl=timedelta(days=0),
            schema=[
                Field(name="conv_rate", dtype=Float32),
                Field(name="acc_rate", dtype=Float32),
                Field(name="avg_daily_trips", dtype=Int64),
            ],
            online=True,
            source=driver_stats_source,
        )

        @on_demand_feature_view(
            sources=[driver_stats_fv],
            schema=[Field(name="conv_rate_plus_acc", dtype=Float64)],
            mode="pandas",
        )
        def pandas_view(inputs: pd.DataFrame) -> pd.DataFrame:
            df = pd.DataFrame()
            df["conv_rate_plus_acc"] = inputs["conv_rate"] + inputs["acc_rate"]
            return df

        store.apply([driver, driver_stats_source, driver_stats_fv, pandas_view])

        entity_rows = [
            {
                "driver_id": 1001,
            }
        ]
        store.write_to_online_store(
            feature_view_name="driver_hourly_stats", df=driver_df
        )

        online_response = store.get_online_features(
            entity_rows=entity_rows,
            features=[
                "driver_hourly_stats:conv_rate",
                "driver_hourly_stats:acc_rate",
                "driver_hourly_stats:avg_daily_trips",
                "pandas_view:conv_rate_plus_acc",
            ],
        ).to_df()

        assert online_response["conv_rate_plus_acc"].equals(
            online_response["conv_rate"] + online_response["acc_rate"]
        )


def test_pandas_transformation_returning_all_data_types():
    with tempfile.TemporaryDirectory() as data_dir:
        store = FeatureStore(
            config=RepoConfig(
                project="test_on_demand_python_transformation",
                registry=os.path.join(data_dir, "registry.db"),
                provider="local",
                entity_key_serialization_version=3,
                online_store=SqliteOnlineStoreConfig(
                    path=os.path.join(data_dir, "online.db")
                ),
            )
        )

        # Generate test data.
        end_date = datetime.now().replace(microsecond=0, second=0, minute=0)
        start_date = end_date - timedelta(days=15)

        driver_entities = [1001, 1002, 1003, 1004, 1005]
        driver_df = create_driver_hourly_stats_df(driver_entities, start_date, end_date)
        driver_stats_path = os.path.join(data_dir, "driver_stats.parquet")
        driver_df.to_parquet(path=driver_stats_path, allow_truncated_timestamps=True)

        driver = Entity(name="driver", join_keys=["driver_id"])

        driver_stats_source = FileSource(
            name="driver_hourly_stats_source",
            path=driver_stats_path,
            timestamp_field="event_timestamp",
            created_timestamp_column="created",
        )

        driver_stats_fv = FeatureView(
            name="driver_hourly_stats",
            entities=[driver],
            ttl=timedelta(days=0),
            schema=[
                Field(name="conv_rate", dtype=Float32),
                Field(name="acc_rate", dtype=Float32),
                Field(name="avg_daily_trips", dtype=Int64),
            ],
            online=True,
            source=driver_stats_source,
        )

        request_source = RequestSource(
            name="request_source",
            schema=[
                Field(name="avg_daily_trip_rank_thresholds", dtype=Array(Int64)),
                Field(name="avg_daily_trip_rank_names", dtype=Array(String)),
            ],
        )

        @on_demand_feature_view(
            sources=[request_source, driver_stats_fv],
            schema=[
                Field(name="highest_achieved_rank", dtype=String),
                Field(name="avg_daily_trips_plus_one", dtype=Int64),
                Field(name="conv_rate_plus_acc", dtype=Float64),
                Field(name="is_highest_rank", dtype=Bool),
                Field(name="achieved_ranks", dtype=Array(String)),
                Field(name="trips_until_next_rank_int", dtype=Array(Int64)),
                Field(name="trips_until_next_rank_float", dtype=Array(Float64)),
                Field(name="achieved_ranks_mask", dtype=Array(Bool)),
            ],
            mode="pandas",
        )
        def pandas_view(inputs: pd.DataFrame) -> pd.DataFrame:
            df = pd.DataFrame()
            df["conv_rate_plus_acc"] = inputs["conv_rate"] + inputs["acc_rate"]
            df["avg_daily_trips_plus_one"] = inputs["avg_daily_trips"] + 1

            df["trips_until_next_rank_int"] = inputs[
                ["avg_daily_trips", "avg_daily_trip_rank_thresholds"]
            ].apply(
                lambda x: [max(threshold - x.iloc[0], 0) for threshold in x.iloc[1]],
                axis=1,
            )
            df["trips_until_next_rank_float"] = df["trips_until_next_rank_int"].map(
                lambda values: [float(value) for value in values]
            )
            df["achieved_ranks_mask"] = df["trips_until_next_rank_int"].map(
                lambda values: [value <= 0 for value in values]
            )

            temp = pd.concat(
                [df[["achieved_ranks_mask"]], inputs[["avg_daily_trip_rank_names"]]],
                axis=1,
            )
            df["achieved_ranks"] = temp.apply(
                lambda x: [
                    rank if achieved else "Locked"
                    for achieved, rank in zip(x.iloc[0], x.iloc[1])
                ],
                axis=1,
            )
            df["highest_achieved_rank"] = (
                df["achieved_ranks"]
                .map(
                    lambda ranks: str(
                        ([rank for rank in ranks if rank != "Locked"][-1:] or ["None"])[
                            0
                        ]
                    )
                )
                .astype("string")
            )
            df["is_highest_rank"] = df["achieved_ranks"].map(
                lambda ranks: ranks[-1] != "Locked"
            )
            return df

        store.apply([driver, driver_stats_source, driver_stats_fv, pandas_view])

        entity_rows = [
            {
                "driver_id": 1001,
                "avg_daily_trip_rank_thresholds": [100, 250, 500, 1000],
                "avg_daily_trip_rank_names": ["Bronze", "Silver", "Gold", "Platinum"],
            }
        ]
        store.write_to_online_store(
            feature_view_name="driver_hourly_stats", df=driver_df
        )

        online_response = store.get_online_features(
            entity_rows=entity_rows,
            features=[
                "driver_hourly_stats:conv_rate",
                "driver_hourly_stats:acc_rate",
                "driver_hourly_stats:avg_daily_trips",
                "pandas_view:avg_daily_trips_plus_one",
                "pandas_view:conv_rate_plus_acc",
                "pandas_view:trips_until_next_rank_int",
                "pandas_view:trips_until_next_rank_float",
                "pandas_view:achieved_ranks_mask",
                "pandas_view:achieved_ranks",
                "pandas_view:highest_achieved_rank",
                "pandas_view:is_highest_rank",
            ],
        ).to_df()
        # We use to_df here to ensure we use the pandas backend, but convert to a dict for comparisons
        result = online_response.to_dict(orient="records")[0]

        # Type assertions
        # Materialized view
        assert type(result["conv_rate"]) == float
        assert type(result["acc_rate"]) == float
        assert type(result["avg_daily_trips"]) == int
        # On-demand view
        assert type(result["avg_daily_trips_plus_one"]) == int
        assert type(result["conv_rate_plus_acc"]) == float
        assert type(result["highest_achieved_rank"]) == str
        assert type(result["is_highest_rank"]) == bool

        assert type(result["trips_until_next_rank_int"]) == list
        assert all([type(e) == int for e in result["trips_until_next_rank_int"]])

        assert type(result["trips_until_next_rank_float"]) == list
        assert all([type(e) == float for e in result["trips_until_next_rank_float"]])

        assert type(result["achieved_ranks"]) == list
        assert all([type(e) == str for e in result["achieved_ranks"]])

        assert type(result["achieved_ranks_mask"]) == list
        assert all([type(e) == bool for e in result["achieved_ranks_mask"]])

        # Value assertions
        expected_trips_until_next_rank = [
            max(threshold - result["avg_daily_trips"], 0)
            for threshold in entity_rows[0]["avg_daily_trip_rank_thresholds"]
        ]
        expected_mask = [value <= 0 for value in expected_trips_until_next_rank]
        expected_ranks = [
            rank if achieved else "Locked"
            for achieved, rank in zip(
                expected_mask, entity_rows[0]["avg_daily_trip_rank_names"]
            )
        ]
        highest_rank = (
            [rank for rank in expected_ranks if rank != "Locked"][-1:] or ["None"]
        )[0]

        assert result["conv_rate_plus_acc"] == result["conv_rate"] + result["acc_rate"]
        assert result["avg_daily_trips_plus_one"] == result["avg_daily_trips"] + 1
        assert result["highest_achieved_rank"] == highest_rank
        assert result["is_highest_rank"] == (expected_ranks[-1] != "Locked")

        assert result["trips_until_next_rank_int"] == expected_trips_until_next_rank
        assert result["trips_until_next_rank_float"] == [
            float(value) for value in expected_trips_until_next_rank
        ]
        assert result["achieved_ranks_mask"] == expected_mask
        assert result["achieved_ranks"] == expected_ranks


def test_invalid_pandas_transformation_raises_type_error_on_apply():
    with tempfile.TemporaryDirectory() as data_dir:
        store = FeatureStore(
            config=RepoConfig(
                project="test_on_demand_python_transformation",
                registry=os.path.join(data_dir, "registry.db"),
                provider="local",
                entity_key_serialization_version=3,
                online_store=SqliteOnlineStoreConfig(
                    path=os.path.join(data_dir, "online.db")
                ),
            )
        )

        request_source = RequestSource(
            name="request_source",
            schema=[
                Field(name="driver_name", dtype=String),
            ],
        )

        @on_demand_feature_view(
            sources=[request_source],
            schema=[Field(name="driver_name_lower", dtype=String)],
            mode="pandas",
        )
        def pandas_view(inputs: pd.DataFrame) -> pd.DataFrame:
            return pd.DataFrame({"driver_name_lower": []})

        with pytest.raises(
            TypeError,
            match=re.escape(
                "Failed to infer type for feature 'driver_name_lower' with value '[]' since no items were returned by the UDF."
            ),
        ):
            store.apply([request_source, pandas_view])


def test_odfv_udf_does_not_receive_undeclared_source_columns():
    """#6158: a pandas ODFV's UDF should only see its own source columns, not
    features from another feature view that was requested too."""
    with tempfile.TemporaryDirectory() as data_dir:
        store = FeatureStore(
            config=RepoConfig(
                project="test_odfv_source_isolation",
                registry=os.path.join(data_dir, "registry.db"),
                provider="local",
                entity_key_serialization_version=3,
                online_store=SqliteOnlineStoreConfig(
                    path=os.path.join(data_dir, "online.db")
                ),
            )
        )

        end_date = datetime.now().replace(microsecond=0, second=0, minute=0)
        start_date = end_date - timedelta(days=15)
        driver_df = create_driver_hourly_stats_df([1001], start_date, end_date)
        driver_stats_path = os.path.join(data_dir, "driver_stats.parquet")
        driver_df.to_parquet(path=driver_stats_path, allow_truncated_timestamps=True)

        driver = Entity(name="driver", join_keys=["driver_id"])
        source = FileSource(
            name="driver_hourly_stats_source",
            path=driver_stats_path,
            timestamp_field="event_timestamp",
            created_timestamp_column="created",
        )

        # Two feature views from the same source. The ODFV declares only fv_declared.
        fv_declared = FeatureView(
            name="fv_declared",
            entities=[driver],
            ttl=timedelta(days=0),
            schema=[Field(name="conv_rate", dtype=Float32)],
            online=True,
            source=source,
        )
        fv_undeclared = FeatureView(
            name="fv_undeclared",
            entities=[driver],
            ttl=timedelta(days=0),
            schema=[Field(name="avg_daily_trips", dtype=Int64)],
            online=True,
            source=source,
        )

        @on_demand_feature_view(
            sources=[fv_declared],
            schema=[
                Field(name="saw_undeclared", dtype=Bool),
                Field(name="saw_declared", dtype=Bool),
                Field(name="saw_join_key", dtype=Bool),
            ],
            mode="pandas",
        )
        def guard_view(inputs: pd.DataFrame) -> pd.DataFrame:
            out = pd.DataFrame()
            n = range(len(inputs))
            out["saw_undeclared"] = ["avg_daily_trips" in inputs.columns for _ in n]
            out["saw_declared"] = ["conv_rate" in inputs.columns for _ in n]
            out["saw_join_key"] = ["driver_id" in inputs.columns for _ in n]
            return out

        store.apply([driver, source, fv_declared, fv_undeclared, guard_view])
        store.write_to_online_store(feature_view_name="fv_declared", df=driver_df)
        store.write_to_online_store(feature_view_name="fv_undeclared", df=driver_df)

        response = store.get_online_features(
            entity_rows=[{"driver_id": 1001}],
            features=[
                "fv_declared:conv_rate",
                "fv_undeclared:avg_daily_trips",
                "guard_view:saw_undeclared",
                "guard_view:saw_declared",
                "guard_view:saw_join_key",
            ],
        ).to_dict()

        # the other FV's column should be hidden; ours and the join key should not
        assert response["saw_undeclared"] == [False]
        assert response["saw_declared"] == [True]
        assert response["saw_join_key"] == [True]


def _two_fv_store(data_dir):
    store = FeatureStore(
        config=RepoConfig(
            project="test_odfv_source_isolation",
            registry=os.path.join(data_dir, "registry.db"),
            provider="local",
            entity_key_serialization_version=3,
            online_store=SqliteOnlineStoreConfig(
                path=os.path.join(data_dir, "online.db")
            ),
        )
    )
    end_date = datetime.now().replace(microsecond=0, second=0, minute=0)
    start_date = end_date - timedelta(days=15)
    driver_df = create_driver_hourly_stats_df([1001], start_date, end_date)
    path = os.path.join(data_dir, "driver_stats.parquet")
    driver_df.to_parquet(path=path, allow_truncated_timestamps=True)
    driver = Entity(name="driver", join_keys=["driver_id"])
    src = FileSource(
        name="driver_hourly_stats_source",
        path=path,
        timestamp_field="event_timestamp",
        created_timestamp_column="created",
    )
    fv1 = FeatureView(
        name="fv1",
        entities=[driver],
        ttl=timedelta(days=0),
        schema=[Field(name="conv_rate", dtype=Float32)],
        online=True,
        source=src,
    )
    fv2 = FeatureView(
        name="fv2",
        entities=[driver],
        ttl=timedelta(days=0),
        schema=[Field(name="avg_daily_trips", dtype=Int64)],
        online=True,
        source=src,
    )
    return store, driver, src, fv1, fv2, driver_df


def test_odfv_python_mode_does_not_receive_undeclared_source_columns():
    """Same as above but for python mode, where the UDF gets a dict (#6158)."""
    with tempfile.TemporaryDirectory() as data_dir:
        store, driver, src, fv1, fv2, driver_df = _two_fv_store(data_dir)

        @on_demand_feature_view(
            sources=[fv1],
            schema=[
                Field(name="saw_undeclared", dtype=Bool),
                Field(name="saw_declared", dtype=Bool),
            ],
            mode="python",
        )
        def guard_py(inputs: dict) -> dict:
            return {
                "saw_undeclared": ["avg_daily_trips" in inputs],
                "saw_declared": ["conv_rate" in inputs],
            }

        store.apply([driver, src, fv1, fv2, guard_py])
        store.write_to_online_store(feature_view_name="fv1", df=driver_df)
        store.write_to_online_store(feature_view_name="fv2", df=driver_df)

        response = store.get_online_features(
            entity_rows=[{"driver_id": 1001}],
            features=[
                "fv1:conv_rate",
                "fv2:avg_daily_trips",
                "guard_py:saw_undeclared",
                "guard_py:saw_declared",
            ],
        ).to_dict()

        assert response["saw_undeclared"] == [False]
        assert response["saw_declared"] == [True]


def test_odfv_does_not_see_other_requested_odfv_source_columns():
    """#6158: one ODFV's UDF should not see another ODFV's source column, even
    when that feature view is only in the response as the other ODFV's input."""
    with tempfile.TemporaryDirectory() as data_dir:
        store, driver, src, fv1, fv2, driver_df = _two_fv_store(data_dir)

        @on_demand_feature_view(
            sources=[fv1],
            schema=[Field(name="a_saw_fv2", dtype=Bool)],
            mode="pandas",
        )
        def odfv_a(inputs: pd.DataFrame) -> pd.DataFrame:
            out = pd.DataFrame()
            out["a_saw_fv2"] = [
                "avg_daily_trips" in inputs.columns for _ in range(len(inputs))
            ]
            return out

        @on_demand_feature_view(
            sources=[fv2],
            schema=[Field(name="b_out", dtype=Int64)],
            mode="pandas",
        )
        def odfv_b(inputs: pd.DataFrame) -> pd.DataFrame:
            out = pd.DataFrame()
            out["b_out"] = list(inputs["avg_daily_trips"])
            return out

        store.apply([driver, src, fv1, fv2, odfv_a, odfv_b])
        store.write_to_online_store(feature_view_name="fv1", df=driver_df)
        store.write_to_online_store(feature_view_name="fv2", df=driver_df)

        # ask for just the two ODFVs - fv2 is only here as odfv_b's input
        response = store.get_online_features(
            entity_rows=[{"driver_id": 1001}],
            features=["odfv_a:a_saw_fv2", "odfv_b:b_out"],
        ).to_dict()

        # odfv_a shouldn't see fv2's column; odfv_b still uses it fine
        assert response["a_saw_fv2"] == [False]
        assert response["b_out"] is not None


def test_odfv_udf_receives_aliased_declared_source_columns():
    """A declared source referenced under an alias (``with_name``) must still reach
    the UDF. The original feature view has the same values, so the isolation filter
    keeps its feature too, while an unrelated feature view stays hidden (#6158)."""
    with tempfile.TemporaryDirectory() as data_dir:
        store, driver, src, fv1, fv2, driver_df = _two_fv_store(data_dir)

        # ODFV declares fv1 *under an alias*; fv2 is requested but undeclared.
        aliased_source = fv1.with_name("aliased_fv1")
        assert aliased_source.projection.name == "fv1"
        assert aliased_source.projection.name_to_use() == "aliased_fv1"

        @on_demand_feature_view(
            sources=[aliased_source],
            schema=[
                Field(name="saw_declared", dtype=Bool),
                Field(name="saw_undeclared", dtype=Bool),
            ],
            mode="pandas",
        )
        def aliased_guard(inputs: pd.DataFrame) -> pd.DataFrame:
            out = pd.DataFrame()
            n = range(len(inputs))
            out["saw_declared"] = ["conv_rate" in inputs.columns for _ in n]
            out["saw_undeclared"] = ["avg_daily_trips" in inputs.columns for _ in n]
            return out

        store.apply([driver, src, fv1, fv2, aliased_guard])
        store.write_to_online_store(feature_view_name="fv1", df=driver_df)
        store.write_to_online_store(feature_view_name="fv2", df=driver_df)

        response = store.get_online_features(
            entity_rows=[{"driver_id": 1001}],
            features=[
                "fv1:conv_rate",
                "fv2:avg_daily_trips",
                "aliased_guard:saw_declared",
                "aliased_guard:saw_undeclared",
            ],
        ).to_dict()

        # the aliased-but-declared source must survive; the unrelated FV stays hidden
        assert response["saw_declared"] == [True]
        assert response["saw_undeclared"] == [False]


@pytest.mark.parametrize("mode", ["pandas", "python"])
def test_feature_service_serves_aliased_odfv_features(mode):
    """An ODFV added to a FeatureService under ``with_name`` must still be
    computed. Its feature refs use the alias, so the transform lookup has to be
    keyed by the alias too, not only by the ODFV's registered name."""
    with tempfile.TemporaryDirectory() as data_dir:
        store, driver, src, fv1, fv2, driver_df = _two_fv_store(data_dir)

        if mode == "pandas":

            @on_demand_feature_view(
                sources=[fv1],
                schema=[Field(name="conv_rate_x10", dtype=Float64)],
                mode="pandas",
            )
            def scaled(inputs: pd.DataFrame) -> pd.DataFrame:
                out = pd.DataFrame()
                out["conv_rate_x10"] = inputs["conv_rate"] * 10
                return out

        else:

            @on_demand_feature_view(
                sources=[fv1],
                schema=[Field(name="conv_rate_x10", dtype=Float64)],
                mode="python",
            )
            def scaled(inputs: dict) -> dict:
                return {"conv_rate_x10": [v * 10 for v in inputs["conv_rate"]]}

        service = FeatureService(
            name="aliased_service",
            features=[fv1, scaled.with_name("scaled_alias")],
        )
        store.apply([driver, src, fv1, scaled, service])
        store.write_to_online_store(feature_view_name="fv1", df=driver_df)

        response = store.get_online_features(
            entity_rows=[{"driver_id": 1001}],
            features=store.get_feature_service("aliased_service"),
        ).to_dict()
        assert response["conv_rate_x10"] == [
            pytest.approx(response["conv_rate"][0] * 10)
        ]

        if mode != "pandas":
            return
        response = store.get_online_features(
            entity_rows=[{"driver_id": 1001}],
            features=store.get_feature_service("aliased_service"),
            full_feature_names=True,
        ).to_dict()
        assert response["scaled_alias__conv_rate_x10"] == [
            pytest.approx(response["fv1__conv_rate"][0] * 10)
        ]


def _driver_stats_store(data_dir, project):
    store = FeatureStore(
        config=RepoConfig(
            project=project,
            registry=os.path.join(data_dir, "registry.db"),
            provider="local",
            entity_key_serialization_version=3,
            online_store=SqliteOnlineStoreConfig(
                path=os.path.join(data_dir, "online.db")
            ),
        )
    )
    end_date = datetime.now().replace(microsecond=0, second=0, minute=0)
    start_date = end_date - timedelta(days=15)
    driver_df = create_driver_hourly_stats_df([1001], start_date, end_date)
    path = os.path.join(data_dir, "driver_stats.parquet")
    driver_df.to_parquet(path=path, allow_truncated_timestamps=True)
    driver = Entity(name="driver", join_keys=["driver_id"])
    source = FileSource(
        name="driver_hourly_stats_source",
        path=path,
        timestamp_field="event_timestamp",
        created_timestamp_column="created",
    )
    driver_stats = FeatureView(
        name="driver_stats",
        entities=[driver],
        ttl=timedelta(days=0),
        schema=[Field(name="avg_daily_trips", dtype=Int64)],
        online=True,
        source=source,
    )
    return store, [driver, source, driver_stats], driver_df


def test_pandas_odfv_sees_none_for_feature_missing_for_every_entity():
    """A pandas UDF must see None, not NaN, when no requested entity has the feature."""
    with tempfile.TemporaryDirectory() as data_dir:
        store, objects, driver_df = _driver_stats_store(
            data_dir, "test_odfv_all_missing_input"
        )
        driver_stats = objects[-1]

        @on_demand_feature_view(
            sources=[driver_stats],
            schema=[Field(name="is_new_driver", dtype=Bool)],
            mode="pandas",
        )
        def new_driver_view(inputs: pd.DataFrame) -> pd.DataFrame:
            out = pd.DataFrame()
            out["is_new_driver"] = inputs["avg_daily_trips"].map(lambda v: v is None)
            return out

        store.apply([*objects, new_driver_view])
        store.write_to_online_store(feature_view_name="driver_stats", df=driver_df)

        response = store.get_online_features(
            entity_rows=[{"driver_id": 9999}],
            features=["driver_stats:avg_daily_trips", "new_driver_view:is_new_driver"],
        )

        assert response.to_dict()["is_new_driver"] == [True]
        assert response.to_arrow().schema.field("avg_daily_trips").type == pa.int64()


def test_odfv_output_reusing_a_source_feature_name_does_not_take_its_type():
    """An all-missing string output named like its integer source must not become int64."""
    with tempfile.TemporaryDirectory() as data_dir:
        store, objects, driver_df = _driver_stats_store(
            data_dir, "test_odfv_output_reuses_source_name"
        )
        driver_stats = objects[-1]

        @on_demand_feature_view(
            sources=[driver_stats],
            schema=[Field(name="avg_daily_trips", dtype=String)],
            mode="pandas",
        )
        def trips_label_view(inputs: pd.DataFrame) -> pd.DataFrame:
            out = pd.DataFrame()
            out["avg_daily_trips"] = inputs["avg_daily_trips"].map(
                lambda v: None if v is None else f"{v} trips"
            )
            return out

        store.apply([*objects, trips_label_view])
        store.write_to_online_store(feature_view_name="driver_stats", df=driver_df)

        found = store.get_online_features(
            entity_rows=[{"driver_id": 1001}],
            features=["trips_label_view:avg_daily_trips"],
        )
        missing = store.get_online_features(
            entity_rows=[{"driver_id": 9999}],
            features=["trips_label_view:avg_daily_trips"],
        )

        assert found.to_arrow().schema.field("avg_daily_trips").type == pa.string()
        assert missing.to_dict()["avg_daily_trips"] == [None]
        assert missing.to_arrow().schema.field("avg_daily_trips").type == pa.null()


@pytest.fixture(params=["pandas", "python"])
def aliased_source_store(request, tmp_path):
    """A store with ODFVs that read driver_stats under an alias."""
    mode = request.param
    store = FeatureStore(
        config=RepoConfig(
            project="test_odfv_aliased_source",
            registry=str(tmp_path / "registry.db"),
            provider="local",
            entity_key_serialization_version=3,
            online_store=SqliteOnlineStoreConfig(path=str(tmp_path / "online.db")),
        )
    )
    now = datetime.now().replace(microsecond=0)
    df = pd.DataFrame(
        {
            "driver_id": [1, 2],
            "trips": [10, 20],
            "rides": [1, 2],
            "event_timestamp": [now, now],
        }
    )
    path = str(tmp_path / "driver_stats.parquet")
    df.to_parquet(path, allow_truncated_timestamps=True)

    driver = Entity(name="driver", join_keys=["driver_id"])
    driver_stats = FeatureView(
        name="driver_stats",
        entities=[driver],
        ttl=timedelta(days=0),
        schema=[Field(name="trips", dtype=Int64), Field(name="rides", dtype=Int64)],
        source=FileSource(path=path, timestamp_field="event_timestamp"),
    )

    def add_odfv(name, source):
        def double_trips(inputs):
            if mode == "python":
                return {"double_trips": [trips * 2 for trips in inputs["trips"]]}
            return pd.DataFrame({"double_trips": inputs["trips"] * 2})

        double_trips.__name__ = name
        return on_demand_feature_view(
            sources=[source],
            schema=[Field(name="double_trips", dtype=Int64)],
            mode=mode,
        )(double_trips)

    backup_stats = driver_stats.with_name("backup_stats")
    views = [
        add_odfv("backup_view", backup_stats[["trips"]]),
        add_odfv(
            "other_driver_view",
            driver_stats.with_name("other_stats").with_join_key_map(
                {"driver_id": "other_driver_id"}
            )[["trips"]],
        ),
    ]
    store.apply([driver, driver_stats, *views])
    store.write_to_online_store(feature_view_name="driver_stats", df=df)
    return store


@pytest.mark.parametrize("full_feature_names", [False, True])
def test_odfv_with_aliased_source(aliased_source_store, full_feature_names):
    store = aliased_source_store
    name = "backup_view__double_trips" if full_feature_names else "double_trips"

    online = store.get_online_features(
        features=["backup_view:double_trips"],
        entity_rows=[{"driver_id": 1}, {"driver_id": 2}],
        full_feature_names=full_feature_names,
    ).to_dict()
    assert online == {"driver_id": [1, 2], name: [20, 40]}

    historical = store.get_historical_features(
        entity_df=pd.DataFrame(
            {"driver_id": [1, 2], "event_timestamp": [datetime.now()] * 2}
        ),
        features=["backup_view:double_trips"],
        full_feature_names=full_feature_names,
    ).to_df()
    assert historical.sort_values("driver_id")[name].tolist() == [20, 40]


@pytest.mark.parametrize("full_feature_names", [False, True])
def test_odfv_with_aliased_source_uses_its_own_join_key(
    aliased_source_store, full_feature_names
):
    """The original feature view is requested too, for another entity."""
    store = aliased_source_store
    features = ["other_driver_view:double_trips", "driver_stats:rides"]
    odfv_name = (
        "other_driver_view__double_trips" if full_feature_names else "double_trips"
    )
    fv_name = "driver_stats__rides" if full_feature_names else "rides"

    online = store.get_online_features(
        features=features,
        entity_rows=[{"driver_id": 1, "other_driver_id": 2}],
        full_feature_names=full_feature_names,
    ).to_dict()
    assert online[odfv_name] == [40]
    assert online[fv_name] == [1]

    historical = store.get_historical_features(
        entity_df=pd.DataFrame(
            {
                "driver_id": [1],
                "other_driver_id": [2],
                "event_timestamp": [datetime.now()],
            }
        ),
        features=features,
        full_feature_names=full_feature_names,
    ).to_df()
    assert historical[odfv_name].tolist() == [40]
    assert historical[fv_name].tolist() == [1]


def test_odfv_with_aliased_source_and_same_feature_requested(aliased_source_store):
    """Without other join keys, the original feature view has the same values."""
    online = aliased_source_store.get_online_features(
        features=["backup_view:double_trips", "driver_stats:trips"],
        entity_rows=[{"driver_id": 1}],
    ).to_dict()
    assert online == {"driver_id": [1], "trips": [10], "double_trips": [20]}


@pytest.fixture(params=["pandas", "python"])
def versioned_source_store(request, tmp_path):
    """A store with two versions of driver_stats, and ODFVs that read version 0."""
    mode = request.param
    store = FeatureStore(
        config=RepoConfig(
            project="test_odfv_versioned_source",
            registry=RegistryConfig(
                path=str(tmp_path / "registry.db"),
                enable_online_feature_view_versioning=True,
            ),
            provider="local",
            entity_key_serialization_version=3,
            online_store=SqliteOnlineStoreConfig(path=str(tmp_path / "online.db")),
        )
    )
    driver = Entity(name="driver", join_keys=["driver_id"])
    # The versions have different values: 1 and 2 in version 0, 10 and 20 in version 1
    for factor, columns in [(1, ["trips", "rides"]), (10, ["trips", "rides", "km"])]:
        df = pd.DataFrame({"driver_id": [1], "event_timestamp": [datetime.now()]})
        for i, column in enumerate(columns, start=1):
            df[column] = i * factor
        path = str(tmp_path / f"driver_stats_{factor}.parquet")
        df.to_parquet(path, allow_truncated_timestamps=True)
        driver_stats = FeatureView(
            name="driver_stats",
            entities=[driver],
            ttl=timedelta(days=0),
            schema=[Field(name=column, dtype=Int64) for column in columns],
            source=FileSource(path=path, timestamp_field="event_timestamp"),
        )
        store.apply([driver, driver_stats])
        store.write_to_online_store(feature_view_name="driver_stats", df=df)

    def add_odfv(name, source):
        source.projection.version_tag = 0

        def double_trips(inputs):
            if mode == "python":
                return {"double_trips": [trips * 2 for trips in inputs["trips"]]}
            return pd.DataFrame({"double_trips": inputs["trips"] * 2})

        double_trips.__name__ = name
        return on_demand_feature_view(
            sources=[source],
            schema=[Field(name="double_trips", dtype=Int64)],
            mode=mode,
        )(double_trips)

    store.apply(
        [
            add_odfv("pinned_view", driver_stats[["trips"]]),
            add_odfv("aliased_view", driver_stats.with_name("old_stats")[["trips"]]),
        ]
    )
    return store


@pytest.mark.parametrize("full_feature_names", [False, True])
@pytest.mark.parametrize("odfv_name", ["pinned_view", "aliased_view"])
def test_odfv_with_versioned_source_and_same_version_requested(
    versioned_source_store, odfv_name, full_feature_names
):
    """The declared input stays available if the caller requests it as well."""
    online = versioned_source_store.get_online_features(
        features=[f"{odfv_name}:double_trips", "driver_stats@v0:trips"],
        entity_rows=[{"driver_id": 1}],
        full_feature_names=full_feature_names,
    ).to_dict()
    if full_feature_names:
        assert online == {
            "driver_id": [1],
            "driver_stats@v0__trips": [1],
            f"{odfv_name}__double_trips": [2],
        }
    else:
        assert online == {"driver_id": [1], "trips": [1], "double_trips": [2]}


@pytest.mark.parametrize("feature_ref", ["driver_stats:rides", "driver_stats@v1:rides"])
def test_odfv_with_versioned_source_and_other_version_requested(
    versioned_source_store, feature_ref
):
    online = versioned_source_store.get_online_features(
        features=["pinned_view:double_trips", feature_ref],
        entity_rows=[{"driver_id": 1}],
    ).to_dict()
    assert online == {"driver_id": [1], "rides": [20], "double_trips": [2]}
