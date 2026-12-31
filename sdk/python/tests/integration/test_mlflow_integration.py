# Copyright 2026 The Feast Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import json
import os
from datetime import datetime, timedelta

import numpy as np
import pandas as pd
import pytest

from feast import Entity, FeatureService, FeatureStore, FeatureView, Field, FileSource
from feast.infra.online_stores.sqlite import SqliteOnlineStoreConfig
from feast.repo_config import RepoConfig
from feast.types import Float32, Int64

mlflow = pytest.importorskip("mlflow", reason="mlflow is not installed")
from mlflow.tracking import MlflowClient  # noqa: E402

import feast.mlflow  # noqa: E402
from feast.mlflow_integration import (  # noqa: E402
    FeastMlflowEntityDfError,
    FeastMlflowModelResolutionError,
    MlflowConfig,
)
from feast.mlflow_integration.config import (  # noqa: E402
    MLFLOW_TAG_TRUNCATION_LIMIT,
    MLFLOW_TAG_TRUNCATION_SLICE,
    resolve_tracking_uri,
)

# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def _isolate_mlflow_globals():
    """Reset module-level mlflow caching between tests."""
    feast.mlflow._client = None
    feast.mlflow._registered_store = None
    yield


@pytest.fixture()
def tracking_uri(tmp_path):
    uri = f"sqlite:///{tmp_path}/mlflow.db"
    mlflow.set_tracking_uri(uri)
    mlflow.set_experiment("test_mlflow")
    yield uri
    mlflow.set_tracking_uri("")


@pytest.fixture()
def driver_parquet(tmp_path):
    data_dir = tmp_path / "data"
    data_dir.mkdir()

    end = datetime.now().replace(microsecond=0, second=0, minute=0)
    start = end - timedelta(days=7)
    timestamps = pd.date_range(start, end, freq="h")
    driver_ids = [1001, 1002, 1003]

    np.random.seed(42)
    rows = [
        {
            "driver_id": did,
            "event_timestamp": ts,
            "created": ts,
            "conv_rate": float(np.random.uniform(0, 1)),
            "acc_rate": float(np.random.uniform(0, 1)),
            "avg_daily_trips": int(np.random.randint(1, 100)),
        }
        for ts in timestamps
        for did in driver_ids
    ]
    df = pd.DataFrame(rows)
    path = str(data_dir / "driver_stats.parquet")
    df.to_parquet(path)
    return tmp_path, path


@pytest.fixture()
def feast_objects(driver_parquet):
    _, parquet_path = driver_parquet

    driver = Entity(name="driver", join_keys=["driver_id"])
    source = FileSource(
        name="driver_stats_source",
        path=parquet_path,
        timestamp_field="event_timestamp",
        created_timestamp_column="created",
    )
    fv = FeatureView(
        name="driver_hourly_stats",
        entities=[driver],
        ttl=timedelta(days=7),
        schema=[
            Field(name="conv_rate", dtype=Float32),
            Field(name="acc_rate", dtype=Float32),
            Field(name="avg_daily_trips", dtype=Int64),
        ],
        online=True,
        source=source,
    )
    fs = FeatureService(name="driver_activity_v1", features=[fv])
    return driver, source, fv, fs


def _make_store(
    tmp_path,
    tracking_uri,
    *,
    enabled=True,
    auto_log=True,
    auto_log_entity_df=True,
    entity_df_max_rows=100_000,
):
    data_dir = tmp_path / "data"
    data_dir.mkdir(exist_ok=True)

    config = RepoConfig(
        project="test_mlflow",
        provider="local",
        registry=str(data_dir / "registry.db"),
        online_store=SqliteOnlineStoreConfig(path=str(data_dir / "online.db")),
        entity_key_serialization_version=3,
        mlflow=MlflowConfig(
            enabled=enabled,
            tracking_uri=tracking_uri,
            auto_log=auto_log,
            auto_log_entity_df=auto_log_entity_df,
            entity_df_max_rows=entity_df_max_rows,
        ),
    )
    return FeatureStore(config=config)


@pytest.fixture()
def store_enabled(driver_parquet, tracking_uri, feast_objects):
    tmp_path, _ = driver_parquet
    store = _make_store(tmp_path, tracking_uri)
    store.apply(list(feast_objects))
    store.materialize(
        start_date=datetime.now() - timedelta(days=7),
        end_date=datetime.now(),
    )
    return store


@pytest.fixture()
def entity_df():
    np.random.seed(42)
    n = 50
    return pd.DataFrame(
        {
            "driver_id": np.random.choice([1001, 1002, 1003], n),
            "event_timestamp": [
                datetime.now() - timedelta(hours=i % 48) for i in range(n)
            ],
            "label": np.random.randint(0, 2, n),
        }
    )


class TestMlflowConfig:
    @pytest.mark.integration
    def test_defaults(self):
        cfg = MlflowConfig()
        assert cfg.enabled is False
        assert cfg.auto_log is True
        assert cfg.auto_log_entity_df is False
        assert cfg.entity_df_max_rows == 100_000
        assert cfg.tracking_uri is None

    @pytest.mark.integration
    def test_get_tracking_uri_explicit(self):
        cfg = MlflowConfig(tracking_uri="http://example.com:5000")
        assert cfg.get_tracking_uri() == "http://example.com:5000"

    @pytest.mark.integration
    def test_get_tracking_uri_env_fallback(self, monkeypatch):
        monkeypatch.setenv("MLFLOW_TRACKING_URI", "http://env-uri:5000")
        cfg = MlflowConfig()
        assert cfg.get_tracking_uri() == "http://env-uri:5000"

    @pytest.mark.integration
    def test_get_tracking_uri_none_when_unset(self, monkeypatch):
        monkeypatch.delenv("MLFLOW_TRACKING_URI", raising=False)
        cfg = MlflowConfig()
        assert cfg.get_tracking_uri() is None

    @pytest.mark.integration
    def test_resolve_tracking_uri_priority(self, monkeypatch):
        monkeypatch.setenv("MLFLOW_TRACKING_URI", "http://env:5000")
        assert resolve_tracking_uri("http://explicit:5000") == "http://explicit:5000"
        assert resolve_tracking_uri(None) == "http://env:5000"
        monkeypatch.delenv("MLFLOW_TRACKING_URI")
        assert resolve_tracking_uri(None) is None


class TestLogFeatureRetrieval:
    @pytest.mark.integration
    def test_logs_all_tags_and_metric(self, store_enabled, tracking_uri):
        client = MlflowClient(tracking_uri=tracking_uri)
        refs = [
            "driver_hourly_stats:conv_rate",
            "driver_hourly_stats:acc_rate",
            "transformed:conv_rate_plus_val1",
        ]

        with mlflow.start_run(run_name="test_tags") as run:
            result = store_enabled.mlflow.log_feature_retrieval(
                feature_refs=refs,
                entity_count=200,
                duration_seconds=0.1234,
                retrieval_type="historical",
                feature_service_name="driver_activity_v1",
            )

        assert result is True
        data = client.get_run(run.info.run_id)
        tags = data.data.tags

        assert tags["feast.project"] == "test_mlflow"
        assert tags["feast.retrieval_type"] == "historical"
        assert tags["feast.feature_service"] == "driver_activity_v1"
        assert tags["feast.entity_count"] == "200"
        assert tags["feast.feature_count"] == "3"
        assert "driver_hourly_stats" in tags["feast.feature_views"]
        assert "transformed" in tags["feast.feature_views"]
        assert "driver_hourly_stats:conv_rate" in tags["feast.feature_refs"]
        assert data.data.metrics["feast.job_submission_sec"] == 0.1234

    @pytest.mark.integration
    def test_noop_without_active_run(self, store_enabled, tracking_uri):
        result = store_enabled.mlflow.log_feature_retrieval(
            feature_refs=["fv:feat"],
            entity_count=1,
            duration_seconds=0.01,
        )
        assert result is False

    @pytest.mark.integration
    def test_feature_views_sorted_and_deduped(self, store_enabled, tracking_uri):
        client = MlflowClient(tracking_uri=tracking_uri)
        refs = ["z_view:f1", "a_view:f2", "z_view:f3", "a_view:f4"]

        with mlflow.start_run() as run:
            store_enabled.mlflow.log_feature_retrieval(
                feature_refs=refs,
                entity_count=1,
                duration_seconds=0.01,
            )

        tags = client.get_run(run.info.run_id).data.tags
        assert tags["feast.feature_views"] == "a_view,z_view"

    @pytest.mark.integration
    def test_truncation_for_long_refs(self, store_enabled, tracking_uri):
        client = MlflowClient(tracking_uri=tracking_uri)
        refs = [f"fv:feature_{i:04d}" for i in range(500)]

        with mlflow.start_run() as run:
            store_enabled.mlflow.log_feature_retrieval(
                feature_refs=refs,
                entity_count=1,
                duration_seconds=0.01,
            )

        tags = client.get_run(run.info.run_id).data.tags
        assert len(tags["feast.feature_refs"]) <= MLFLOW_TAG_TRUNCATION_LIMIT
        assert tags["feast.feature_refs"].endswith("...")

    @pytest.mark.integration
    def test_no_feature_service_tag_when_none(self, store_enabled, tracking_uri):
        client = MlflowClient(tracking_uri=tracking_uri)

        with mlflow.start_run() as run:
            store_enabled.mlflow.log_feature_retrieval(
                feature_refs=["fv:f1"],
                entity_count=1,
                duration_seconds=0.01,
                feature_service=None,
                feature_service_name=None,
            )

        tags = client.get_run(run.info.run_id).data.tags
        assert "feast.feature_service" not in tags


class TestLogTrainingDataset:
    @pytest.mark.integration
    def test_logs_dataset_input(self, store_enabled, tracking_uri):
        client = MlflowClient(tracking_uri=tracking_uri)
        df = pd.DataFrame({"a": [1, 2], "b": [3, 4]})

        with mlflow.start_run() as run:
            result = store_enabled.mlflow.log_training_dataset(
                df, dataset_name="test_ds"
            )

        assert result is True
        run_data = client.get_run(run.info.run_id)
        assert len(run_data.inputs.dataset_inputs) > 0
        assert run_data.inputs.dataset_inputs[0].dataset.name == "test_ds"

    @pytest.mark.integration
    def test_noop_without_active_run(self, store_enabled, tracking_uri):
        df = pd.DataFrame({"a": [1]})
        assert store_enabled.mlflow.log_training_dataset(df) is False


class TestHistoricalAutoLog:
    @pytest.mark.integration
    def test_tags_logged_via_feature_service(
        self, store_enabled, entity_df, tracking_uri
    ):
        client = MlflowClient(tracking_uri=tracking_uri)

        with mlflow.start_run(run_name="hist_fs") as run:
            store_enabled.get_historical_features(
                features=store_enabled.get_feature_service("driver_activity_v1"),
                entity_df=entity_df,
            ).to_df()

        data = client.get_run(run.info.run_id)
        tags = data.data.tags

        assert tags["feast.project"] == "test_mlflow"
        assert tags["feast.retrieval_type"] == "historical"
        assert tags["feast.feature_service"] == "driver_activity_v1"
        assert "driver_hourly_stats" in tags["feast.feature_views"]
        assert tags["feast.entity_count"] == str(len(entity_df))
        assert int(tags["feast.feature_count"]) >= 3
        assert data.data.metrics["feast.job_submission_sec"] >= 0

    @pytest.mark.integration
    def test_tags_logged_via_feature_refs(self, store_enabled, entity_df, tracking_uri):
        client = MlflowClient(tracking_uri=tracking_uri)

        with mlflow.start_run(run_name="hist_refs") as run:
            store_enabled.get_historical_features(
                features=[
                    "driver_hourly_stats:conv_rate",
                    "driver_hourly_stats:acc_rate",
                ],
                entity_df=entity_df,
            ).to_df()

        tags = client.get_run(run.info.run_id).data.tags
        assert tags["feast.retrieval_type"] == "historical"
        assert tags["feast.feature_count"] == "2"
        assert "driver_hourly_stats:conv_rate" in tags["feast.feature_refs"]

    @pytest.mark.integration
    def test_entity_df_artifact_uploaded(self, store_enabled, entity_df, tracking_uri):
        client = MlflowClient(tracking_uri=tracking_uri)

        with mlflow.start_run(run_name="hist_artifact") as run:
            store_enabled.get_historical_features(
                features=store_enabled.get_feature_service("driver_activity_v1"),
                entity_df=entity_df,
            ).to_df()

        artifacts = [a.path for a in client.list_artifacts(run.info.run_id)]
        assert "entity_df.parquet" in artifacts

        tags = client.get_run(run.info.run_id).data.tags
        assert tags["feast.entity_df_rows"] == str(len(entity_df))
        assert "driver_id" in tags["feast.entity_df_columns"]
        assert "event_timestamp" in tags["feast.entity_df_columns"]
        assert tags["feast.entity_df_type"] == "dataframe"

    @pytest.mark.integration
    def test_entity_df_skipped_when_exceeds_max_rows(
        self, driver_parquet, tracking_uri, feast_objects
    ):
        tmp_path, _ = driver_parquet
        store = _make_store(tmp_path, tracking_uri, entity_df_max_rows=5)
        store.apply(list(feast_objects))

        client = MlflowClient(tracking_uri=tracking_uri)
        entity_df = pd.DataFrame(
            {
                "driver_id": [1001] * 10,
                "event_timestamp": [
                    datetime.now() - timedelta(hours=i) for i in range(10)
                ],
            }
        )

        with mlflow.start_run(run_name="hist_skip") as run:
            store.get_historical_features(
                features=store.get_feature_service("driver_activity_v1"),
                entity_df=entity_df,
            ).to_df()

        artifacts = [a.path for a in client.list_artifacts(run.info.run_id)]
        assert "entity_df.parquet" not in artifacts
        tags = client.get_run(run.info.run_id).data.tags
        assert tags["feast.entity_df_rows"] == "10"

    @pytest.mark.integration
    def test_no_tags_without_active_run(self, store_enabled, entity_df):
        result = store_enabled.get_historical_features(
            features=store_enabled.get_feature_service("driver_activity_v1"),
            entity_df=entity_df,
        ).to_df()
        assert len(result) == len(entity_df)


class TestOnlineAutoLog:
    @pytest.mark.integration
    def test_tags_logged_for_online_retrieval(self, store_enabled, tracking_uri):
        client = MlflowClient(tracking_uri=tracking_uri)

        with mlflow.start_run(run_name="online") as run:
            store_enabled.get_online_features(
                features=store_enabled.get_feature_service("driver_activity_v1"),
                entity_rows=[{"driver_id": 1001}, {"driver_id": 1002}],
            )

        data = client.get_run(run.info.run_id)
        tags = data.data.tags

        assert tags["feast.retrieval_type"] == "online"
        assert tags["feast.feature_service"] == "driver_activity_v1"
        assert tags["feast.entity_count"] == "2"
        assert int(tags["feast.feature_count"]) >= 3
        assert data.data.metrics["feast.job_submission_sec"] >= 0

    @pytest.mark.integration
    def test_entity_count_for_list_input(self, store_enabled, tracking_uri):
        client = MlflowClient(tracking_uri=tracking_uri)

        with mlflow.start_run(run_name="online_list") as run:
            store_enabled.get_online_features(
                features=["driver_hourly_stats:conv_rate"],
                entity_rows=[
                    {"driver_id": 1001},
                    {"driver_id": 1002},
                    {"driver_id": 1003},
                ],
            )

        tags = client.get_run(run.info.run_id).data.tags
        assert tags["feast.entity_count"] == "3"


class TestDisabledIntegration:
    @pytest.mark.integration
    def test_disabled_does_not_log(
        self, driver_parquet, tracking_uri, feast_objects, entity_df
    ):
        tmp_path, _ = driver_parquet
        store = _make_store(tmp_path, tracking_uri, enabled=False)
        store.apply(list(feast_objects))

        client = MlflowClient(tracking_uri=tracking_uri)
        with mlflow.start_run(run_name="disabled") as run:
            store.get_historical_features(
                features=store.get_feature_service("driver_activity_v1"),
                entity_df=entity_df,
            ).to_df()

        tags = client.get_run(run.info.run_id).data.tags
        assert "feast.project" not in tags
        assert "feast.feature_service" not in tags

    @pytest.mark.integration
    def test_auto_log_false_does_not_log(
        self, driver_parquet, tracking_uri, feast_objects, entity_df
    ):
        tmp_path, _ = driver_parquet
        store = _make_store(tmp_path, tracking_uri, enabled=True, auto_log=False)
        store.apply(list(feast_objects))

        client = MlflowClient(tracking_uri=tracking_uri)
        with mlflow.start_run(run_name="no_auto_log") as run:
            store.get_historical_features(
                features=store.get_feature_service("driver_activity_v1"),
                entity_df=entity_df,
            ).to_df()

        tags = client.get_run(run.info.run_id).data.tags
        assert "feast.project" not in tags

    @pytest.mark.integration
    def test_auto_log_entity_df_false_skips_artifact(
        self, driver_parquet, tracking_uri, feast_objects, entity_df
    ):
        tmp_path, _ = driver_parquet
        store = _make_store(tmp_path, tracking_uri, auto_log_entity_df=False)
        store.apply(list(feast_objects))

        client = MlflowClient(tracking_uri=tracking_uri)
        with mlflow.start_run(run_name="no_entity_df") as run:
            store.get_historical_features(
                features=store.get_feature_service("driver_activity_v1"),
                entity_df=entity_df,
            ).to_df()

        run_data = client.get_run(run.info.run_id).data
        artifacts = [a.path for a in client.list_artifacts(run.info.run_id)]
        assert "entity_df.parquet" not in artifacts

        assert "feast.entity_df_rows" in run_data.tags
        assert run_data.tags["feast.entity_df_type"] == "dataframe"
        assert run_data.tags["feast.feature_service"] == "driver_activity_v1"


class TestEntityDfBuilder:
    @pytest.mark.integration
    def test_roundtrip_parquet(self, store_enabled, entity_df, tracking_uri):
        with mlflow.start_run(run_name="roundtrip") as run:
            store_enabled.get_historical_features(
                features=store_enabled.get_feature_service("driver_activity_v1"),
                entity_df=entity_df,
            ).to_df()

        recovered = store_enabled.mlflow.get_training_entity_df(
            run_id=run.info.run_id,
        )

        assert recovered.shape == entity_df.shape
        assert set(recovered.columns) == set(entity_df.columns)
        assert "event_timestamp" in recovered.columns

    @pytest.mark.integration
    def test_max_rows_limits_output(self, store_enabled, entity_df, tracking_uri):
        with mlflow.start_run(run_name="max_rows") as run:
            store_enabled.get_historical_features(
                features=store_enabled.get_feature_service("driver_activity_v1"),
                entity_df=entity_df,
            ).to_df()

        recovered = store_enabled.mlflow.get_training_entity_df(
            run_id=run.info.run_id,
            max_rows=5,
        )
        assert len(recovered) == 5

    @pytest.mark.integration
    def test_missing_artifact_raises(self, store_enabled, tracking_uri):
        with mlflow.start_run(run_name="empty") as run:
            mlflow.log_param("dummy", "value")

        with pytest.raises(FeastMlflowEntityDfError, match="No entity data found"):
            store_enabled.mlflow.get_training_entity_df(
                run_id=run.info.run_id,
            )

    @pytest.mark.integration
    def test_nonexistent_run_raises(self, store_enabled, tracking_uri):
        with pytest.raises(FeastMlflowEntityDfError, match="not found"):
            store_enabled.mlflow.get_training_entity_df(
                run_id="0000000000000000deadbeef00000000",
            )

    @pytest.mark.integration
    def test_missing_timestamp_column_raises(self, store_enabled, tracking_uri):
        df = pd.DataFrame({"driver_id": [1001], "value": [0.5]})
        with mlflow.start_run(run_name="bad_cols") as run:
            import tempfile

            with tempfile.TemporaryDirectory() as tmp_dir:
                path = os.path.join(tmp_dir, "entity_df.parquet")
                df.to_parquet(path, index=False)
                mlflow.log_artifact(path)

        with pytest.raises(
            FeastMlflowEntityDfError, match="missing required timestamp"
        ):
            store_enabled.mlflow.get_training_entity_df(
                run_id=run.info.run_id,
            )

    @pytest.mark.integration
    def test_custom_timestamp_column(self, store_enabled, tracking_uri):
        df = pd.DataFrame(
            {
                "driver_id": [1001],
                "ts": [datetime.now()],
            }
        )
        with mlflow.start_run(run_name="custom_ts") as run:
            import tempfile

            with tempfile.TemporaryDirectory() as tmp_dir:
                path = os.path.join(tmp_dir, "entity_df.parquet")
                df.to_parquet(path, index=False)
                mlflow.log_artifact(path)

        recovered = store_enabled.mlflow.get_training_entity_df(
            run_id=run.info.run_id,
            timestamp_column="ts",
        )
        assert len(recovered) == 1
        assert "ts" in recovered.columns


class TestModelResolver:
    def _train_and_register(self, store, entity_df, tracking_uri, model_name):
        """Train inside an mlflow run, log a model, register it."""
        from sklearn.linear_model import LogisticRegression

        with mlflow.start_run(run_name=f"train_{model_name}") as run:
            store.get_historical_features(
                features=store.get_feature_service("driver_activity_v1"),
                entity_df=entity_df,
            ).to_df()

            model = LogisticRegression()
            model.fit([[0, 0], [1, 1]], [0, 1])
            mlflow.sklearn.log_model(model, "model")

        mlflow.register_model(f"runs:/{run.info.run_id}/model", model_name)
        return run.info.run_id

    @pytest.mark.integration
    def test_resolve_from_run_tags(self, store_enabled, entity_df, tracking_uri):
        self._train_and_register(
            store_enabled, entity_df, tracking_uri, "test_resolve_run_tags"
        )

        fs_name = store_enabled.mlflow.resolve_features(
            model_uri="models:/test_resolve_run_tags/1",
        )
        assert fs_name == "driver_activity_v1"

    @pytest.mark.integration
    def test_resolve_from_model_version_tag(
        self, store_enabled, entity_df, tracking_uri, feast_objects
    ):
        self._train_and_register(
            store_enabled, entity_df, tracking_uri, "test_resolve_mv_tag"
        )

        _, _, fv, _ = feast_objects
        override_fs = FeatureService(name="overridden_service", features=[fv])
        store_enabled.apply([override_fs])

        client = MlflowClient(tracking_uri=tracking_uri)
        client.set_model_version_tag(
            "test_resolve_mv_tag", "1", "feast.feature_service", "overridden_service"
        )

        fs_name = store_enabled.mlflow.resolve_features(
            model_uri="models:/test_resolve_mv_tag/1",
        )
        assert fs_name == "overridden_service"

    @pytest.mark.integration
    def test_model_version_tag_takes_priority_over_run_tag(
        self, store_enabled, entity_df, tracking_uri, feast_objects
    ):
        self._train_and_register(
            store_enabled, entity_df, tracking_uri, "test_priority"
        )

        _, _, fv, _ = feast_objects
        override_fs = FeatureService(name="explicit_override", features=[fv])
        store_enabled.apply([override_fs])

        client = MlflowClient(tracking_uri=tracking_uri)
        client.set_model_version_tag(
            "test_priority", "1", "feast.feature_service", "explicit_override"
        )

        fs_name = store_enabled.mlflow.resolve_features(
            model_uri="models:/test_priority/1",
        )
        assert fs_name == "explicit_override"

    @pytest.mark.integration
    def test_validates_feature_service_exists(
        self, store_enabled, entity_df, tracking_uri
    ):
        self._train_and_register(
            store_enabled, entity_df, tracking_uri, "test_validate_exists"
        )

        client = MlflowClient(tracking_uri=tracking_uri)
        client.set_model_version_tag(
            "test_validate_exists",
            "1",
            "feast.feature_service",
            "nonexistent_service",
        )

        with pytest.raises(
            FeastMlflowModelResolutionError, match="not found in the Feast registry"
        ):
            store_enabled.mlflow.resolve_features(
                model_uri="models:/test_validate_exists/1",
            )

    @pytest.mark.integration
    def test_invalid_uri_raises(self, store_enabled, tracking_uri):
        with pytest.raises(FeastMlflowModelResolutionError, match="Invalid model_uri"):
            store_enabled.mlflow.resolve_features(
                model_uri="not-a-valid-uri",
            )

    @pytest.mark.integration
    def test_nonexistent_model_raises(self, store_enabled, tracking_uri):
        with pytest.raises(FeastMlflowModelResolutionError, match="Could not resolve"):
            store_enabled.mlflow.resolve_features(
                model_uri="models:/does_not_exist/1",
            )

    @pytest.mark.integration
    def test_no_feast_tag_anywhere_raises(self, store_enabled, tracking_uri):
        from sklearn.linear_model import LogisticRegression

        mlflow.set_experiment("test_mlflow")
        with mlflow.start_run(run_name="no_feast_tags") as run:
            model = LogisticRegression()
            model.fit([[0], [1]], [0, 1])
            mlflow.sklearn.log_model(model, "model")

        mlflow.register_model(f"runs:/{run.info.run_id}/model", "test_no_feast_tag")

        with pytest.raises(
            FeastMlflowModelResolutionError,
            match="Could not determine feature service",
        ):
            store_enabled.mlflow.resolve_features(
                model_uri="models:/test_no_feast_tag/1",
            )

    @pytest.mark.integration
    def test_feature_mismatch_with_required_features_artifact(
        self, store_enabled, entity_df, tracking_uri
    ):
        from sklearn.linear_model import LogisticRegression

        with mlflow.start_run(run_name="mismatch") as run:
            store_enabled.get_historical_features(
                features=store_enabled.get_feature_service("driver_activity_v1"),
                entity_df=entity_df,
            ).to_df()

            model = LogisticRegression()
            model.fit([[0], [1]], [0, 1])
            mlflow.sklearn.log_model(model, "model")

            import tempfile

            with tempfile.TemporaryDirectory() as tmp_dir:
                path = os.path.join(tmp_dir, "feast_features.json")
                with open(path, "w") as f:
                    json.dump(["driver_hourly_stats:nonexistent_feature"], f)
                mlflow.log_artifact(path)

        mlflow.register_model(f"runs:/{run.info.run_id}/model", "test_mismatch")

        with pytest.raises(FeastMlflowModelResolutionError, match="Feature mismatch"):
            store_enabled.mlflow.resolve_features(
                model_uri="models:/test_mismatch/1",
            )


class TestEndToEnd:
    @pytest.mark.integration
    def test_full_lifecycle(self, store_enabled, entity_df, tracking_uri):
        from sklearn.linear_model import LogisticRegression

        with store_enabled.mlflow.start_run(run_name="e2e_train") as train_run:
            training_df = store_enabled.get_historical_features(
                features=store_enabled.get_feature_service("driver_activity_v1"),
                entity_df=entity_df,
            ).to_df()

            X = training_df[["conv_rate", "acc_rate", "avg_daily_trips"]].fillna(0)
            y = entity_df["label"].values[: len(X)]
            model = LogisticRegression().fit(X, y)
            store_enabled.mlflow.log_model(model, "model")

        store_enabled.mlflow.register_model(
            f"runs:/{train_run.info.run_id}/model", "e2e_model"
        )

        fs_name = store_enabled.mlflow.resolve_features(
            model_uri="models:/e2e_model/1",
        )
        assert fs_name == "driver_activity_v1"

        with store_enabled.mlflow.start_run(run_name="e2e_serve") as serve_run:
            store_enabled.get_online_features(
                features=store_enabled.get_feature_service(fs_name),
                entity_rows=[{"driver_id": 1001}],
            )

        serve_tags = (
            MlflowClient(tracking_uri=tracking_uri)
            .get_run(serve_run.info.run_id)
            .data.tags
        )
        assert serve_tags["feast.retrieval_type"] == "online"
        assert serve_tags["feast.feature_service"] == "driver_activity_v1"

        recovered_df = store_enabled.mlflow.get_training_entity_df(
            run_id=train_run.info.run_id,
        )
        assert recovered_df.shape == entity_df.shape

        with store_enabled.mlflow.start_run(run_name="e2e_reproduce") as repro_run:
            store_enabled.get_historical_features(
                features=store_enabled.get_feature_service(fs_name),
                entity_df=recovered_df,
            ).to_df()

        repro_tags = (
            MlflowClient(tracking_uri=tracking_uri)
            .get_run(repro_run.info.run_id)
            .data.tags
        )
        assert repro_tags["feast.feature_service"] == "driver_activity_v1"
        assert repro_tags["feast.entity_count"] == str(len(entity_df))


class TestLogApplyTransitionTypes:
    """Tests for per-object transition type tags via store.mlflow."""

    @pytest.mark.integration
    def test_transition_tags_created(self, store_enabled, tracking_uri, feast_objects):
        driver, source, fv, fs = feast_objects
        transition_types = {
            fv.name: "CREATE",
            fs.name: "CREATE",
            driver.name: "CREATE",
        }
        store_enabled.mlflow.log_apply(
            changed_objects=[fv, fs, driver],
            transition_types=transition_types,
        )

        client = MlflowClient(tracking_uri=tracking_uri)
        exp = client.get_experiment_by_name("test_mlflow-feast-ops")
        assert exp is not None
        runs = client.search_runs(experiment_ids=[exp.experiment_id])
        assert len(runs) == 1

        tags = runs[0].data.tags
        assert tags["feast.operation"] == "apply"
        assert tags["feast.feature_views_created"] == fv.name
        assert tags["feast.feature_services_created"] == fs.name
        assert tags["feast.entities_created"] == driver.name
        assert "feast.feature_views_updated" not in tags
        assert "feast.feature_views_deleted" not in tags

    @pytest.mark.integration
    def test_transition_tags_mixed(self, store_enabled, tracking_uri, feast_objects):
        driver, source, fv, fs = feast_objects

        fv2 = FeatureView(
            name="driver_daily_stats",
            entities=[driver],
            ttl=timedelta(days=1),
            schema=[Field(name="conv_rate", dtype=Float32)],
            online=True,
            source=source,
        )

        transition_types = {
            fv.name: "UPDATE",
            fv2.name: "CREATE",
            fs.name: "DELETE",
        }
        store_enabled.mlflow.log_apply(
            changed_objects=[fv, fv2, fs],
            transition_types=transition_types,
        )

        client = MlflowClient(tracking_uri=tracking_uri)
        exp = client.get_experiment_by_name("test_mlflow-feast-ops")
        runs = client.search_runs(experiment_ids=[exp.experiment_id])
        assert len(runs) == 1

        tags = runs[0].data.tags
        assert fv.name in tags["feast.feature_views_updated"]
        assert fv2.name in tags["feast.feature_views_created"]
        assert fs.name in tags["feast.feature_services_deleted"]

    @pytest.mark.integration
    def test_no_transition_tags_when_none(
        self, store_enabled, tracking_uri, feast_objects
    ):
        _, _, fv, fs = feast_objects
        store_enabled.mlflow.log_apply(
            changed_objects=[fv, fs],
            transition_types=None,
        )

        client = MlflowClient(tracking_uri=tracking_uri)
        exp = client.get_experiment_by_name("test_mlflow-feast-ops")
        runs = client.search_runs(experiment_ids=[exp.experiment_id])
        assert len(runs) == 1

        tags = runs[0].data.tags
        assert tags["feast.feature_views_changed"] == fv.name
        assert "feast.feature_views_created" not in tags
        assert "feast.feature_views_updated" not in tags

    @pytest.mark.integration
    def test_backward_compatible_changed_tags_still_present(
        self, store_enabled, tracking_uri, feast_objects
    ):
        """Transition tags are additive — the aggregate *_changed tags still appear."""
        driver, _, fv, fs = feast_objects
        transition_types = {
            fv.name: "CREATE",
            fs.name: "UPDATE",
            driver.name: "CREATE",
        }
        store_enabled.mlflow.log_apply(
            changed_objects=[fv, fs, driver],
            transition_types=transition_types,
        )

        client = MlflowClient(tracking_uri=tracking_uri)
        exp = client.get_experiment_by_name("test_mlflow-feast-ops")
        runs = client.search_runs(experiment_ids=[exp.experiment_id])
        tags = runs[0].data.tags

        assert tags["feast.feature_views_changed"] == fv.name
        assert tags["feast.feature_services_changed"] == fs.name
        assert tags["feast.entities_changed"] == driver.name
        assert tags["feast.feature_views_created"] == fv.name
        assert tags["feast.feature_services_updated"] == fs.name
        assert tags["feast.entities_created"] == driver.name


class TestFeastMlflowModuleAPI:
    """Tests for the ``store.mlflow`` and ``feast.mlflow`` module-level API."""

    @pytest.mark.integration
    def test_store_mlflow_property(self, store_enabled, tracking_uri):
        """store.mlflow returns a FeastMlflowClient instance."""
        assert store_enabled.mlflow is not None
        assert hasattr(store_enabled.mlflow, "start_run")
        assert hasattr(store_enabled.mlflow, "log_model")
        assert hasattr(store_enabled.mlflow, "resolve_features")

    @pytest.mark.integration
    def test_store_mlflow_none_when_disabled(self, driver_parquet, tracking_uri):
        tmp_path, _ = driver_parquet
        store = _make_store(tmp_path, tracking_uri, enabled=False)
        assert store.mlflow is None

    @pytest.mark.integration
    def test_auto_registration_via_feature_store(self, store_enabled, tracking_uri):
        """FeatureStore auto-registers with feast.mlflow — no init() needed."""
        client = MlflowClient(tracking_uri=tracking_uri)

        with store_enabled.mlflow.start_run(run_name="auto_reg") as run:
            feast.mlflow.log_params({"lr": "0.01"})
            feast.mlflow.log_metrics({"acc": 0.95})
            feast.mlflow.log_metric("loss", 0.05)
            assert store_enabled.mlflow.active_run_id == run.info.run_id

        data = client.get_run(run.info.run_id)
        assert data.data.params["lr"] == "0.01"
        assert data.data.metrics["acc"] == 0.95
        assert data.data.metrics["loss"] == 0.05
        assert data.data.tags.get("feast.project") == "test_mlflow"

    @pytest.mark.integration
    def test_explicit_init_overrides_auto_registration(
        self, store_enabled, tracking_uri
    ):
        feast.mlflow.init(store_enabled)
        with store_enabled.mlflow.start_run(run_name="explicit_init") as run:
            feast.mlflow.log_metric("x", 1.0)

        client = MlflowClient(tracking_uri=tracking_uri)
        data = client.get_run(run.info.run_id)
        assert data.data.tags.get("feast.project") == "test_mlflow"

    @pytest.mark.integration
    def test_getattr_delegates_all_methods(self, store_enabled, tracking_uri):
        """All FeastMlflowClient public methods are accessible via store.mlflow."""
        for method_name in [
            "start_run",
            "log_model",
            "register_model",
            "load_model",
            "resolve_features",
            "get_training_entity_df",
            "log_feature_retrieval",
            "log_training_dataset",
            "log_apply",
            "log_materialize",
        ]:
            attr = getattr(store_enabled.mlflow, method_name)
            assert callable(attr), f"{method_name} should be callable"

    @pytest.mark.integration
    def test_active_run_id_property(self, store_enabled):
        assert store_enabled.mlflow.active_run_id is None
        with store_enabled.mlflow.start_run(run_name="prop_test"):
            assert store_enabled.mlflow.active_run_id is not None

    @pytest.mark.integration
    def test_mlflow_escape_hatch(self, store_enabled):
        raw = store_enabled.mlflow.mlflow
        assert hasattr(raw, "start_run")

    @pytest.mark.integration
    def test_unknown_attr_raises(self, store_enabled):
        with pytest.raises(AttributeError):
            feast.mlflow.nonexistent_method

    @pytest.mark.integration
    def test_log_model_and_register(self, store_enabled, entity_df, tracking_uri):
        from sklearn.linear_model import LogisticRegression

        with store_enabled.mlflow.start_run(run_name="mod_train"):
            store_enabled.get_historical_features(
                features=store_enabled.get_feature_service("driver_activity_v1"),
                entity_df=entity_df,
            ).to_df()

            model = LogisticRegression().fit([[0, 0], [1, 1]], [0, 1])
            store_enabled.mlflow.log_model(model, "model")
            train_run_id = store_enabled.mlflow.active_run_id

        mv = store_enabled.mlflow.register_model(
            f"runs:/{train_run_id}/model", "mod_test_model"
        )
        assert mv.version is not None

        client = MlflowClient(tracking_uri=tracking_uri)
        mv_info = client.get_model_version("mod_test_model", mv.version)
        assert mv_info.tags.get("feast.feature_service") == "driver_activity_v1"

    @pytest.mark.integration
    def test_load_model_tags_prediction_run(
        self, store_enabled, entity_df, tracking_uri
    ):
        from sklearn.linear_model import LogisticRegression

        with store_enabled.mlflow.start_run(run_name="mod_train_load"):
            store_enabled.get_historical_features(
                features=store_enabled.get_feature_service("driver_activity_v1"),
                entity_df=entity_df,
            ).to_df()
            model = LogisticRegression().fit([[0, 0], [1, 1]], [0, 1])
            store_enabled.mlflow.log_model(model, "model")
            train_run_id = store_enabled.mlflow.active_run_id

        store_enabled.mlflow.register_model(
            f"runs:/{train_run_id}/model", "mod_load_test"
        )

        with store_enabled.mlflow.start_run(run_name="mod_predict") as pred_run:
            store_enabled.mlflow.load_model("models:/mod_load_test/1")

        client = MlflowClient(tracking_uri=tracking_uri)
        tags = client.get_run(pred_run.info.run_id).data.tags
        assert tags.get("feast.training_run_id") == train_run_id
        assert tags.get("feast.model_name") == "mod_load_test"

    @pytest.mark.integration
    def test_resolve_features_and_get_training_entity_df(
        self, store_enabled, entity_df, tracking_uri
    ):
        from sklearn.linear_model import LogisticRegression

        with store_enabled.mlflow.start_run(run_name="mod_resolve"):
            store_enabled.get_historical_features(
                features=store_enabled.get_feature_service("driver_activity_v1"),
                entity_df=entity_df,
            ).to_df()
            model = LogisticRegression().fit([[0, 0], [1, 1]], [0, 1])
            store_enabled.mlflow.log_model(model, "model")
            train_run_id = store_enabled.mlflow.active_run_id

        store_enabled.mlflow.register_model(
            f"runs:/{train_run_id}/model", "mod_resolve_model"
        )

        fs_name = store_enabled.mlflow.resolve_features("models:/mod_resolve_model/1")
        assert fs_name == "driver_activity_v1"

        recovered = store_enabled.mlflow.get_training_entity_df(train_run_id)
        assert recovered.shape == entity_df.shape

    @pytest.mark.integration
    def test_no_active_run_returns_none(self, store_enabled):
        assert store_enabled.mlflow.active_run_id is None

    @pytest.mark.integration
    def test_error_when_mlflow_disabled(self, driver_parquet, tracking_uri):
        """feast.mlflow raises RuntimeError when mlflow is not enabled."""
        tmp_path, _ = driver_parquet
        feast.mlflow._client = None
        feast.mlflow._registered_store = None

        disabled_store = _make_store(tmp_path, tracking_uri, enabled=False)
        feast.mlflow.init(disabled_store)

        with pytest.raises(RuntimeError, match="not enabled"):
            feast.mlflow.start_run(run_name="should_fail")


class TestRequiredFeatureReferences:
    @pytest.fixture()
    def local_client(self, tmp_path):
        uri = f"sqlite:///{tmp_path}/tracking.db"
        mlflow.set_tracking_uri(uri)
        client = MlflowClient(tracking_uri=uri)
        experiment_id = client.create_experiment(
            "feature_refs", artifact_location=str(tmp_path / "artifacts")
        )
        store = _make_store(tmp_path, uri)
        yield store, client, experiment_id
        mlflow.set_tracking_uri("")

    @pytest.mark.integration
    @pytest.mark.parametrize(
        "length, suffix",
        [
            (MLFLOW_TAG_TRUNCATION_LIMIT, ""),
            (MLFLOW_TAG_TRUNCATION_LIMIT, "..."),
            (MLFLOW_TAG_TRUNCATION_LIMIT + 1, ""),
        ],
    )
    def test_tag_boundary_preserves_exact_references(
        self, local_client, length, suffix
    ):
        store, client, experiment_id = local_client
        refs = ["view:" + "x" * (length - 5 - len(suffix)) + suffix]
        with mlflow.start_run(experiment_id=experiment_id) as run:
            assert store.mlflow.log_feature_retrieval(refs, 1, 0.1)
            store.mlflow._log_required_features()
        tag = client.get_run(run.info.run_id).data.tags["feast.feature_refs"]
        assert tag == (
            refs[0]
            if length == MLFLOW_TAG_TRUNCATION_LIMIT
            else refs[0][:MLFLOW_TAG_TRUNCATION_SLICE] + "..."
        )
        with open(
            client.download_artifacts(run.info.run_id, "feast_features.json")
        ) as f:
            assert json.load(f) == refs

    @pytest.mark.integration
    def test_runs_latest_retrieval_and_missing_metadata(self, local_client, tmp_path):
        store, client, experiment_id = local_client
        api = store.mlflow
        long_refs = [f"transactions:customer_indicator_{i}" for i in range(200)]
        with mlflow.start_run(experiment_id=experiment_id) as first:
            api.log_feature_retrieval(["view:old"], 1, 0.1)
            api.log_feature_retrieval(long_refs, 1, 0.1)
            assert not client.list_artifacts(first.info.run_id)
        with mlflow.start_run(experiment_id=experiment_id) as second:
            api.log_feature_retrieval(long_refs, 1, 0.1)
            other_store = _make_store(tmp_path, client.tracking_uri)
            other_store.mlflow.log_feature_retrieval(["view:second"], 1, 0.1)
            assert not client.list_artifacts(second.info.run_id)
            api._log_required_features()
        with mlflow.start_run(run_id=first.info.run_id):
            api._log_required_features()
        for run_id, expected in [
            (first.info.run_id, long_refs),
            (second.info.run_id, ["view:second"]),
        ]:
            with open(client.download_artifacts(run_id, "feast_features.json")) as f:
                assert json.load(f) == expected
        with mlflow.start_run(experiment_id=experiment_id) as missing:
            api._log_required_features()
            client.set_tag(
                missing.info.run_id,
                "feast.feature_refs",
                "x" * MLFLOW_TAG_TRUNCATION_SLICE + "...",
            )
            api._log_required_features()
            assert not client.list_artifacts(missing.info.run_id)
            client.set_tag(
                missing.info.run_id, "feast.feature_refs", "view:one,view:two..."
            )
            api._log_required_features()
            with open(
                client.download_artifacts(missing.info.run_id, "feast_features.json")
            ) as f:
                assert json.load(f) == ["view:one", "view:two..."]

    @pytest.mark.integration
    def test_large_service_resolves_and_detects_drift(
        self, local_client, tmp_path, monkeypatch
    ):
        store, client, experiment_id = local_client
        entity = Entity(name="customer", join_keys=["customer_id"])
        source = FileSource(
            name="transactions_source",
            path=str(tmp_path / "data.parquet"),
            timestamp_field="event_timestamp",
        )
        fields = [
            Field(name=f"customer_indicator_{i}", dtype=Float32) for i in range(200)
        ]
        pd.DataFrame(
            {"customer_id": [1], "event_timestamp": [datetime.now()]}
        ).to_parquet(tmp_path / "data.parquet")
        view = FeatureView(
            name="transactions", entities=[entity], schema=fields, source=source
        )
        service = FeatureService(name="fraud_service", features=[view])
        store.apply([entity, source, view, service])
        refs = [f"transactions:{field.name}" for field in fields]
        client.create_registered_model("fraud")
        feast.mlflow.init(store)
        import importlib

        sklearn_flavor = importlib.import_module("mlflow.sklearn")
        monkeypatch.setattr(sklearn_flavor, "log_model", lambda *args, **kwargs: None)
        with feast.mlflow.start_run(experiment_id=experiment_id) as run:
            store.get_historical_features(
                features=store.get_feature_service(service.name),
                entity_df=pd.DataFrame(
                    {"customer_id": [1], "event_timestamp": [datetime.now()]}
                ),
            )
            feast.mlflow.log_model(object(), "model")
            with open(
                client.download_artifacts(run.info.run_id, "feast_features.json")
            ) as f:
                assert json.load(f) == refs
            client.create_model_version(
                "fraud", source=str(tmp_path), run_id=run.info.run_id
            )
        assert store.mlflow.resolve_features("models:/fraud/1") == service.name
        changed = FeatureService(name=service.name, features=[view[[fields[0].name]]])
        store.apply([changed])
        with pytest.raises(FeastMlflowModelResolutionError, match="Feature mismatch"):
            store.mlflow.resolve_features("models:/fraud/1")
