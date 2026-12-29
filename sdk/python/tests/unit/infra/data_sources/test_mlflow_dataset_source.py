"""Unit tests for MlflowDatasetSource (dual-mode) and related wiring."""

from __future__ import annotations

import os
from unittest.mock import MagicMock, patch

import pandas as pd
import pyarrow as pa
import pytest

from feast import (
    Entity,
    FeatureStore,
    FeatureView,
    Field,
    FileSource,
    LabelView,
    RepoConfig,
)
from feast.infra.data_sources.mlflow import MlflowDatasetSource
from feast.offline_server import OfflineServer
from feast.types import String
from feast.value_type import ValueType


def _batch_source(path: str = "data/mlflow_eval.parquet") -> FileSource:
    return FileSource(path=path, timestamp_field="event_timestamp")


# ---------------------------------------------------------------------------
# MlflowDatasetSource construction and validation
# ---------------------------------------------------------------------------


class TestMlflowDatasetSourceConstruction:
    def test_genai_mode(self):
        src = MlflowDatasetSource(
            name="genai_src",
            dataset_name="eval_ds",
            batch_source=_batch_source(),
        )
        assert src.is_genai_mode
        assert not src.is_artifact_mode
        assert src.dataset_name == "eval_ds"

    def test_artifact_mode(self):
        src = MlflowDatasetSource(
            name="artifact_src",
            run_id="abc123",
            artifact_path="outputs/data.parquet",
            batch_source=_batch_source(),
        )
        assert src.is_artifact_mode
        assert not src.is_genai_mode
        assert src.run_id == "abc123"
        assert src.artifact_format == "parquet"

    def test_csv_artifact_format(self):
        src = MlflowDatasetSource(
            name="csv_src",
            run_id="abc123",
            artifact_path="outputs/data.csv",
            artifact_format="csv",
            batch_source=_batch_source(),
        )
        assert src.artifact_format == "csv"

    def test_rejects_no_mode(self):
        with pytest.raises(ValueError, match="dataset_name/dataset_id"):
            MlflowDatasetSource(
                name="src",
                batch_source=_batch_source(),
            )

    def test_rejects_both_modes(self):
        with pytest.raises(ValueError, match="does not support setting both"):
            MlflowDatasetSource(
                name="src",
                dataset_name="eval_ds",
                run_id="abc123",
                artifact_path="data.parquet",
                batch_source=_batch_source(),
            )

    def test_rejects_unsupported_format(self):
        with pytest.raises(ValueError, match="Unsupported artifact_format"):
            MlflowDatasetSource(
                name="src",
                run_id="abc123",
                artifact_path="data.json",
                artifact_format="json",
                batch_source=_batch_source(),
            )

    def test_requires_name(self):
        from feast.errors import DataSourceNoNameException

        with pytest.raises(DataSourceNoNameException):
            MlflowDatasetSource(
                name=None,  # type: ignore[arg-type]
                dataset_name="eval",
                batch_source=_batch_source(),
            )

    def test_requires_batch_source(self):
        from typeguard import TypeCheckError

        with pytest.raises((ValueError, TypeCheckError)):
            MlflowDatasetSource(
                name="src",
                dataset_name="eval",
                batch_source=None,  # type: ignore[arg-type]
            )

    def test_artifact_mode_requires_both_run_id_and_path(self):
        with pytest.raises(ValueError, match="dataset_name/dataset_id"):
            MlflowDatasetSource(
                name="src",
                run_id="abc123",
                batch_source=_batch_source(),
            )


# ---------------------------------------------------------------------------
# Proto serialization round-trip
# ---------------------------------------------------------------------------


class TestProtoRoundTrip:
    def test_genai_mode_round_trip(self):
        src = MlflowDatasetSource(
            name="prod_eval",
            dataset_name="production_validation_set",
            dataset_id="d-abc",
            tracking_uri="http://mlflow:5000",
            field_mapping={"expectations.expected_response": "expected_response"},
            timestamp_field="event_timestamp",
            batch_source=_batch_source(),
            description="eval set",
            tags={"team": "ml"},
            owner="ml@example.com",
        )
        proto = src.to_proto()
        restored = MlflowDatasetSource.from_proto(proto)

        assert restored.name == "prod_eval"
        assert restored.dataset_name == "production_validation_set"
        assert restored.dataset_id == "d-abc"
        assert restored.tracking_uri == "http://mlflow:5000"
        assert restored.is_genai_mode
        assert not restored.is_artifact_mode
        assert restored.run_id is None
        assert restored.artifact_path is None
        assert restored.field_mapping == {
            "expectations.expected_response": "expected_response"
        }
        assert restored.timestamp_field == "event_timestamp"
        assert isinstance(restored.batch_source, FileSource)
        assert restored.batch_source.path == "data/mlflow_eval.parquet"
        assert restored.description == "eval set"
        assert restored.tags == {"team": "ml"}
        assert restored.owner == "ml@example.com"

    def test_artifact_mode_round_trip(self):
        src = MlflowDatasetSource(
            name="run_data",
            run_id="run-xyz",
            artifact_path="outputs/features.parquet",
            artifact_format="parquet",
            tracking_uri="http://mlflow:5000",
            batch_source=_batch_source(),
            timestamp_field="ts",
        )
        proto = src.to_proto()
        restored = MlflowDatasetSource.from_proto(proto)

        assert restored.name == "run_data"
        assert restored.run_id == "run-xyz"
        assert restored.artifact_path == "outputs/features.parquet"
        assert restored.artifact_format == "parquet"
        assert restored.is_artifact_mode
        assert not restored.is_genai_mode
        assert restored.dataset_name is None

    def test_csv_artifact_round_trip(self):
        src = MlflowDatasetSource(
            name="csv_data",
            run_id="run-csv",
            artifact_path="data.csv",
            artifact_format="csv",
            batch_source=_batch_source(),
        )
        proto = src.to_proto()
        restored = MlflowDatasetSource.from_proto(proto)
        assert restored.artifact_format == "csv"

    def test_equality(self):
        batch = _batch_source()
        src1 = MlflowDatasetSource(
            name="src",
            dataset_name="ds",
            batch_source=batch,
        )
        src2 = MlflowDatasetSource(
            name="src",
            dataset_name="ds",
            batch_source=batch,
        )
        assert src1 == src2

    def test_inequality_different_mode(self):
        batch = _batch_source()
        genai = MlflowDatasetSource(
            name="src",
            dataset_name="ds",
            batch_source=batch,
        )
        artifact = MlflowDatasetSource(
            name="src",
            run_id="run1",
            artifact_path="data.parquet",
            batch_source=batch,
        )
        assert genai != artifact


# ---------------------------------------------------------------------------
# Validate
# ---------------------------------------------------------------------------


class TestValidate:
    def test_validate_genai_passes(self):
        src = MlflowDatasetSource(
            name="src",
            dataset_name="ds",
            batch_source=_batch_source(),
        )
        src.validate(MagicMock())

    def test_validate_artifact_passes(self):
        src = MlflowDatasetSource(
            name="src",
            run_id="run1",
            artifact_path="data.parquet",
            batch_source=_batch_source(),
        )
        src.validate(MagicMock())


# ---------------------------------------------------------------------------
# FeatureView integration — batch source behavior
# ---------------------------------------------------------------------------


class TestFeatureViewBatchSource:
    def test_mlflow_source_is_batch_not_stream(self):
        """MlflowDatasetSource should be the batch_source, not stream_source."""
        batch = _batch_source()
        src = MlflowDatasetSource(
            name="eval_src",
            dataset_name="eval_ds",
            batch_source=batch,
            timestamp_field="event_timestamp",
        )
        entity = Entity(
            name="record_id",
            join_keys=["record_id"],
            value_type=ValueType.STRING,
        )
        fv = FeatureView(
            name="mlflow_fv",
            entities=[entity],
            schema=[Field(name="feature_col", dtype=String)],
            source=src,
        )
        assert fv.batch_source is src
        assert fv.stream_source is None


# ---------------------------------------------------------------------------
# Auth token resolution
# ---------------------------------------------------------------------------


class TestAuthTokenResolution:
    def test_env_var_fallback(self):
        from feast.infra.data_sources.mlflow.auth import resolve_mlflow_token

        with patch.dict(os.environ, {"MLFLOW_TRACKING_TOKEN": "env-token"}):
            token = resolve_mlflow_token()
            assert token == "env-token"

    def test_no_auth_returns_none(self):
        from feast.infra.data_sources.mlflow.auth import resolve_mlflow_token

        with patch.dict(
            os.environ,
            {},
            clear=True,
        ):
            with patch(
                "feast.infra.data_sources.mlflow.auth._from_request_context",
                return_value=None,
            ):
                with patch(
                    "feast.infra.data_sources.mlflow.auth._from_service_account",
                    return_value=None,
                ):
                    token = resolve_mlflow_token()
                    assert token is None

    def test_request_context_token_takes_priority(self):
        from feast.infra.data_sources.mlflow.auth import resolve_mlflow_token

        with patch(
            "feast.infra.data_sources.mlflow.auth._from_request_context",
            return_value="req-token",
        ):
            with patch.dict(os.environ, {"MLFLOW_TRACKING_TOKEN": "env-token"}):
                token = resolve_mlflow_token()
                assert token == "req-token"

    def test_security_manager_token(self):
        from feast.infra.data_sources.mlflow.auth import _from_request_context
        from feast.permissions.security_manager import SecurityManager

        sm = MagicMock(spec=SecurityManager)
        sm.current_request_token = "bearer-abc"

        with patch(
            "feast.permissions.security_manager.get_security_manager",
            return_value=sm,
        ):
            token = _from_request_context()
            assert token == "bearer-abc"

    def test_sa_token_file(self, tmp_path):
        from feast.infra.data_sources.mlflow.auth import _from_service_account

        token_file = tmp_path / "token"
        token_file.write_text("sa-token-123")

        with patch("feast.infra.data_sources.mlflow.auth._SA_TOKEN_PATH", token_file):
            token = _from_service_account()
            assert token == "sa-token-123"

    def test_tracking_auth_and_tracking_token_coexist(self):
        from feast.infra.data_sources.mlflow.auth import (
            FeastMLflowHeaderProvider,
            mlflow_token_scope,
            resolve_mlflow_token,
        )

        with patch.dict(
            os.environ,
            {
                "MLFLOW_TRACKING_AUTH": "kubernetes-namespaced",
                "MLFLOW_TRACKING_TOKEN": "user-token-123",
            },
        ):
            token = resolve_mlflow_token()
            assert token == "user-token-123"

            provider = FeastMLflowHeaderProvider()
            with mlflow_token_scope(token):
                assert provider.in_context() is True
                headers = provider.request_headers()
                assert headers["Authorization"] == "Bearer user-token-123"


# ---------------------------------------------------------------------------
# Schema introspection
# ---------------------------------------------------------------------------


class TestSchemaIntrospection:
    def test_genai_schema_from_mlflow_metadata(self):
        """Schema resolved via dataset.schema (no full data fetch)."""
        src = MlflowDatasetSource(
            name="eval_src",
            dataset_name="eval_ds",
            batch_source=_batch_source(),
        )
        mock_dataset = MagicMock()
        mock_dataset.schema = (
            '{"col_a": "object", "col_b": "int64", "col_c": "float64"}'
        )

        with patch(
            "feast.infra.data_sources.mlflow.auth.resolve_mlflow_token",
            return_value=None,
        ):
            with patch("mlflow.genai.datasets.get_dataset", return_value=mock_dataset):
                cols = list(src.get_table_column_names_and_types(MagicMock()))
                assert len(cols) == 3
                col_names = [c[0] for c in cols]
                assert "col_a" in col_names
                assert "col_b" in col_names
                assert "col_c" in col_names
                col_types = {c[0]: c[1] for c in cols}
                assert col_types["col_b"] == "int64"

    def test_genai_schema_fallback_to_head_fetch(self):
        """When dataset.schema is None, falls back to .to_df().head(1)."""
        src = MlflowDatasetSource(
            name="eval_src",
            dataset_name="eval_ds",
            batch_source=_batch_source(),
        )
        mock_df = pd.DataFrame(
            {
                "inputs": [{"question": "Q1"}],
                "expectations": [{"answer": "A1"}],
                "last_update_time": ["2026-06-15T12:00:00Z"],
                "dataset_record_id": ["rec-1"],
            }
        )
        mock_dataset = MagicMock()
        mock_dataset.schema = None
        mock_dataset.to_df.return_value = mock_df

        with patch(
            "feast.infra.data_sources.mlflow.auth.resolve_mlflow_token",
            return_value=None,
        ):
            with patch("mlflow.genai.datasets.get_dataset", return_value=mock_dataset):
                cols = list(src.get_table_column_names_and_types(MagicMock()))
                col_names = [c[0] for c in cols]
                assert "dataset_record_id" in col_names
                assert "input_question" in col_names
                assert "event_timestamp" in col_names

    def test_falls_back_to_batch_source_on_error(self):
        """MLflow failures fall back to batch_source schema."""
        batch = _batch_source()
        src = MlflowDatasetSource(
            name="eval_src",
            dataset_name="eval_ds",
            batch_source=batch,
        )
        with patch(
            "mlflow.genai.datasets.get_dataset",
            side_effect=Exception("MLflow down"),
        ):
            with patch.object(
                batch,
                "get_table_column_names_and_types",
                return_value=[("x", "string")],
            ):
                cols = list(src.get_table_column_names_and_types(MagicMock()))
                assert cols == [("x", "string")]

    def test_artifact_mode_uses_batch_source_schema(self):
        """Artifact mode delegates directly to batch_source."""
        batch = _batch_source()
        src = MlflowDatasetSource(
            name="art_src",
            run_id="run1",
            artifact_path="data.parquet",
            batch_source=batch,
        )
        with patch.object(
            batch,
            "get_table_column_names_and_types",
            return_value=[("y", "float64")],
        ):
            cols = list(src.get_table_column_names_and_types(MagicMock()))
            assert cols == [("y", "float64")]

    def test_schema_cache_avoids_repeated_calls(self):
        """Second call returns cached result without hitting MLflow."""
        src = MlflowDatasetSource(
            name="eval_src",
            dataset_name="eval_ds",
            batch_source=_batch_source(),
        )
        mock_dataset = MagicMock()
        mock_dataset.schema = '{"col_a": "object"}'

        with patch(
            "feast.infra.data_sources.mlflow.auth.resolve_mlflow_token",
            return_value=None,
        ):
            with patch(
                "mlflow.genai.datasets.get_dataset", return_value=mock_dataset
            ) as mock_get:
                src.get_table_column_names_and_types(MagicMock())
                src.get_table_column_names_and_types(MagicMock())
                assert mock_get.call_count == 1

    def test_invalidate_cache_forces_refetch(self):
        """invalidate_cache() causes next call to hit MLflow again."""
        src = MlflowDatasetSource(
            name="eval_src",
            dataset_name="eval_ds",
            batch_source=_batch_source(),
        )
        mock_dataset = MagicMock()
        mock_dataset.schema = '{"col_a": "object"}'

        with patch(
            "feast.infra.data_sources.mlflow.auth.resolve_mlflow_token",
            return_value=None,
        ):
            with patch(
                "mlflow.genai.datasets.get_dataset", return_value=mock_dataset
            ) as mock_get:
                src.get_table_column_names_and_types(MagicMock())
                src.invalidate_cache()
                src.get_table_column_names_and_types(MagicMock())
                assert mock_get.call_count == 2


# ---------------------------------------------------------------------------
# to_arrow caching
# ---------------------------------------------------------------------------


class TestToArrowCache:
    def test_arrow_cache_avoids_repeated_downloads(self):
        """Second to_arrow() call returns cached PyArrow Table."""
        import pyarrow as pa

        src = MlflowDatasetSource(
            name="art_src",
            run_id="run1",
            artifact_path="data.parquet",
            batch_source=_batch_source(),
        )
        expected_table = pa.table({"x": [1, 2, 3]})

        with patch.object(
            src, "_fetch_arrow", return_value=expected_table
        ) as mock_fetch:
            result1 = src.to_arrow()
            result2 = src.to_arrow()
            assert result1 is result2
            assert mock_fetch.call_count == 1

    def test_use_cache_false_forces_refetch(self):
        """to_arrow(use_cache=False) bypasses cache."""
        import pyarrow as pa

        src = MlflowDatasetSource(
            name="art_src",
            run_id="run1",
            artifact_path="data.parquet",
            batch_source=_batch_source(),
        )
        expected_table = pa.table({"x": [1, 2, 3]})

        with patch.object(
            src, "_fetch_arrow", return_value=expected_table
        ) as mock_fetch:
            src.to_arrow()
            src.to_arrow(use_cache=False)
            assert mock_fetch.call_count == 2


# ---------------------------------------------------------------------------
# Dataset sync from MlflowDatasetSource
# ---------------------------------------------------------------------------


class TestSyncFromMlflowDatasetSource:
    def _make_mock_dataset(self, records):
        dataset = MagicMock()
        dataset.to_df.return_value = pd.DataFrame(records)
        dataset.tags = {}
        dataset.dataset_id = "d-1"
        return dataset

    @patch("feast.mlflow_integration.dataset_sync._set_last_sync_time")
    @patch("feast.mlflow_integration.dataset_sync._fetch_dataset_with_retry")
    @patch(
        "feast.mlflow_integration.dataset_sync._resolve_tracking_uri",
        return_value="http://mlflow:5000",
    )
    def test_sync_reads_identity_from_source(self, mock_uri, mock_fetch, mock_set_sync):
        from feast.mlflow_integration.dataset_sync import sync_mlflow_dataset_to_feast

        batch = _batch_source()
        src = MlflowDatasetSource(
            name="prod_eval",
            dataset_name="production_validation_set",
            field_mapping={"expectations.expected_response": "corrected_response"},
            batch_source=batch,
            timestamp_field="event_timestamp",
        )
        entity = Entity(
            name="dataset_record_id",
            join_keys=["dataset_record_id"],
            value_type=ValueType.STRING,
        )
        fv = FeatureView(
            name="mlflow_eval_records",
            entities=[entity],
            schema=[Field(name="corrected_response", dtype=String)],
            source=src,
        )

        records = [
            {
                "dataset_record_id": "rec-1",
                "inputs": {"question": "Q1"},
                "expectations": {"expected_response": "A1"},
                "source": {"trace": {"trace_id": "tr-1"}},
                "tags": {},
                "last_update_time": "2026-06-15T12:00:00Z",
            }
        ]
        mock_fetch.return_value = self._make_mock_dataset(records)

        store = MagicMock()
        store.config = MagicMock()
        store.config.mlflow = None
        store.get_feature_view.return_value = fv
        store.get_label_view.side_effect = Exception("not a label view")
        store.list_feature_views.return_value = [fv]
        store.list_label_views.return_value = []

        result = sync_mlflow_dataset_to_feast(
            store=store,
            feature_view_name="mlflow_eval_records",
            incremental=False,
        )

        assert result.records_fetched == 1
        assert result.records_ingested == 1
        assert not result.errors
        mock_fetch.assert_called()
        store.write_to_offline_store.assert_called_once()
        store.push.assert_not_called()
        written = store.write_to_online_store.call_args[0][1]
        assert "corrected_response" in written.columns

    @patch("feast.mlflow_integration.dataset_sync._fetch_dataset_with_retry")
    @patch(
        "feast.mlflow_integration.dataset_sync._resolve_tracking_uri",
        return_value="http://mlflow:5000",
    )
    def test_offline_write_error_blocks_watermark(self, mock_uri, mock_fetch):
        """Offline write failures must prevent watermark advancement."""
        from feast.mlflow_integration.dataset_sync import sync_mlflow_dataset_to_feast

        batch = _batch_source()
        src = MlflowDatasetSource(
            name="eval_src",
            dataset_name="ds",
            batch_source=batch,
            timestamp_field="event_timestamp",
        )
        entity = Entity(
            name="dataset_record_id",
            join_keys=["dataset_record_id"],
            value_type=ValueType.STRING,
        )
        fv = FeatureView(
            name="eval_fv",
            entities=[entity],
            schema=[Field(name="question", dtype=String)],
            source=src,
        )

        records = [
            {
                "dataset_record_id": "rec-1",
                "inputs": {"question": "Q1"},
                "expectations": {},
                "source": {},
                "tags": {},
                "last_update_time": "2026-06-15T12:00:00Z",
            }
        ]
        mock_fetch.return_value = self._make_mock_dataset(records)

        store = MagicMock()
        store.config = MagicMock()
        store.config.mlflow = None
        store.get_feature_view.return_value = fv
        store.get_label_view.side_effect = Exception("not a label view")
        store.write_to_offline_store.side_effect = RuntimeError("disk full")

        result = sync_mlflow_dataset_to_feast(
            store=store,
            feature_view_name="eval_fv",
            incremental=False,
        )

        assert len(result.errors) > 0
        assert "Offline write failed" in result.errors[0]

    @patch("feast.mlflow_integration.dataset_sync._set_last_sync_time")
    @patch("feast.mlflow_integration.dataset_sync._fetch_dataset_with_retry")
    @patch(
        "feast.mlflow_integration.dataset_sync._resolve_tracking_uri",
        return_value="http://mlflow:5000",
    )
    def test_sync_finds_source_via_batch_source_attr(
        self, mock_uri, mock_fetch, mock_set_sync
    ):
        """Verify _get_mlflow_dataset_source finds MlflowDatasetSource on batch_source."""
        from feast.mlflow_integration.dataset_sync import _get_mlflow_dataset_source

        batch = _batch_source()
        src = MlflowDatasetSource(
            name="eval_src",
            dataset_name="eval_ds",
            batch_source=batch,
            timestamp_field="event_timestamp",
        )
        entity = Entity(
            name="record_id",
            join_keys=["record_id"],
            value_type=ValueType.STRING,
        )
        fv = FeatureView(
            name="test_fv",
            entities=[entity],
            schema=[Field(name="col", dtype=String)],
            source=src,
        )

        store = MagicMock()
        store.get_feature_view.return_value = fv
        store.get_label_view.side_effect = Exception("nope")

        result = _get_mlflow_dataset_source(store, "test_fv")
        assert result is src


# ---------------------------------------------------------------------------
# Offline writes: the source is read-only, its batch_source takes the rows
# ---------------------------------------------------------------------------


class TestOfflineWrite:
    EVENT_TIME = pd.Timestamp("2026-01-01", tz="UTC")

    def _rows(self, answer):
        return pd.DataFrame(
            {
                "record_id": ["r1"],
                "answer": [answer],
                "event_timestamp": [self.EVENT_TIME],
            }
        )

    @pytest.fixture
    def sink(self, tmp_path):
        path = tmp_path / "sink.parquet"
        self._rows("a1").to_parquet(path)
        return path

    def _store(self, tmp_path, offline_store, sink, view_type=FeatureView, **kwargs):
        entity = Entity(
            name="record_id", join_keys=["record_id"], value_type=ValueType.STRING
        )
        view = view_type(
            name="eval_view",
            entities=[entity],
            schema=[
                Field(name="record_id", dtype=String),
                Field(name="answer", dtype=String),
            ],
            source=MlflowDatasetSource(
                name="eval_src",
                dataset_name="ds",
                batch_source=_batch_source(str(sink)),
            ),
            **kwargs,
        )
        store = FeatureStore(
            config=RepoConfig(
                project="offline_write",
                provider="local",
                registry=str(tmp_path / "registry.db"),
                offline_store={"type": offline_store},
                online_store={"type": "sqlite", "path": str(tmp_path / "online.db")},
                entity_key_serialization_version=3,
            )
        )
        store.apply([entity, view])
        return store

    @pytest.mark.parametrize("offline_store", ["dask", "duckdb"])
    @pytest.mark.parametrize("view_type", [FeatureView, LabelView])
    def test_write_to_offline_store(self, tmp_path, offline_store, sink, view_type):
        store = self._store(tmp_path, offline_store, sink, view_type)

        store.write_to_offline_store("eval_view", self._rows("a2"))

        assert sorted(pd.read_parquet(sink)["answer"]) == ["a1", "a2"]

    def test_materialize_offline_view(self, tmp_path, sink):
        store = self._store(tmp_path, "duckdb", sink, offline=True)

        with patch.object(
            MlflowDatasetSource,
            "to_arrow",
            return_value=pa.Table.from_pandas(self._rows("a2")),
        ):
            day = pd.Timedelta(days=1)
            store.materialize(self.EVENT_TIME - day, self.EVENT_TIME + day)

        assert sorted(pd.read_parquet(sink)["answer"]) == ["a1", "a2"]

    def test_write_through_offline_server(self, tmp_path, sink):
        server = OfflineServer(
            store=self._store(tmp_path, "duckdb", sink),
            location="grpc://127.0.0.1:0",
        )
        server.flights["key"] = pa.Table.from_pandas(self._rows("a2"))

        server.offline_write_batch(
            {
                "feature_view_names": ["eval_view"],
                "name_aliases": [None],
                "progress": None,
            },
            "key",
        )

        assert sorted(pd.read_parquet(sink)["answer"]) == ["a1", "a2"]


# ---------------------------------------------------------------------------
# Open source MLflow datasets, read from a local tracking store
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def tracking_uri(tmp_path_factory):
    import mlflow

    uri = f"sqlite:///{tmp_path_factory.mktemp('mlflow')}/mlflow.db"
    mlflow.set_tracking_uri(uri)
    yield uri
    mlflow.set_tracking_uri("")


def _records(**answers):
    return [
        {"inputs": {"question": question}, "expectations": {"answer": answer}}
        for question, answer in answers.items()
    ]


class TestOpenSourceMlflowDataset:
    @pytest.fixture
    def dataset(self, tracking_uri, request):
        import mlflow.genai.datasets

        dataset = mlflow.genai.datasets.create_dataset(name=request.node.name)
        return dataset.merge_records(_records(q1="a1", q2="a2", q3="a3"))

    @pytest.fixture
    def source(self, dataset, tracking_uri):
        return MlflowDatasetSource(
            name="eval_src",
            dataset_name=dataset.name,
            tracking_uri=tracking_uri,
            batch_source=_batch_source(),
        )

    @pytest.fixture
    def sync(self, source):
        from feast.mlflow_integration.dataset_sync import sync_mlflow_dataset_to_feast

        store = MagicMock(project="eval_project")
        store.config.mlflow = None
        store.get_feature_view.return_value = FeatureView(
            name="eval_fv",
            entities=[
                Entity(
                    name="dataset_record_id",
                    join_keys=["dataset_record_id"],
                    value_type=ValueType.STRING,
                )
            ],
            schema=[Field(name="answer", dtype=String)],
            source=source,
        )

        def _sync(view="eval_fv", during_write=None):
            store.write_to_online_store.reset_mock()
            store.write_to_online_store.side_effect = during_write
            result = sync_mlflow_dataset_to_feast(store, view)
            assert not result.errors
            return [
                answer
                for call in store.write_to_online_store.call_args_list
                for answer in call.args[1]["answer"]
            ]

        return _sync

    def test_records_are_dated_by_their_update_time(self, dataset, source):
        from mlflow import MlflowClient

        dataset.merge_records(_records(q1="edited"))
        table = source.to_arrow().to_pydict()

        assert dict(zip(table["dataset_record_id"], table["event_timestamp"])) == {
            record.dataset_record_id: pd.Timestamp(
                record.last_update_time, unit="ms", tz="UTC"
            )
            for record in MlflowClient().get_dataset(dataset.dataset_id).records
        }

    def test_incremental_sync_only_writes_changed_records(self, dataset, sync):
        assert sorted(sync()) == ["a1", "a2", "a3"]
        assert sync() == []

        dataset.merge_records(_records(q1="edited", q4="a4"))
        assert sorted(sync()) == ["a4", "edited"]

    def test_record_changed_during_sync_is_written_by_the_next_one(self, dataset, sync):
        sync(during_write=lambda *_: dataset.merge_records(_records(q1="edited")))

        assert sync() == ["edited"]

    def test_record_changed_while_loading_is_written_by_the_next_sync(
        self, dataset, sync, monkeypatch
    ):
        """Records are loaded in pages, so q1 can be read before an edit and q2
        after a later one."""
        from feast.mlflow_integration import dataset_sync

        load = dataset_sync.load_mlflow_dataset_df

        def load_in_pages(_):
            before = load(dataset).set_index("dataset_record_id")
            dataset.merge_records(_records(q1="edited"))
            dataset.merge_records(_records(q2="edited too"))
            after = load(dataset).set_index("dataset_record_id")
            is_q1 = before["inputs"] == {"question": "q1"}
            return pd.concat([before[is_q1], after[~is_q1]]).reset_index()

        with monkeypatch.context() as patched:
            patched.setattr(dataset_sync, "load_mlflow_dataset_df", load_in_pages)
            assert sorted(sync()) == ["a1", "a3", "edited too"]

        assert sorted(sync()) == ["edited", "edited too"]

    def test_views_of_one_dataset_are_synced_independently(self, sync):
        assert sorted(sync(view="first_fv")) == ["a1", "a2", "a3"]
        assert sorted(sync(view="second_fv")) == ["a1", "a2", "a3"]
        assert sync(view="first_fv") == sync(view="second_fv") == []
