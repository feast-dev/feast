import base64
import inspect
import json
import os
import pickle
from datetime import datetime, timedelta
from unittest.mock import Mock, patch

import pytest
from typeguard import TypeCheckError

from feast import BatchFeatureView, Entity, FeatureView, Field, FileSource, RepoConfig
from feast.feature_service import FeatureService
from feast.infra.online_stores.online_store import OnlineStore
from feast.infra.online_stores.remote import (
    RemoteOnlineStore,
    RemoteOnlineStoreConfig,
    decode_infra_object,
    encode_infra_object,
    post_remote_infra,
)
from feast.online_response import OnlineResponse
from feast.protos.feast.core.FeatureView_pb2 import FeatureView as FeatureViewProto
from feast.protos.feast.core.OnDemandFeatureView_pb2 import (
    OnDemandFeatureView as OnDemandFeatureViewProto,
)
from feast.protos.feast.core.StreamFeatureView_pb2 import (
    StreamFeatureView as StreamFeatureViewProto,
)
from feast.protos.feast.types.EntityKey_pb2 import EntityKey as EntityKeyProto
from feast.protos.feast.types.Value_pb2 import Value as ValueProto
from feast.types import Float32, Int64, String, UnixTimestamp
from feast.value_type import ValueType


class TestRemoteOnlineStoreRetrieveDocuments:
    """Test suite for retrieve_online_documents and retrieve_online_documents_v2 methods."""

    @pytest.fixture
    def remote_store(self):
        """Create a RemoteOnlineStore instance for testing."""
        return RemoteOnlineStore()

    @pytest.fixture
    def config(self):
        """Create a RepoConfig with RemoteOnlineStoreConfig."""
        return RepoConfig(
            project="test_project",
            online_store=RemoteOnlineStoreConfig(
                type="remote", path="http://localhost:6566"
            ),
            registry="dummy_registry",
        )

    @pytest.fixture
    def config_with_cert(self):
        """Create a RepoConfig with RemoteOnlineStoreConfig including TLS cert."""
        return RepoConfig(
            project="test_project",
            online_store=RemoteOnlineStoreConfig(
                type="remote", path="http://localhost:6566", cert="/path/to/cert.pem"
            ),
            registry="dummy_registry",
        )

    @pytest.fixture
    def feature_view(self):
        """Create a test FeatureView."""
        entity = Entity(
            name="user_id", description="User ID", value_type=ValueType.INT64
        )
        source = FileSource(path="test.parquet", timestamp_field="event_timestamp")
        return FeatureView(
            name="test_feature_view",
            entities=[entity],
            ttl=timedelta(days=1),
            schema=[
                Field(name="user_id", dtype=Int64),  # Entity field
                Field(name="feature1", dtype=String),
                Field(name="embedding", dtype=Float32),
            ],
            source=source,
        )

    @pytest.fixture
    def mock_successful_response(self):
        """Create a mock successful HTTP response for documents retrieval."""
        return {
            "metadata": {
                "feature_names": ["feature1", "embedding", "distance", "user_id"]
            },
            "results": [
                {
                    "values": ["test_value_1", "test_value_2"],
                    "statuses": ["PRESENT", "PRESENT"],
                },  # feature1
                {
                    "values": [[0.1, 0.2, 0.3], [0.4, 0.5, 0.6]],
                    "statuses": ["PRESENT", "PRESENT"],
                    "event_timestamps": [
                        "2023-01-01T00:00:00Z",
                        "2023-01-01T01:00:00Z",
                    ],
                },  # embedding
                {
                    "values": [0.85, 0.92],
                    "statuses": ["PRESENT", "PRESENT"],
                },  # distance
                {"values": [123, 456], "statuses": ["PRESENT", "PRESENT"]},  # user_id
            ],
        }

    @pytest.fixture
    def mock_successful_response_v2(self):
        """Create a mock successful HTTP response for documents retrieval v2."""
        return {
            "metadata": {"feature_names": ["user_id", "feature1"]},
            "results": [
                {"values": [123, 456], "statuses": ["PRESENT", "PRESENT"]},  # user_id
                {
                    "values": ["test_value_1", "test_value_2"],
                    "statuses": ["PRESENT", "PRESENT"],
                    "event_timestamps": [
                        "2023-01-01T00:00:00Z",
                        "2023-01-01T01:00:00Z",
                    ],
                },  # feature1
            ],
        }

    @patch("feast.infra.online_stores.remote.get_remote_online_documents")
    def test_retrieve_online_documents_success(
        self,
        mock_get_remote_online_documents,
        remote_store,
        config,
        feature_view,
        mock_successful_response,
    ):
        """Test successful retrieve_online_documents call."""
        # Setup mock response
        mock_response = Mock()
        mock_response.status_code = 200
        mock_response.text = json.dumps(mock_successful_response)
        mock_get_remote_online_documents.return_value = mock_response

        # Call the method
        result = remote_store.retrieve_online_documents(
            config=config,
            table=feature_view,
            requested_features=["feature1"],
            embedding=[0.1, 0.2, 0.3],
            top_k=2,
            distance_metric="L2",
        )

        # Verify the call was made correctly
        mock_get_remote_online_documents.assert_called_once()
        call_args = mock_get_remote_online_documents.call_args
        assert call_args[1]["config"] == config

        # Verify the request body dict is correct
        req_body = call_args[1]["req_body"]
        assert req_body["features"] == ["test_feature_view:feature1"]
        assert req_body["query"] == [0.1, 0.2, 0.3]
        assert req_body["top_k"] == 2
        assert req_body["distance_metric"] == "L2"

        # Verify the result
        assert len(result) == 2
        event_ts, entity_key_proto, feature_val, vector_value, distance_val = result[0]

        # Check event timestamp
        assert isinstance(event_ts, datetime)

        # Check that we got ValueProto objects
        assert isinstance(feature_val, ValueProto)
        assert isinstance(vector_value, ValueProto)
        assert isinstance(distance_val, ValueProto)

    @patch("feast.infra.online_stores.remote.get_remote_online_documents")
    def test_retrieve_online_documents_v2_success(
        self,
        mock_get_remote_online_documents,
        remote_store,
        config,
        feature_view,
        mock_successful_response_v2,
    ):
        """Test successful retrieve_online_documents_v2 call."""
        # Setup mock response
        mock_response = Mock()
        mock_response.status_code = 200
        mock_response.text = json.dumps(mock_successful_response_v2)
        mock_get_remote_online_documents.return_value = mock_response

        # Call the method
        result = remote_store.retrieve_online_documents_v2(
            config=config,
            table=feature_view,
            requested_features=["feature1"],
            embedding=[0.1, 0.2, 0.3],
            top_k=2,
            distance_metric="cosine",
            query_string="test query",
        )

        # Verify the call was made correctly
        mock_get_remote_online_documents.assert_called_once()
        call_args = mock_get_remote_online_documents.call_args
        assert call_args[1]["config"] == config

        # Verify the request body dict is correct
        req_body = call_args[1]["req_body"]
        assert req_body["features"] == ["test_feature_view:feature1"]
        assert req_body["query"] == [0.1, 0.2, 0.3]
        assert req_body["top_k"] == 2
        assert req_body["distance_metric"] == "cosine"
        assert req_body["query_string"] == "test query"
        assert req_body["api_version"] == 2

        # Verify the result
        assert len(result) == 2
        event_ts, entity_key_proto, feature_values_dict = result[0]

        # Check event timestamp
        assert isinstance(event_ts, datetime)

        # Check entity key proto
        assert isinstance(entity_key_proto, EntityKeyProto)

        # Check feature values dictionary
        assert isinstance(feature_values_dict, dict)
        assert "feature1" in feature_values_dict
        assert isinstance(feature_values_dict["feature1"], ValueProto)

    @patch("feast.infra.online_stores.remote.get_remote_online_documents")
    def test_retrieve_online_documents_with_cert(
        self,
        mock_get_remote_online_documents,
        remote_store,
        config_with_cert,
        feature_view,
        mock_successful_response,
    ):
        """Test retrieve_online_documents with TLS certificate."""
        # Setup mock response
        mock_response = Mock()
        mock_response.status_code = 200
        mock_response.text = json.dumps(mock_successful_response)
        mock_get_remote_online_documents.return_value = mock_response

        # Call the method
        result = remote_store.retrieve_online_documents(
            config=config_with_cert,
            table=feature_view,
            requested_features=["feature1"],
            embedding=[0.1, 0.2, 0.3],
            top_k=1,
        )

        # Verify the call was made
        mock_get_remote_online_documents.assert_called_once()
        assert len(result) == 2

    @patch("feast.infra.online_stores.remote.get_remote_online_documents")
    def test_retrieve_online_documents_error_response(
        self, mock_get_remote_online_documents, remote_store, config, feature_view
    ):
        """Test retrieve_online_documents with error response."""
        # Setup mock error response
        mock_response = Mock()
        mock_response.status_code = 500
        mock_response.text = "Internal Server Error"
        mock_get_remote_online_documents.return_value = mock_response

        # Call the method and expect RuntimeError
        with pytest.raises(
            RuntimeError,
            match="Unable to retrieve the online documents using feature server API",
        ):
            remote_store.retrieve_online_documents(
                config=config,
                table=feature_view,
                requested_features=["feature1"],
                embedding=[0.1, 0.2, 0.3],
                top_k=1,
            )

    @patch("feast.infra.online_stores.remote.get_remote_online_documents")
    def test_retrieve_online_documents_v2_error_response(
        self, mock_get_remote_online_documents, remote_store, config, feature_view
    ):
        """Test retrieve_online_documents_v2 with error response."""
        # Setup mock error response
        mock_response = Mock()
        mock_response.status_code = 404
        mock_response.text = "Not Found"
        mock_get_remote_online_documents.return_value = mock_response

        # Call the method and expect RuntimeError
        with pytest.raises(
            RuntimeError,
            match="Unable to retrieve the online documents using feature server API",
        ):
            remote_store.retrieve_online_documents_v2(
                config=config,
                table=feature_view,
                requested_features=["feature1"],
                embedding=[0.1, 0.2, 0.3],
                top_k=1,
            )

    def test_construct_online_documents_api_json_request(
        self, remote_store, feature_view
    ):
        """Test _construct_online_documents_api_json_request method."""
        result = remote_store._construct_online_documents_api_json_request(
            table=feature_view,
            requested_features=["feature1", "feature2"],
            embedding=[0.1, 0.2, 0.3],
            top_k=5,
            distance_metric="cosine",
        )

        assert result["features"] == [
            "test_feature_view:feature1",
            "test_feature_view:feature2",
        ]
        assert result["query"] == [0.1, 0.2, 0.3]
        assert result["top_k"] == 5
        assert result["distance_metric"] == "cosine"

    def test_construct_online_documents_v2_api_json_request(
        self, remote_store, feature_view
    ):
        """Test _construct_online_documents_v2_api_json_request method."""
        result = remote_store._construct_online_documents_v2_api_json_request(
            table=feature_view,
            requested_features=["feature1"],
            embedding=[0.1, 0.2],
            top_k=3,
            distance_metric="L2",
            query_string="test query",
            api_version=2,
        )

        assert result["features"] == ["test_feature_view:feature1"]
        assert result["query"] == [0.1, 0.2]
        assert result["top_k"] == 3
        assert result["distance_metric"] == "L2"
        assert result["query_string"] == "test query"
        assert result["api_version"] == 2

    def test_extract_requested_feature_value(self, remote_store):
        """Test _extract_requested_feature_value helper method."""
        response_json = {
            "results": [{"values": ["test_value"], "statuses": ["PRESENT"]}]
        }
        feature_name_to_index = {"feature1": 0}

        result = remote_store._extract_requested_feature_value(
            response_json, feature_name_to_index, ["feature1"], 0
        )
        assert isinstance(result, ValueProto)

    def test_is_feature_present(self, remote_store):
        """Test _is_feature_present helper method."""
        response_json = {"results": [{"statuses": ["PRESENT", "NOT_FOUND"]}]}

        assert remote_store._is_feature_present(response_json, 0, 0)
        assert not remote_store._is_feature_present(response_json, 0, 1)


class TestRemoteOnlineStoreGetOnlineFeatures:
    """Tests for RemoteOnlineStore.get_online_features to guard against
    drift from the base OnlineStore class and verify single-request batching."""

    @pytest.fixture
    def remote_store(self):
        return RemoteOnlineStore()

    @pytest.fixture
    def config(self):
        return RepoConfig(
            project="test_project",
            online_store=RemoteOnlineStoreConfig(
                type="remote", path="http://localhost:6566"
            ),
            registry="dummy_registry",
        )

    @pytest.fixture
    def server_response_json(self):
        return {
            "metadata": {"feature_names": ["user_id", "feature1", "feature2"]},
            "results": [
                {"values": [1001, 1002], "statuses": ["PRESENT", "PRESENT"]},
                {"values": [0.5, 0.6], "statuses": ["PRESENT", "PRESENT"]},
                {"values": ["a", "b"], "statuses": ["PRESENT", "NOT_FOUND"]},
            ],
        }

    # ── Signature compatibility ───────────────────────────────────────

    def test_signature_matches_base_class(self):
        """RemoteOnlineStore.get_online_features must accept at least the
        same parameters as OnlineStore.get_online_features so callers
        never hit a TypeError after an upstream signature change."""
        base_sig = inspect.signature(OnlineStore.get_online_features)
        remote_sig = inspect.signature(RemoteOnlineStore.get_online_features)

        base_params = set(base_sig.parameters.keys()) - {"self"}
        remote_params = set(remote_sig.parameters.keys()) - {"self"}

        missing = base_params - remote_params
        assert not missing, (
            f"RemoteOnlineStore.get_online_features is missing parameters "
            f"that the base class defines: {missing}"
        )

    def test_return_type_is_online_response(self):
        """Return annotation must remain OnlineResponse."""
        hints = inspect.get_annotations(RemoteOnlineStore.get_online_features)
        assert hints.get("return") is OnlineResponse

    # ── Single HTTP request ───────────────────────────────────────────

    @patch("feast.infra.online_stores.remote.get_remote_online_features")
    def test_single_http_call_with_feature_list(
        self, mock_get, remote_store, config, server_response_json
    ):
        """Passing a list of features should produce exactly one HTTP call
        with all features in the request body."""
        mock_resp = Mock()
        mock_resp.status_code = 200
        mock_resp.json.return_value = server_response_json
        mock_get.return_value = mock_resp

        features = ["fv1:feature1", "fv2:feature2"]
        entity_rows = [{"user_id": 1001}, {"user_id": 1002}]

        result = remote_store.get_online_features(
            config=config,
            features=features,
            entity_rows=entity_rows,
            registry=Mock(),
            project="test_project",
        )

        mock_get.assert_called_once()
        req_body = mock_get.call_args[1]["req_body"]
        assert req_body["features"] == features
        assert "feature_service" not in req_body
        assert req_body["entities"] == {"user_id": [1001, 1002]}
        assert isinstance(result, OnlineResponse)

    @patch("feast.infra.online_stores.remote.get_remote_online_features")
    def test_single_http_call_with_feature_service(
        self, mock_get, remote_store, config, server_response_json
    ):
        """Passing a FeatureService should send its name, not expand FVs."""
        mock_resp = Mock()
        mock_resp.status_code = 200
        mock_resp.json.return_value = server_response_json
        mock_get.return_value = mock_resp

        fs = Mock(spec=FeatureService)
        fs.name = "credit_scoring_v1"
        entity_rows = [{"user_id": 1001}]

        remote_store.get_online_features(
            config=config,
            features=fs,
            entity_rows=entity_rows,
            registry=Mock(),
            project="test_project",
        )

        mock_get.assert_called_once()
        req_body = mock_get.call_args[1]["req_body"]
        assert req_body["feature_service"] == "credit_scoring_v1"
        assert "features" not in req_body

    # ── Entity row format handling ────────────────────────────────────

    @patch("feast.infra.online_stores.remote.get_remote_online_features")
    def test_list_of_dicts_entity_rows(
        self, mock_get, remote_store, config, server_response_json
    ):
        """List-of-dicts entity rows should be converted to columnar."""
        mock_resp = Mock()
        mock_resp.status_code = 200
        mock_resp.json.return_value = server_response_json
        mock_get.return_value = mock_resp

        entity_rows = [{"user_id": 1}, {"user_id": 2}]
        remote_store.get_online_features(
            config=config,
            features=["fv:f1"],
            entity_rows=entity_rows,
            registry=Mock(),
            project="test_project",
        )

        req_body = mock_get.call_args[1]["req_body"]
        assert req_body["entities"] == {"user_id": [1, 2]}

    @patch("feast.infra.online_stores.remote.get_remote_online_features")
    def test_columnar_entity_rows(
        self, mock_get, remote_store, config, server_response_json
    ):
        """Columnar (dict-of-lists) entity rows should be passed through."""
        mock_resp = Mock()
        mock_resp.status_code = 200
        mock_resp.json.return_value = server_response_json
        mock_get.return_value = mock_resp

        entity_rows = {"user_id": [1, 2]}
        remote_store.get_online_features(
            config=config,
            features=["fv:f1"],
            entity_rows=entity_rows,
            registry=Mock(),
            project="test_project",
        )

        req_body = mock_get.call_args[1]["req_body"]
        assert req_body["entities"] == {"user_id": [1, 2]}

    # ── Response parsing ──────────────────────────────────────────────

    def test_build_online_response_present_values(self, remote_store):
        """_build_online_response_from_json should reconstruct an
        OnlineResponse with correct feature names and values."""
        resp_json = {
            "metadata": {"feature_names": ["user_id", "score"]},
            "results": [
                {"values": [101], "statuses": ["PRESENT"]},
                {"values": [0.95], "statuses": ["PRESENT"]},
            ],
        }

        result = remote_store._build_online_response_from_json(resp_json)
        assert isinstance(result, OnlineResponse)
        proto = result.proto
        assert list(proto.metadata.feature_names.val) == ["user_id", "score"]
        assert len(proto.results) == 2

    def test_build_online_response_null_values(self, remote_store):
        """Null values in the response should become empty ValueProto."""
        resp_json = {
            "metadata": {"feature_names": ["f1"]},
            "results": [
                {"values": [None], "statuses": ["NOT_FOUND"]},
            ],
        }

        result = remote_store._build_online_response_from_json(resp_json)
        proto = result.proto
        assert proto.results[0].values[0] == ValueProto()

    def test_build_online_response_status_mapping(self, remote_store):
        """All known status strings should map to correct FieldStatus enums."""
        from feast.protos.feast.serving.ServingService_pb2 import FieldStatus

        resp_json = {
            "metadata": {"feature_names": ["f1", "f2", "f3", "f4"]},
            "results": [
                {"values": [1], "statuses": ["PRESENT"]},
                {"values": [None], "statuses": ["NOT_FOUND"]},
                {"values": [None], "statuses": ["NULL_VALUE"]},
                {"values": [None], "statuses": ["OUTSIDE_MAX_AGE"]},
            ],
        }

        result = remote_store._build_online_response_from_json(resp_json)
        proto = result.proto
        assert proto.results[0].statuses[0] == FieldStatus.PRESENT
        assert proto.results[1].statuses[0] == FieldStatus.NOT_FOUND
        assert proto.results[2].statuses[0] == FieldStatus.NULL_VALUE
        assert proto.results[3].statuses[0] == FieldStatus.OUTSIDE_MAX_AGE

    def test_build_online_response_feature_view_metadata(self, remote_store):
        """feature_view_metadata returned by the server must be carried over
        to the reconstructed proto, so versioned reads work end-to-end."""
        resp_json = {
            "metadata": {
                "feature_names": ["user_id", "score"],
                "feature_view_metadata": [
                    {"name": "user_stats", "version": 2},
                    {"name": "user_profile"},
                ],
            },
            "results": [
                {"values": [101], "statuses": ["PRESENT"]},
                {"values": [0.95], "statuses": ["PRESENT"]},
            ],
        }

        result = remote_store._build_online_response_from_json(resp_json)
        fv_metadata = result.proto.metadata.feature_view_metadata
        assert [(m.name, m.version) for m in fv_metadata] == [
            ("user_stats", 2),
            ("user_profile", 0),
        ]

    def test_build_online_response_event_timestamps(self, remote_store):
        """Event timestamps sent by the feature server must be carried over,
        so include_event_timestamps works the same as with a local store."""
        from google.protobuf.timestamp_pb2 import Timestamp

        from feast.feature_server_utils import convert_response_to_dict
        from feast.protos.feast.serving.ServingService_pb2 import (
            FieldStatus,
            GetOnlineFeaturesResponse,
        )

        server_proto = GetOnlineFeaturesResponse()
        server_proto.metadata.feature_names.val.extend(["user_id", "score"])
        timestamps = [
            [Timestamp(), Timestamp()],
            [
                Timestamp(seconds=1767225600, nanos=0),
                Timestamp(seconds=1767225601, nanos=123456000),
            ],
        ]
        for ts_pair in timestamps:
            server_proto.results.append(
                GetOnlineFeaturesResponse.FeatureVector(
                    values=[ValueProto(), ValueProto()],
                    statuses=[FieldStatus.PRESENT, FieldStatus.PRESENT],
                    event_timestamps=ts_pair,
                )
            )
        resp_json = json.loads(json.dumps(convert_response_to_dict(server_proto)))

        result = remote_store._build_online_response_from_json(resp_json)

        for got, expected in zip(result.proto.results, timestamps):
            assert list(got.event_timestamps) == expected
        as_dict = result.to_dict(include_event_timestamps=True)
        assert as_dict["user_id__ts"] == [0, 0]
        assert as_dict["score__ts"] == [1767225600, 1767225601]
        df = result.to_df(include_event_timestamps=True)
        assert len(df) == 2
        assert list(df["score__ts"]) == [1767225600, 1767225601]

    # ── Error handling ────────────────────────────────────────────────

    @patch("feast.infra.online_stores.remote.get_remote_online_features")
    def test_non_200_raises_runtime_error(self, mock_get, remote_store, config):
        """Non-200 responses from the server should raise RuntimeError."""
        mock_resp = Mock()
        mock_resp.status_code = 500
        mock_resp.text = "Internal Server Error"
        mock_get.return_value = mock_resp

        with pytest.raises(RuntimeError, match="Failed to get online features"):
            remote_store.get_online_features(
                config=config,
                features=["fv:f1"],
                entity_rows=[{"user_id": 1}],
                registry=Mock(),
                project="test_project",
            )

    @patch("feast.infra.online_stores.remote.get_remote_online_features")
    def test_sequence_read_against_older_server_raises(
        self, mock_get, remote_store, config, server_response_json
    ):
        """A server that ignores sequence_length returns latest values without
        timestamp columns. That must fail instead of passing them on."""
        mock_resp = Mock()
        mock_resp.status_code = 200
        mock_resp.json.return_value = server_response_json
        mock_get.return_value = mock_resp

        with pytest.raises(RuntimeError, match="ignored sequence_length"):
            remote_store.get_online_features(
                config=config,
                features=["fv:f1"],
                entity_rows=[{"user_id": 1}],
                registry=Mock(),
                project="test_project",
                sequence_length=5,
            )

    # ── full_feature_names passthrough ────────────────────────────────

    @patch("feast.infra.online_stores.remote.get_remote_online_features")
    def test_full_feature_names_passed_to_server(
        self, mock_get, remote_store, config, server_response_json
    ):
        """full_feature_names should be forwarded in the request body."""
        mock_resp = Mock()
        mock_resp.status_code = 200
        mock_resp.json.return_value = server_response_json
        mock_get.return_value = mock_resp

        remote_store.get_online_features(
            config=config,
            features=["fv:f1"],
            entity_rows=[{"user_id": 1}],
            registry=Mock(),
            project="test_project",
            full_feature_names=True,
        )

        req_body = mock_get.call_args[1]["req_body"]
        assert req_body["full_feature_names"] is True

    @patch("feast.infra.online_stores.remote.get_remote_online_features")
    def test_version_metadata_passed_to_server(
        self, mock_get, remote_store, config, server_response_json
    ):
        """include_feature_view_version_metadata must be forwarded to the
        server so versioned reads work end-to-end."""
        mock_resp = Mock()
        mock_resp.status_code = 200
        mock_resp.json.return_value = server_response_json
        mock_get.return_value = mock_resp

        remote_store.get_online_features(
            config=config,
            features=["fv:f1"],
            entity_rows=[{"user_id": 1}],
            registry=Mock(),
            project="test_project",
            include_feature_view_version_metadata=True,
        )

        req_body = mock_get.call_args[1]["req_body"]
        assert req_body["include_feature_view_version_metadata"] is True

    @patch("feast.infra.online_stores.remote.get_remote_online_features")
    def test_all_base_class_params_forwarded(
        self, mock_get, remote_store, config, server_response_json
    ):
        """Every parameter that the server's GetOnlineFeaturesRequest
        accepts must appear in the request body when set."""
        mock_resp = Mock()
        mock_resp.status_code = 200
        mock_resp.json.return_value = server_response_json
        mock_get.return_value = mock_resp

        remote_store.get_online_features(
            config=config,
            features=["fv:f1"],
            entity_rows=[{"user_id": 1}],
            registry=Mock(),
            project="test_project",
            full_feature_names=True,
            include_feature_view_version_metadata=True,
        )

        req_body = mock_get.call_args[1]["req_body"]
        expected_keys = {
            "entities",
            "features",
            "full_feature_names",
            "include_feature_view_version_metadata",
        }
        assert expected_keys.issubset(req_body.keys()), (
            f"Missing keys in req_body: {expected_keys - req_body.keys()}"
        )


class TestProtoValueToTransportValue:
    """Tests for RemoteOnlineStore._proto_value_to_transport_value."""

    def test_unix_timestamp_val_returns_raw_int(self):
        """UnixTimestamp scalar should return the raw int64 epoch seconds."""
        proto_val = ValueProto(unix_timestamp_val=1700000000)
        result = RemoteOnlineStore._proto_value_to_transport_value(proto_val)
        assert result == 1700000000
        assert isinstance(result, int)

    def test_unix_timestamp_list_val_returns_int_list(self):
        """UnixTimestamp list should return a list of int64 epoch seconds."""
        proto_val = ValueProto()
        proto_val.unix_timestamp_list_val.val.extend([1700000000, 1700000001])
        result = RemoteOnlineStore._proto_value_to_transport_value(proto_val)
        assert result == [1700000000, 1700000001]
        assert all(isinstance(v, int) for v in result)

    def test_unix_timestamp_set_val_returns_flat_list(self):
        """UnixTimestamp set should return a list (not a set) of int64
        epoch seconds, so the value is JSON-serializable."""
        proto_val = ValueProto()
        proto_val.unix_timestamp_set_val.val.extend([1700000000, 1700000001])
        result = RemoteOnlineStore._proto_value_to_transport_value(proto_val)
        assert result == [1700000000, 1700000001]
        assert isinstance(result, list)

    def test_unix_timestamp_val_null_sentinel_returns_raw_int(self):
        """The NULL_TIMESTAMP sentinel should still be passed through as
        a raw int64 — it is up to the server to interpret it."""
        proto_val = ValueProto(unix_timestamp_val=-9223372036854775808)
        result = RemoteOnlineStore._proto_value_to_transport_value(proto_val)
        assert result == -9223372036854775808
        assert isinstance(result, int)

    def test_empty_proto_returns_none(self):
        """A ValueProto with no val set should return None."""
        proto_val = ValueProto()
        result = RemoteOnlineStore._proto_value_to_transport_value(proto_val)
        assert result is None


class TestRemoteOnlineStoreWriteBatch:
    """Tests for RemoteOnlineStore.online_write_batch."""

    @pytest.fixture
    def remote_store(self):
        return RemoteOnlineStore()

    @pytest.fixture
    def config(self):
        return RepoConfig(
            project="test_project",
            online_store=RemoteOnlineStoreConfig(
                type="remote", path="http://localhost:6566"
            ),
            registry="dummy_registry",
        )

    @pytest.fixture
    def feature_view(self):
        entity = Entity(
            name="user_id", description="User ID", value_type=ValueType.INT64
        )
        source = FileSource(path="test.parquet", timestamp_field="event_timestamp")
        return FeatureView(
            name="test_feature_view",
            entities=[entity],
            ttl=timedelta(days=1),
            schema=[
                Field(name="user_id", dtype=Int64),
                Field(name="feature1", dtype=String),
                Field(name="feature2", dtype=UnixTimestamp),
            ],
            source=source,
        )

    @patch("feast.infra.online_stores.remote.post_remote_online_write")
    def test_unix_timestamp_value_serialized_as_int(
        self, mock_post, remote_store, config, feature_view
    ):
        """online_write_batch should send int64 epoch seconds in the
        DataFrame for UnixTimestamp features."""
        mock_response = Mock()
        mock_response.status_code = 200
        mock_post.return_value = mock_response

        entity_key = EntityKeyProto(
            join_keys=["user_id"],
            entity_values=[ValueProto(int64_val=42)],
        )
        feature_values = {
            "feature1": ValueProto(string_val="hello"),
            "feature2": ValueProto(unix_timestamp_val=1700000000),
        }
        event_ts = datetime(2023, 11, 15, 0, 0, 0)
        created_ts = datetime(2023, 11, 14, 0, 0, 0)
        data = [(entity_key, feature_values, event_ts, created_ts)]

        remote_store.online_write_batch(
            config=config, table=feature_view, data=data, progress=None
        )

        mock_post.assert_called_once()
        req_body = mock_post.call_args[1]["req_body"]
        df = req_body["df"]

        # UnixTimestamp feature value must be a raw int, not a datetime
        assert df["feature2"] == [1700000000]
        assert isinstance(df["feature2"][0], int)

        # Other feature types should remain unchanged
        assert df["feature1"] == ["hello"]

        # Event timestamps should be ISO strings as before
        assert df["event_timestamp"] == ["2023-11-15T00:00:00"]

    @pytest.fixture
    def feature_view_custom_timestamps(self):
        """A feature view whose batch source uses non-default timestamp columns."""
        entity = Entity(
            name="user_id", description="User ID", value_type=ValueType.INT64
        )
        source = FileSource(
            path="test.parquet",
            timestamp_field="ingested_at",
            created_timestamp_column="created_at",
        )
        return FeatureView(
            name="test_feature_view",
            entities=[entity],
            ttl=timedelta(days=1),
            schema=[
                Field(name="user_id", dtype=Int64),
                Field(name="feature1", dtype=String),
            ],
            source=source,
        )

    @patch("feast.infra.online_stores.remote.post_remote_online_write")
    def test_timestamp_columns_use_batch_source_names(
        self, mock_post, remote_store, config, feature_view_custom_timestamps
    ):
        """The request body must label the timestamps with the batch source's
        configured column names, since that is how the server resolves them."""
        mock_response = Mock()
        mock_response.status_code = 200
        mock_post.return_value = mock_response

        data = [
            (
                EntityKeyProto(
                    join_keys=["user_id"], entity_values=[ValueProto(int64_val=42)]
                ),
                {"feature1": ValueProto(string_val="hello")},
                datetime(2023, 11, 15, 0, 0, 0),
                datetime(2023, 11, 14, 0, 0, 0),
            )
        ]

        remote_store.online_write_batch(
            config=config,
            table=feature_view_custom_timestamps,
            data=data,
            progress=None,
        )

        df = mock_post.call_args[1]["req_body"]["df"]
        assert df["ingested_at"] == ["2023-11-15T00:00:00"]
        assert df["created_at"] == ["2023-11-14T00:00:00"]

    @patch("feast.infra.online_stores.remote.post_remote_online_write")
    def test_write_batch_payload_round_trips_through_server_conversion(
        self, mock_post, remote_store, config, feature_view_custom_timestamps
    ):
        """The payload this client sends must be convertible by the server, which
        rebuilds the frame and calls `_convert_arrow_fv_to_proto` on it."""
        import pandas as pd
        import pyarrow as pa

        from feast.utils import _convert_arrow_fv_to_proto

        mock_response = Mock()
        mock_response.status_code = 200
        mock_post.return_value = mock_response

        event_ts = datetime(2023, 11, 15, 0, 0, 0)
        created_ts = datetime(2023, 11, 14, 0, 0, 0)
        data = [
            (
                EntityKeyProto(
                    join_keys=["user_id"], entity_values=[ValueProto(int64_val=42)]
                ),
                {"feature1": ValueProto(string_val="hello")},
                event_ts,
                created_ts,
            )
        ]

        remote_store.online_write_batch(
            config=config,
            table=feature_view_custom_timestamps,
            data=data,
            progress=None,
        )

        # Mirror the server: rebuild the frame and run the standard conversion.
        server_df = pd.DataFrame(mock_post.call_args[1]["req_body"]["df"])
        rows = _convert_arrow_fv_to_proto(
            pa.Table.from_pandas(server_df),
            feature_view_custom_timestamps,
            {"user_id": ValueType.INT64},
        )

        assert len(rows) == 1
        _, features, out_event_ts, out_created_ts = rows[0]
        assert features["feature1"].string_val == "hello"
        assert out_event_ts.replace(tzinfo=None) == event_ts
        assert out_created_ts.replace(tzinfo=None) == created_ts


class TestRemoteOnlineStoreUpdateInfra:
    @pytest.fixture
    def config(self):
        return RepoConfig(
            project="test_project",
            registry="dummy_registry",
            online_store=RemoteOnlineStoreConfig(path="http://localhost:6566"),
        )

    @pytest.fixture
    def entity(self):
        return Entity(name="user_id", value_type=ValueType.INT64)

    @pytest.fixture
    def feature_view(self, entity):
        return FeatureView(
            name="test_feature_view",
            entities=[entity],
            schema=[
                Field(name="user_id", dtype=Int64),
                Field(name="feature1", dtype=String),
            ],
            source=FileSource(path="test.parquet", timestamp_field="event_timestamp"),
        )

    def test_infra_object_round_trip(self, feature_view, entity):
        batch = BatchFeatureView(
            name="batch",
            entities=[entity],
            source=feature_view.batch_source,
            schema=feature_view.schema,
            online=True,
            udf=lambda df: df,
        )
        for original in (feature_view, entity, batch):
            decoded = decode_infra_object(encode_infra_object(original))
            assert type(decoded) is type(original)
            assert decoded.name == original.name
            if isinstance(original, FeatureView):
                assert decoded.schema == original.schema
                assert decoded.online == original.online
        assert decode_infra_object(encode_infra_object(batch)).udf is None

    def test_rejects_unsupported_types(self):
        with pytest.raises(ValueError, match="Cannot send"):
            encode_infra_object(object())
        with pytest.raises(ValueError, match="Unknown object type"):
            decode_infra_object({"type": "NotAFeastObject", "proto": ""})

    @pytest.mark.parametrize("type_name", ["FeatureView", "BatchFeatureView"])
    @pytest.mark.parametrize("transformed", [False, True])
    def test_authorization_uses_reconstructed_view_type(self, type_name, transformed):
        proto = FeatureViewProto()
        proto.spec.name = "new_view"
        proto.spec.tags["team"] = "features"
        if transformed:
            proto.spec.feature_transformation.SetInParent()
        authorize = Mock(side_effect=lambda identity: identity)
        identity = decode_infra_object(
            {
                "type": type_name,
                "proto": base64.b64encode(proto.SerializeToString()).decode("ascii"),
            },
            authorize=authorize,
        )
        assert type(identity) is (BatchFeatureView if transformed else FeatureView)
        assert identity.name == "new_view"
        assert identity.tags == identity.required_tags == {"team": "features"}
        authorize.assert_called_once_with(identity)

    @pytest.mark.parametrize("kind", ["StreamFeatureView", "OnDemandFeatureView"])
    def test_decode_never_executes_untrusted_udf(self, kind, tmp_path):
        marker = tmp_path / "must_not_exist"

        class Payload:
            def __reduce__(self):
                return os.mkdir, (str(marker),)

        if kind == "StreamFeatureView":
            proto = StreamFeatureViewProto()
            proto.spec.user_defined_function.body = pickle.dumps(Payload())
        else:
            proto = OnDemandFeatureViewProto()
            proto.spec.mode = "pandas"
            proto.spec.feature_transformation.user_defined_function.body_text = (
                f"import os\nos.mkdir(r'{marker}')\ndef fn(df):\n    return df\n"
            )
        proto.spec.name = "untrusted"
        try:
            decode_infra_object(
                {
                    "type": kind,
                    "proto": base64.b64encode(proto.SerializeToString()).decode(
                        "ascii"
                    ),
                }
            )
        except (ValueError, TypeError, TypeCheckError):
            pass  # Minimal protos may fail source validation after UDF decoding.
        assert not marker.exists(), "Client-supplied UDF executed during decode"

    @pytest.mark.parametrize("operation", ["update", "teardown"])
    def test_forwards_infra_objects(self, operation, config, feature_view, entity):
        args = (
            {"tables": [feature_view], "entities": [entity]}
            if operation == "teardown"
            else {
                "tables_to_keep": [feature_view],
                "tables_to_delete": [feature_view],
                "entities_to_keep": [entity],
                "entities_to_delete": [entity],
                "partial": True,
            }
        )
        with patch("feast.infra.online_stores.remote.post_remote_infra") as post:
            getattr(RemoteOnlineStore(), operation)(config=config, **args)
        post.assert_called_once()
        assert post.call_args.kwargs["endpoint"] == f"{operation}-infra"
        body = post.call_args.kwargs["req_body"]
        for key, objects in args.items():
            if key == "partial":
                assert body[key] is True
            else:
                assert [decode_infra_object(p).name for p in body[key]] == [
                    o.name for o in objects
                ]

    @pytest.mark.parametrize("operation", ["update", "teardown"])
    @pytest.mark.parametrize("cert", ["", "/path/to/cert.pem"])
    @pytest.mark.parametrize("status", [200, 503])
    def test_infra_http_request(self, operation, cert, status, config):
        config.online_store.cert = cert
        session = Mock()
        session.post.return_value = Mock(status_code=status, text="unavailable")
        kwargs = dict(
            session=session, config=config, endpoint=f"{operation}-infra", req_body={}
        )
        if status == 200:
            post_remote_infra.__wrapped__(**kwargs)
        else:
            with pytest.raises(
                RuntimeError, match=f"Unable to {operation} online store"
            ):
                post_remote_infra.__wrapped__(**kwargs)
        session.post.assert_called_once_with(
            f"http://localhost:6566/{operation}-infra",
            params={"project": config.project},
            json={},
            verify=cert or True,
        )


class TestRemoteOnlineStoreOnlineReadRequest:
    """Tests for RemoteOnlineStore._construct_online_read_api_json_request."""

    @pytest.fixture
    def remote_store(self) -> RemoteOnlineStore:
        return RemoteOnlineStore()

    @pytest.fixture
    def feature_view(self) -> FeatureView:
        driver = Entity(
            name="driver", join_keys=["driver_id"], value_type=ValueType.INT64
        )
        customer = Entity(
            name="customer", join_keys=["customer_id"], value_type=ValueType.STRING
        )
        source = FileSource(path="test.parquet", timestamp_field="event_timestamp")
        return FeatureView(
            name="test_feature_view",
            entities=[driver, customer],
            ttl=timedelta(days=1),
            schema=[
                Field(name="driver_id", dtype=Int64),
                Field(name="customer_id", dtype=String),
                Field(name="rate", dtype=Float32),
            ],
            source=source,
        )

    @staticmethod
    def _composite_key(driver_id: int, customer: ValueProto) -> EntityKeyProto:
        return EntityKeyProto(
            join_keys=["driver_id", "customer_id"],
            entity_values=[ValueProto(int64_val=driver_id), customer],
        )

    def test_null_join_key_value_serialized_as_none(
        self, remote_store: RemoteOnlineStore, feature_view: FeatureView
    ) -> None:
        """An unset join key value is sent as null and keeps its row position."""
        entity_keys = [
            self._composite_key(1001, ValueProto(string_val="a")),
            self._composite_key(1002, ValueProto()),
            self._composite_key(1003, ValueProto(string_val="c")),
        ]

        result = remote_store._construct_online_read_api_json_request(
            entity_keys, feature_view, ["rate"]
        )

        expected = {
            "driver_id": [1001, 1002, 1003],
            "customer_id": ["a", None, "c"],
        }
        assert result["entities"] == expected
        assert json.loads(json.dumps(result))["entities"] == expected

    def test_preserves_every_join_key(
        self, remote_store: RemoteOnlineStore, feature_view: FeatureView
    ) -> None:
        """A composite key gives one column per join key, in row order."""
        entity_keys = [
            self._composite_key(1003, ValueProto(string_val="b")),
            self._composite_key(1001, ValueProto(string_val="c")),
            self._composite_key(1002, ValueProto(string_val="a")),
        ]

        result = remote_store._construct_online_read_api_json_request(
            entity_keys, feature_view, ["rate"]
        )

        assert result["entities"] == {
            "driver_id": [1003, 1001, 1002],
            "customer_id": ["b", "c", "a"],
        }

    def test_single_join_key(
        self, remote_store: RemoteOnlineStore, feature_view: FeatureView
    ) -> None:
        entity_keys = [
            EntityKeyProto(
                join_keys=["driver_id"], entity_values=[ValueProto(int64_val=driver_id)]
            )
            for driver_id in (1001, 1002)
        ]

        result = remote_store._construct_online_read_api_json_request(
            entity_keys, feature_view, ["rate"]
        )

        assert result == {
            "features": ["test_feature_view:rate"],
            "entities": {"driver_id": [1001, 1002]},
        }

    def test_mismatched_join_keys_and_values_raises(
        self, remote_store: RemoteOnlineStore, feature_view: FeatureView
    ) -> None:
        entity_key = EntityKeyProto(
            join_keys=["driver_id", "customer_id"],
            entity_values=[ValueProto(int64_val=1001)],
        )

        with pytest.raises(ValueError, match=r"\b2 join keys.*\b1 value"):
            remote_store._construct_online_read_api_json_request(
                [entity_key], feature_view, ["rate"]
            )

    @pytest.mark.parametrize("composite_first", [True, False])
    def test_inconsistent_join_keys_across_rows_raises(
        self,
        composite_first: bool,
        remote_store: RemoteOnlineStore,
        feature_view: FeatureView,
    ) -> None:
        """Rows with different join keys would give columns of unequal length."""
        entity_keys = [
            self._composite_key(1001, ValueProto(string_val="a")),
            EntityKeyProto(
                join_keys=["driver_id"], entity_values=[ValueProto(int64_val=1002)]
            ),
        ]
        if not composite_first:
            entity_keys.reverse()

        with pytest.raises(ValueError, match="must have the same join keys"):
            remote_store._construct_online_read_api_json_request(
                entity_keys, feature_view, ["rate"]
            )

    def test_reordered_join_keys_across_rows_stay_aligned(
        self, remote_store: RemoteOnlineStore, feature_view: FeatureView
    ) -> None:
        entity_keys = [
            self._composite_key(1001, ValueProto(string_val="a")),
            EntityKeyProto(
                join_keys=["customer_id", "driver_id"],
                entity_values=[ValueProto(string_val="b"), ValueProto(int64_val=1002)],
            ),
        ]

        result = remote_store._construct_online_read_api_json_request(
            entity_keys, feature_view, ["rate"]
        )

        assert result["entities"] == {
            "driver_id": [1001, 1002],
            "customer_id": ["a", "b"],
        }

    def test_duplicate_join_key_in_row_raises(
        self, remote_store: RemoteOnlineStore, feature_view: FeatureView
    ) -> None:
        """A repeated join key would add two values to one column for one row."""
        entity_key = EntityKeyProto(
            join_keys=["driver_id", "driver_id"],
            entity_values=[ValueProto(int64_val=1001), ValueProto(int64_val=1002)],
        )

        with pytest.raises(ValueError, match="duplicate join keys"):
            remote_store._construct_online_read_api_json_request(
                [entity_key], feature_view, ["rate"]
            )

    @pytest.mark.parametrize(
        "value, expected",
        [
            (ValueProto(unix_timestamp_val=1700000000), 1700000000),
            (
                ValueProto(uuid_val="123e4567-e89b-12d3-a456-426614174000"),
                "123e4567-e89b-12d3-a456-426614174000",
            ),
        ],
        ids=["unix_timestamp", "uuid"],
    )
    def test_join_key_value_sent_as_raw_scalar(
        self,
        value: ValueProto,
        expected: int | str,
        remote_store: RemoteOnlineStore,
        feature_view: FeatureView,
    ) -> None:
        entity_key = EntityKeyProto(join_keys=["driver_id"], entity_values=[value])

        result = remote_store._construct_online_read_api_json_request(
            [entity_key], feature_view, ["rate"]
        )

        assert result["entities"] == {"driver_id": [expected]}
        assert type(result["entities"]["driver_id"][0]) is type(expected)


class TestRemoteOnlineStoreOnlineReadEventTimestamp:
    """Tests for the event timestamp returned by RemoteOnlineStore.online_read."""

    EPOCH = "1970-01-01T00:00:00Z"
    RATE_TS = "2026-01-02T03:04:05Z"
    TRIPS_TS = "2026-02-03T04:05:06Z"

    @pytest.fixture
    def remote_store(self) -> RemoteOnlineStore:
        return RemoteOnlineStore()

    @pytest.fixture
    def config(self) -> RepoConfig:
        return RepoConfig(
            project="test_project",
            online_store=RemoteOnlineStoreConfig(
                type="remote", path="http://localhost:6566"
            ),
            registry="dummy_registry",
        )

    @pytest.fixture
    def feature_view(self) -> FeatureView:
        driver = Entity(
            name="driver", join_keys=["driver_id"], value_type=ValueType.INT64
        )
        customer = Entity(
            name="customer", join_keys=["customer_id"], value_type=ValueType.STRING
        )
        source = FileSource(path="test.parquet", timestamp_field="event_timestamp")
        return FeatureView(
            name="test_feature_view",
            entities=[driver, customer],
            ttl=timedelta(days=1),
            schema=[
                Field(name="driver_id", dtype=Int64),
                Field(name="customer_id", dtype=String),
                Field(name="rate", dtype=Float32),
                Field(name="trips", dtype=Int64),
            ],
            source=source,
        )

    @pytest.fixture
    def entity_keys(self) -> list[EntityKeyProto]:
        return [
            EntityKeyProto(
                join_keys=["driver_id", "customer_id"],
                entity_values=[
                    ValueProto(int64_val=driver_id),
                    ValueProto(string_val=customer_id),
                ],
            )
            for driver_id, customer_id in ((1001, "a"), (1002, "b"))
        ]

    @staticmethod
    def _response(columns: dict[str, tuple[list, str]]) -> Mock:
        """Build a response from {name: (values, event timestamp)}."""
        body = {
            "metadata": {"feature_names": list(columns)},
            "results": [
                {
                    "values": values,
                    "statuses": ["PRESENT"] * len(values),
                    "event_timestamps": [event_ts] * len(values),
                }
                for values, event_ts in columns.values()
            ],
        }
        return Mock(status_code=200, text=json.dumps(body))

    @patch("feast.infra.online_stores.remote.get_remote_online_features")
    def test_event_ts_not_taken_from_entity_column(
        self,
        mock_get: Mock,
        remote_store: RemoteOnlineStore,
        config: RepoConfig,
        feature_view: FeatureView,
        entity_keys: list[EntityKeyProto],
    ) -> None:
        """Entity columns come first and carry the epoch as their timestamp."""
        mock_get.return_value = self._response(
            {
                "driver_id": ([1001, 1002], self.EPOCH),
                "customer_id": (["a", "b"], self.EPOCH),
                "rate": ([0.5, 0.75], self.RATE_TS),
            }
        )

        result = remote_store.online_read(config, feature_view, entity_keys, ["rate"])

        assert [values["rate"].float_val for _, values in result] == [0.5, 0.75]
        assert [ts for ts, _ in result] == [datetime.fromisoformat(self.RATE_TS)] * 2

    @pytest.mark.parametrize("response_order", [["rate", "trips"], ["trips", "rate"]])
    @pytest.mark.parametrize(
        "requested, expected_ts",
        [(["rate", "trips"], RATE_TS), (["trips", "rate"], TRIPS_TS)],
    )
    @patch("feast.infra.online_stores.remote.get_remote_online_features")
    def test_event_ts_uses_first_requested_feature(
        self,
        mock_get: Mock,
        requested: list[str],
        expected_ts: str,
        response_order: list[str],
        remote_store: RemoteOnlineStore,
        config: RepoConfig,
        feature_view: FeatureView,
        entity_keys: list[EntityKeyProto],
    ) -> None:
        features: dict[str, tuple[list, str]] = {
            "rate": ([0.5, 0.75], self.RATE_TS),
            "trips": ([10, 20], self.TRIPS_TS),
        }
        mock_get.return_value = self._response(
            {
                "driver_id": ([1001, 1002], self.EPOCH),
                "customer_id": (["a", "b"], self.EPOCH),
                **{name: features[name] for name in response_order},
            }
        )

        result = remote_store.online_read(config, feature_view, entity_keys, requested)

        assert [ts for ts, _ in result] == [datetime.fromisoformat(expected_ts)] * 2

    @pytest.mark.parametrize("requested", [None, []])
    @patch("feast.infra.online_stores.remote.get_remote_online_features")
    def test_event_ts_without_requested_features_uses_second_result(
        self,
        mock_get: Mock,
        requested: list[str] | None,
        remote_store: RemoteOnlineStore,
        config: RepoConfig,
        feature_view: FeatureView,
        entity_keys: list[EntityKeyProto],
    ) -> None:
        mock_get.return_value = self._response(
            {
                "driver_id": ([1001, 1002], self.EPOCH),
                "rate": ([0.5, 0.75], self.RATE_TS),
                "trips": ([10, 20], self.TRIPS_TS),
            }
        )

        result = remote_store.online_read(config, feature_view, entity_keys, requested)

        assert result == [(datetime.fromisoformat(self.RATE_TS), {})] * 2

    @patch("feast.infra.online_stores.remote.get_remote_online_features")
    def test_event_ts_is_none_when_requested_features_missing(
        self,
        mock_get: Mock,
        remote_store: RemoteOnlineStore,
        config: RepoConfig,
        feature_view: FeatureView,
        entity_keys: list[EntityKeyProto],
    ) -> None:
        """The timestamp of an unrelated column is not used as a fallback."""
        mock_get.return_value = self._response(
            {
                "driver_id": ([1001, 1002], self.EPOCH),
                "trips": ([10, 20], self.TRIPS_TS),
            }
        )

        result = remote_store.online_read(config, feature_view, entity_keys, ["rate"])

        assert result == [(None, {})] * 2

    @patch("feast.infra.online_stores.remote.get_remote_online_features")
    def test_event_ts_for_entityless_response(
        self,
        mock_get: Mock,
        remote_store: RemoteOnlineStore,
        config: RepoConfig,
        feature_view: FeatureView,
    ) -> None:
        """Without entity columns the feature is the first result."""
        mock_get.return_value = self._response({"rate": ([0.5], self.RATE_TS)})
        entity_key = EntityKeyProto(
            join_keys=["__dummy_id"], entity_values=[ValueProto(string_val="")]
        )

        result = remote_store.online_read(config, feature_view, [entity_key], ["rate"])

        assert [ts for ts, _ in result] == [datetime.fromisoformat(self.RATE_TS)]
