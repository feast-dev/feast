import inspect
import json
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock, patch

import pytest

from feast import Entity, FeatureView, Field, FileSource, RepoConfig
from feast.feature_service import FeatureService
from feast.infra.online_stores.online_store import OnlineStore
from feast.infra.online_stores.remote import RemoteOnlineStore, RemoteOnlineStoreConfig
from feast.online_response import OnlineResponse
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
    def test_retrieve_online_documents_v2_no_requested_features_gets_real_event_ts(
        self, mock_get_remote_online_documents, remote_store, config, feature_view
    ):
        """With no requested features, each row's event_ts must match the real "distance" column's own row, not a blank entity column or another row's timestamp."""
        mock_response = Mock()
        mock_response.status_code = 200
        mock_response.text = json.dumps(
            {
                "metadata": {"feature_names": ["distance", "user_id"]},
                "results": [
                    {
                        "values": [0.1, 0.2],
                        "statuses": ["PRESENT", "PRESENT"],
                        "event_timestamps": [
                            "2024-02-02T00:00:00Z",
                            "2024-02-02T01:00:00Z",
                        ],
                    },  # distance -- real timestamp
                    {
                        "values": [123, 456],
                        "statuses": ["PRESENT", "PRESENT"],
                        "event_timestamps": [
                            "1970-01-01T00:00:00Z",
                            "1970-01-01T00:00:00Z",
                        ],
                    },  # user_id -- blank entity timestamp
                ],
            }
        )
        mock_get_remote_online_documents.return_value = mock_response

        result = remote_store.retrieve_online_documents_v2(
            config=config,
            table=feature_view,
            requested_features=None,
            embedding=[0.1, 0.2, 0.3],
            top_k=2,
        )

        event_ts_0, _, _ = result[0]
        event_ts_1, _, _ = result[1]
        assert event_ts_0 == datetime(2024, 2, 2, 0, 0, 0, tzinfo=timezone.utc)
        assert event_ts_1 == datetime(2024, 2, 2, 1, 0, 0, tzinfo=timezone.utc)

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


class TestRemoteOnlineStoreOnlineRead:
    """Tests for _construct_online_read_api_json_request, _get_event_ts, and online_read."""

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
    def composite_key_feature_view(self):
        driver = Entity(name="driver_id", value_type=ValueType.INT64)
        customer = Entity(name="customer_id", value_type=ValueType.INT64)
        source = FileSource(path="test.parquet", timestamp_field="event_timestamp")
        return FeatureView(
            name="driver_customer_stats",
            entities=[driver, customer],
            ttl=timedelta(days=1),
            schema=[
                Field(name="driver_id", dtype=Int64),
                Field(name="customer_id", dtype=Int64),
                Field(name="conv_rate", dtype=Float32),
            ],
            source=source,
        )

    # ── _construct_online_read_api_json_request ───────────────────────

    def test_preserves_every_join_key(self, remote_store, composite_key_feature_view):
        entity_keys = [
            EntityKeyProto(
                join_keys=["driver_id", "customer_id"],
                entity_values=[
                    ValueProto(int64_val=1001),
                    ValueProto(int64_val=5001),
                ],
            ),
            EntityKeyProto(
                join_keys=["driver_id", "customer_id"],
                entity_values=[
                    ValueProto(int64_val=1002),
                    ValueProto(int64_val=5002),
                ],
            ),
        ]

        req_body = remote_store._construct_online_read_api_json_request(
            entity_keys, composite_key_feature_view, ["conv_rate"]
        )

        assert req_body["entities"] == {
            "driver_id": [1001, 1002],
            "customer_id": [5001, 5002],
        }

    def test_single_join_key_unchanged(self, remote_store, composite_key_feature_view):
        entity_keys = [
            EntityKeyProto(
                join_keys=["driver_id"], entity_values=[ValueProto(int64_val=1001)]
            ),
        ]

        req_body = remote_store._construct_online_read_api_json_request(
            entity_keys, composite_key_feature_view, ["conv_rate"]
        )

        assert req_body["entities"] == {"driver_id": [1001]}

    def test_unset_entity_value_becomes_none(
        self, remote_store, composite_key_feature_view
    ):
        """An unset proto value (WhichOneof returns None) maps to None."""
        entity_keys = [
            EntityKeyProto(
                join_keys=["driver_id", "customer_id"],
                entity_values=[ValueProto(int64_val=1001), ValueProto()],
            ),
        ]

        req_body = remote_store._construct_online_read_api_json_request(
            entity_keys, composite_key_feature_view, ["conv_rate"]
        )

        assert req_body["entities"] == {"driver_id": [1001], "customer_id": [None]}

    def test_unix_timestamp_join_key_sent_as_int(
        self, remote_store, composite_key_feature_view
    ):
        """A UnixTimestamp-typed join key must be sent as a raw int, not a
        non-JSON-serializable datetime."""
        entity_keys = [
            EntityKeyProto(
                join_keys=["driver_id", "as_of"],
                entity_values=[
                    ValueProto(int64_val=1001),
                    ValueProto(unix_timestamp_val=1700000000),
                ],
            ),
        ]

        req_body = remote_store._construct_online_read_api_json_request(
            entity_keys, composite_key_feature_view, ["conv_rate"]
        )

        assert req_body["entities"]["as_of"] == [1700000000]
        assert isinstance(req_body["entities"]["as_of"][0], int)
        json.dumps(req_body)  # must not raise

    def test_mismatched_join_keys_and_values_raises(
        self, remote_store, composite_key_feature_view
    ):
        too_few_values = [
            EntityKeyProto(
                join_keys=["driver_id", "customer_id"],
                entity_values=[ValueProto(int64_val=1001)],
            ),
        ]
        with pytest.raises(ValueError):
            remote_store._construct_online_read_api_json_request(
                too_few_values, composite_key_feature_view, ["conv_rate"]
            )

        too_few_keys = [
            EntityKeyProto(
                join_keys=["driver_id"],
                entity_values=[
                    ValueProto(int64_val=1001),
                    ValueProto(int64_val=5001),
                ],
            ),
        ]
        with pytest.raises(ValueError):
            remote_store._construct_online_read_api_json_request(
                too_few_keys, composite_key_feature_view, ["conv_rate"]
            )

    def test_equal_lengths_above_small_int_cache_do_not_raise(
        self, remote_store, composite_key_feature_view
    ):
        """The length check must use value equality, not identity."""
        n = 300
        matching = [
            EntityKeyProto(
                join_keys=[f"k{i}" for i in range(n)],
                entity_values=[ValueProto(int64_val=i) for i in range(n)],
            ),
        ]

        remote_store._construct_online_read_api_json_request(
            matching, composite_key_feature_view, ["conv_rate"]
        )  # must not raise

    # ── _get_event_ts ────────────────────────────────────────────────────

    def test_get_event_ts_none_when_requested_feature_has_no_timestamps(
        self, remote_store
    ):
        """A matched requested feature with no event_timestamps must return
        None rather than raise or fall back to a different column."""
        response_json = {
            "metadata": {"feature_names": ["driver_id", "conv_rate"]},
            "results": [
                {"values": [1001], "event_timestamps": ["1999-01-01T00:00:00Z"]},
                {"values": [0.5], "event_timestamps": []},
            ],
        }

        assert remote_store._get_event_ts(response_json, ["conv_rate"]) is None

    def test_get_event_ts_none_when_requested_feature_absent(self, remote_store):
        """No requested feature appearing in feature_names must return None, not a stale timestamp from results[1]."""
        response_json = {
            "metadata": {"feature_names": ["driver_id", "customer_id"]},
            "results": [
                {"values": [1001], "event_timestamps": ["1999-01-01T00:00:00Z"]},
                {"values": [5001], "event_timestamps": ["1999-01-01T00:00:00Z"]},
            ],
        }

        assert remote_store._get_event_ts(response_json, ["conv_rate"]) is None

    def test_get_event_ts_empty_requested_features_uses_legacy_fallback(
        self, remote_store
    ):
        """An empty requested_features list must behave like None, not silently return None."""
        response_json = {
            "metadata": {"feature_names": ["driver_id", "conv_rate"]},
            "results": [
                {"values": [1001], "event_timestamps": []},
                {"values": [0.5], "event_timestamps": ["2024-01-01T10:00:00Z"]},
            ],
        }

        assert remote_store._get_event_ts(response_json, []) == datetime(
            2024, 1, 1, 10, 0, 0, tzinfo=timezone.utc
        )

    def test_get_event_ts_skips_out_of_bounds_result_index(self, remote_store):
        """A matched feature name past the end of results must not raise IndexError."""
        response_json = {
            "metadata": {"feature_names": ["driver_id", "conv_rate"]},
            "results": [
                {"values": [1001], "event_timestamps": []},
            ],
        }

        assert remote_store._get_event_ts(response_json, ["conv_rate"]) is None

    def test_get_event_ts_none_metadata_must_not_raise(self, remote_store):
        """An explicit null metadata key must not raise AttributeError."""
        response_json = {
            "metadata": None,
            "results": [{"values": [1001], "event_timestamps": []}],
        }

        assert remote_store._get_event_ts(response_json, ["conv_rate"]) is None

    def test_get_event_ts_no_requested_features_single_result_is_none(
        self, remote_store
    ):
        """No requested_features and a single result must return None, not read results[1]."""
        response_json = {
            "metadata": {"feature_names": ["driver_id"]},
            "results": [
                {"values": [1001], "event_timestamps": ["2024-01-01T10:00:00Z"]}
            ],
        }

        assert remote_store._get_event_ts(response_json) is None

    def test_get_event_ts_no_requested_features_empty_results_is_none(
        self, remote_store
    ):
        """No requested_features and no results must return None."""
        assert remote_store._get_event_ts({"metadata": {}, "results": []}) is None

    # ── online_read round trip ──────────────────────────────────────────

    @patch("feast.infra.online_stores.remote.get_remote_online_features")
    def test_online_read_round_trip_with_composite_key(
        self, mock_get, remote_store, config, composite_key_feature_view
    ):
        """A composite key must preserve every join key and return the real feature's event timestamp, not an entity column's blank one."""
        mock_response = Mock()
        mock_response.status_code = 200
        mock_response.text = json.dumps(
            {
                "metadata": {
                    "feature_names": ["driver_id", "customer_id", "conv_rate"]
                },
                "results": [
                    {
                        "values": [1001, 1002],
                        "statuses": ["PRESENT", "PRESENT"],
                        "event_timestamps": [
                            "1970-01-01T00:00:00Z",
                            "1970-01-01T00:00:00Z",
                        ],
                    },
                    {
                        "values": [5001, 5002],
                        "statuses": ["PRESENT", "PRESENT"],
                        "event_timestamps": [
                            "1970-01-01T00:00:00Z",
                            "1970-01-01T00:00:00Z",
                        ],
                    },
                    {
                        "values": [0.5, 0.6],
                        "statuses": ["PRESENT", "PRESENT"],
                        "event_timestamps": [
                            "2024-01-01T10:00:00Z",
                            "2024-01-01T11:00:00Z",
                        ],
                    },
                ],
            }
        )
        mock_get.return_value = mock_response

        entity_keys = [
            EntityKeyProto(
                join_keys=["driver_id", "customer_id"],
                entity_values=[
                    ValueProto(int64_val=1001),
                    ValueProto(int64_val=5001),
                ],
            ),
            EntityKeyProto(
                join_keys=["driver_id", "customer_id"],
                entity_values=[
                    ValueProto(int64_val=1002),
                    ValueProto(int64_val=5002),
                ],
            ),
        ]

        result = remote_store.online_read(
            config=config,
            table=composite_key_feature_view,
            entity_keys=entity_keys,
            requested_features=["conv_rate"],
        )

        mock_get.assert_called_once()
        req_body = mock_get.call_args[1]["req_body"]
        assert req_body["entities"] == {
            "driver_id": [1001, 1002],
            "customer_id": [5001, 5002],
        }

        assert len(result) == 2
        event_ts_0, features_0 = result[0]
        event_ts_1, features_1 = result[1]
        assert event_ts_0 == datetime(2024, 1, 1, 10, 0, 0, tzinfo=timezone.utc)
        assert event_ts_1 == datetime(2024, 1, 1, 11, 0, 0, tzinfo=timezone.utc)
        assert features_0["conv_rate"].float_val == pytest.approx(0.5)
        assert features_1["conv_rate"].float_val == pytest.approx(0.6)
