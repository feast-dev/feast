import ast
import os
import tempfile
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest
from fastapi.testclient import TestClient

from feast import Entity, FeatureService, FeatureStore, FeatureView, Field, FileSource
from feast.api.registry.rest import rest_utils, search
from feast.api.registry.rest.rest_registry_server import RestRegistryServer
from feast.data_source import RequestSource
from feast.infra.offline_stores.file_source import SavedDatasetFileStorage
from feast.on_demand_feature_view import on_demand_feature_view
from feast.repo_config import RepoConfig
from feast.saved_dataset import SavedDataset
from feast.types import Float64, Int64
from feast.value_type import ValueType


@pytest.fixture
def fastapi_test_app():
    # Create temp registry and data directory
    tmp_dir = tempfile.TemporaryDirectory()
    registry_path = os.path.join(tmp_dir.name, "registry.db")

    # Create dummy parquet file (Feast requires valid sources)
    parquet_file_path = os.path.join(tmp_dir.name, "data.parquet")

    df = pd.DataFrame(
        {
            "user_id": [1, 2, 3],
            "age": [25, 30, 22],
            "income": [50000.0, 60000.0, 45000.0],
            "event_timestamp": pd.to_datetime(
                ["2024-01-01", "2024-01-02", "2024-01-03"]
            ),
        }
    )
    df.to_parquet(parquet_file_path)

    # Setup minimal repo config
    config = {
        "registry": registry_path,
        "project": "demo_project",
        "provider": "local",
        "offline_store": {"type": "file"},
        "online_store": {"type": "sqlite", "path": ":memory:"},
    }
    user_profile_source = FileSource(
        name="user_profile_source",
        path=parquet_file_path,
        event_timestamp_column="event_timestamp",
    )

    store = FeatureStore(config=RepoConfig.model_validate(config))
    user_id_entity = Entity(
        name="user_id", value_type=ValueType.INT64, description="User ID"
    )
    user_profile_feature_view = FeatureView(
        name="user_profile",
        entities=[user_id_entity],
        ttl=None,
        schema=[
            Field(name="age", dtype=Int64),
            Field(name="income", dtype=Float64),
        ],
        source=user_profile_source,
        tags={"environment": "production", "team": "ml", "version": "1.0"},
    )
    user_behavior_feature_view = FeatureView(
        name="user_behavior",
        entities=[user_id_entity],
        ttl=None,
        schema=[
            Field(name="click_count", dtype=Int64),
            Field(name="session_duration", dtype=Float64),
        ],
        source=user_profile_source,
        tags={"environment": "staging", "team": "analytics", "version": "2.0"},
    )

    user_preferences_feature_view = FeatureView(
        name="user_preferences",
        entities=[user_id_entity],
        ttl=None,
        schema=[
            Field(name="preferred_category", dtype=Int64),
            Field(name="engagement_score", dtype=Float64),
        ],
        source=user_profile_source,
        tags={"environment": "production", "team": "analytics", "version": "1.5"},
    )

    user_feature_service = FeatureService(
        name="user_service",
        features=[
            user_profile_feature_view,
            user_behavior_feature_view,
            user_preferences_feature_view,
        ],
    )

    # Create a saved dataset for testing
    saved_dataset_storage = SavedDatasetFileStorage(path=parquet_file_path)
    test_saved_dataset = SavedDataset(
        name="test_saved_dataset",
        features=["user_profile:age", "user_profile:income"],
        join_keys=["user_id"],
        storage=saved_dataset_storage,
        tags={"environment": "test", "version": "1.0"},
    )
    input_request = RequestSource(
        name="input_request_source",
        schema=[
            Field(name="request_feature", dtype=Float64),
        ],
    )

    @on_demand_feature_view(
        sources=[user_profile_feature_view, input_request],
        schema=[
            Field(name="combined_feature", dtype=Float64),
        ],
        description="On-demand feature view with request source for testing",
    )
    def test_on_demand_feature_view(features_df: pd.DataFrame) -> pd.DataFrame:
        df = pd.DataFrame()
        df["combined_feature"] = features_df["age"] + features_df["request_feature"]
        return df

    # Apply objects
    store.apply(
        [
            user_id_entity,
            user_profile_feature_view,
            user_behavior_feature_view,
            user_preferences_feature_view,
            user_feature_service,
            test_on_demand_feature_view,
        ]
    )
    store.registry.apply_saved_dataset(test_saved_dataset, "demo_project")

    # Build REST app with registered routes
    rest_server = RestRegistryServer(store)
    client = TestClient(rest_server.app)

    yield client

    tmp_dir.cleanup()


def test_entities_via_rest(fastapi_test_app):
    response = fastapi_test_app.get("/entities?project=demo_project")
    assert response.status_code == 200
    assert "entities" in response.json()
    response = fastapi_test_app.get("/entities/user_id?project=demo_project")
    assert response.status_code == 200
    data = response.json()
    assert data["spec"]["name"] == "user_id"
    # Check featureDefinition
    assert "featureDefinition" in data
    code = data["featureDefinition"]
    assert code
    assert "Entity" in code
    assert "user_id" in code
    try:
        ast.parse(code)
    except SyntaxError as e:
        pytest.fail(f"featureDefinition is not valid Python: {e}")


def test_feature_views_via_rest(fastapi_test_app):
    response = fastapi_test_app.get("/feature_views?project=demo_project")
    assert response.status_code == 200
    assert "featureViews" in response.json()
    response = fastapi_test_app.get("/feature_views/user_profile?project=demo_project")
    assert response.status_code == 200
    data = response.json()
    assert data["spec"]["name"] == "user_profile"
    # Check featureDefinition
    assert "featureDefinition" in data
    code = data["featureDefinition"]
    assert code
    assert "FeatureView" in code
    assert "user_profile" in code
    try:
        ast.parse(code)
    except SyntaxError as e:
        pytest.fail(f"featureDefinition is not valid Python: {e}")


def test_feature_views_type_field_via_rest(fastapi_test_app):
    """Test that the type field is correctly populated for feature views."""
    # Test list endpoint
    response = fastapi_test_app.get("/feature_views?project=demo_project")
    assert response.status_code == 200
    data = response.json()
    assert "featureViews" in data

    # Verify all feature views have a type field
    for fv in data["featureViews"]:
        assert "type" in fv
        assert fv["type"] is not None
        assert fv["type"] in ["featureView", "onDemandFeatureView"]

    # Test single endpoint
    response = fastapi_test_app.get("/feature_views/user_profile?project=demo_project")
    assert response.status_code == 200
    data = response.json()
    assert "type" in data
    assert data["type"] == "featureView"
    assert data["spec"]["name"] == "user_profile"


def test_feature_views_spec_project_via_rest(fastapi_test_app):
    """Test that spec.project is populated on every feature view endpoint."""
    response = fastapi_test_app.get("/feature_views?project=demo_project")
    assert response.status_code == 200
    for fv in response.json()["featureViews"]:
        assert fv["spec"]["project"] == "demo_project"

    response = fastapi_test_app.get("/feature_views/user_profile?project=demo_project")
    assert response.status_code == 200
    assert response.json()["spec"]["project"] == "demo_project"

    response = fastapi_test_app.get("/feature_views/all")
    assert response.status_code == 200
    feature_views = response.json()["featureViews"]
    assert feature_views
    for fv in feature_views:
        assert fv["project"] == "demo_project"
        assert fv["spec"]["project"] == "demo_project"


def test_feature_views_entity_filtering_via_rest(fastapi_test_app):
    """Test that feature views can be filtered by entity."""
    response = fastapi_test_app.get("/feature_views?project=demo_project")
    assert response.status_code == 200
    data = response.json()
    assert "featureViews" in data
    all_feature_views = data["featureViews"]

    response = fastapi_test_app.get("/feature_views?project=demo_project&entity=user")
    assert response.status_code == 200
    data = response.json()
    assert "featureViews" in data
    filtered_feature_views = data["featureViews"]

    assert len(filtered_feature_views) <= len(all_feature_views)

    for fv in filtered_feature_views:
        if "spec" in fv and "entities" in fv["spec"]:
            assert "user" in fv["spec"]["entities"]

    response = fastapi_test_app.get(
        "/feature_views?project=demo_project&entity=nonexistent_entity"
    )
    assert response.status_code == 200
    data = response.json()
    assert "featureViews" in data
    assert len(data["featureViews"]) == 0


def test_feature_views_comprehensive_filtering_via_rest(fastapi_test_app):
    """Test that feature views can be filtered by multiple criteria."""
    response = fastapi_test_app.get("/feature_views?project=demo_project")
    assert response.status_code == 200
    data = response.json()
    assert "featureViews" in data
    all_feature_views = data["featureViews"]

    response = fastapi_test_app.get("/feature_views?project=demo_project&feature=age")
    assert response.status_code == 200
    data = response.json()
    assert "featureViews" in data
    feature_filtered_views = data["featureViews"]
    assert len(feature_filtered_views) <= len(all_feature_views)

    response = fastapi_test_app.get(
        "/feature_views?project=demo_project&data_source=user_profile_source"
    )
    assert response.status_code == 200
    data = response.json()
    assert "featureViews" in data
    data_source_filtered_views = data["featureViews"]
    assert len(data_source_filtered_views) <= len(all_feature_views)

    # Test filtering on-demand feature views by request source data source
    response = fastapi_test_app.get(
        "/feature_views?project=demo_project&data_source=input_request_source"
    )
    assert response.status_code == 200
    data = response.json()
    assert "featureViews" in data
    odfv_data_source_filtered_views = data["featureViews"]

    # Should find the on-demand feature view that uses the request source
    assert len(odfv_data_source_filtered_views) > 0
    odfv_found = False
    for fv in odfv_data_source_filtered_views:
        if fv["type"] == "onDemandFeatureView":
            odfv_found = True
            break
    assert odfv_found, (
        "On-demand feature view should be found when filtering by request source data source"
    )

    response = fastapi_test_app.get(
        "/feature_views?project=demo_project&feature_service=user_service"
    )
    assert response.status_code == 200
    data = response.json()
    assert "featureViews" in data
    feature_service_filtered_views = data["featureViews"]
    assert len(feature_service_filtered_views) <= len(all_feature_views)

    response = fastapi_test_app.get(
        "/feature_views?project=demo_project&entity=user&feature=age"
    )
    assert response.status_code == 200
    data = response.json()
    assert "featureViews" in data
    combined_filtered_views = data["featureViews"]
    assert len(combined_filtered_views) <= len(all_feature_views)

    response = fastapi_test_app.get(
        "/feature_views?project=demo_project&feature=nonexistent_feature"
    )
    assert response.status_code == 200
    data = response.json()
    assert "featureViews" in data
    assert len(data["featureViews"]) == 0

    response = fastapi_test_app.get(
        "/feature_views?project=demo_project&data_source=nonexistent_source"
    )
    assert response.status_code == 200
    data = response.json()
    assert "featureViews" in data
    assert len(data["featureViews"]) == 0

    response = fastapi_test_app.get(
        "/feature_views?project=demo_project&feature_service=nonexistent_service"
    )
    assert response.status_code == 200
    data = response.json()
    assert "featureViews" in data
    assert len(data["featureViews"]) == 0

    response = fastapi_test_app.get(
        "/feature_views?project=demo_project&feature_service=restricted_feature_service"
    )
    assert response.status_code == 200
    data = response.json()
    assert "featureViews" in data
    assert len(data["featureViews"]) == 0


def test_feature_views_updated_since_via_rest(fastapi_test_app):
    """Test that feature views can be filtered by updated_since timestamp."""
    # A timestamp in the past should return all feature views
    response = fastapi_test_app.get(
        "/feature_views?project=demo_project&updated_since=2000-01-01T00:00:00Z"
    )
    assert response.status_code == 200
    data = response.json()
    assert "featureViews" in data
    all_count = len(data["featureViews"])
    assert all_count > 0

    # A timestamp far in the future should return no feature views
    response = fastapi_test_app.get(
        "/feature_views?project=demo_project&updated_since=2999-01-01T00:00:00Z"
    )
    assert response.status_code == 200
    data = response.json()
    assert "featureViews" in data
    assert len(data["featureViews"]) == 0

    # Without updated_since returns the same count as the past-timestamp query
    response = fastapi_test_app.get("/feature_views?project=demo_project")
    assert response.status_code == 200
    data = response.json()
    assert len(data["featureViews"]) == all_count


def test_feature_services_via_rest(fastapi_test_app):
    response = fastapi_test_app.get("/feature_services?project=demo_project")
    assert response.status_code == 200
    assert "featureServices" in response.json()
    response = fastapi_test_app.get(
        "/feature_services/user_service?project=demo_project"
    )
    assert response.status_code == 200
    data = response.json()
    assert data["spec"]["name"] == "user_service"
    # Check featureDefinition
    assert "featureDefinition" in data
    code = data["featureDefinition"]
    assert code
    assert "FeatureService" in code
    assert "user_service" in code
    try:
        ast.parse(code)
    except SyntaxError as e:
        pytest.fail(f"featureDefinition is not valid Python: {e}")


def test_feature_services_feature_view_filtering_via_rest(fastapi_test_app):
    """Test that feature services can be filtered by feature view name."""
    response = fastapi_test_app.get("/feature_services?project=demo_project")
    assert response.status_code == 200
    data = response.json()
    assert "featureServices" in data
    all_feature_services = data["featureServices"]

    response = fastapi_test_app.get(
        "/feature_services?project=demo_project&feature_view=user_profile"
    )
    assert response.status_code == 200
    data = response.json()
    assert "featureServices" in data
    filtered_feature_services = data["featureServices"]

    assert len(filtered_feature_services) <= len(all_feature_services)

    for fs in filtered_feature_services:
        if "spec" in fs and "featureViewProjections" in fs["spec"]:
            feature_view_names = [
                fvp["name"] for fvp in fs["spec"]["featureViewProjections"]
            ]
            assert "user_profile" in feature_view_names

    response = fastapi_test_app.get(
        "/feature_services?project=demo_project&feature_view=nonexistent_feature_view"
    )
    assert response.status_code == 200
    data = response.json()
    assert "featureServices" in data
    assert len(data["featureServices"]) == 0


def test_data_sources_via_rest(fastapi_test_app):
    response = fastapi_test_app.get("/data_sources?project=demo_project")
    assert "dataSources" in response.json()
    response = fastapi_test_app.get(
        "/data_sources/user_profile_source?project=demo_project"
    )
    assert response.status_code == 200
    data = response.json()
    assert data["name"] == "user_profile_source"
    # Check featureDefinition
    assert "featureDefinition" in data
    code = data["featureDefinition"]
    assert code
    assert "FileSource" in code
    assert "user_profile_source" in code
    try:
        ast.parse(code)
    except SyntaxError as e:
        pytest.fail(f"featureDefinition is not valid Python: {e}")


def test_data_source_validate_via_rest(fastapi_test_app):
    valid_statuses = {"success", "failed", "not_applicable", "unavailable"}

    # Request sources have no external connection to test.
    response = fastapi_test_app.post(
        "/data_sources/input_request_source/validate?project=demo_project"
    )
    assert response.status_code == 200
    data = response.json()
    assert data["name"] == "input_request_source"
    assert data["project"] == "demo_project"
    assert data["status"] == "not_applicable"
    assert "message" in data
    assert "testedAt" in data

    # A batch (file) source returns a concrete pass/fail result.
    response = fastapi_test_app.post(
        "/data_sources/user_profile_source/validate?project=demo_project"
    )
    assert response.status_code == 200
    data = response.json()
    assert data["name"] == "user_profile_source"
    assert data["status"] in valid_statuses
    assert "message" in data
    assert "testedAt" in data
    if data["status"] == "success":
        assert isinstance(data.get("columns"), list)

    # Unknown data source -> 404.
    response = fastapi_test_app.post(
        "/data_sources/nonexistent_source/validate?project=demo_project"
    )
    assert response.status_code == 404


def test_projects_via_rest(fastapi_test_app):
    response = fastapi_test_app.get("/projects")
    assert response.status_code == 200
    assert isinstance(response.json()["projects"], list)
    response = fastapi_test_app.get("/projects/demo_project")
    assert response.status_code == 200
    assert response.json()["spec"]["name"] == "demo_project"


def test_permissions_via_rest(fastapi_test_app):
    response = fastapi_test_app.get("/permissions?project=demo_project")
    assert response.status_code == 200


def test_lineage_registry_via_rest(fastapi_test_app):
    """Test the /lineage/registry endpoint."""
    response = fastapi_test_app.get("/lineage/registry?project=demo_project")
    assert response.status_code == 200

    data = response.json()
    assert "relationships" in data
    assert "indirect_relationships" in data
    assert isinstance(data["relationships"], list)
    assert isinstance(data["indirect_relationships"], list)


def test_lineage_registry_with_filters_via_rest(fastapi_test_app):
    """Test the /lineage/registry endpoint with filters."""
    response = fastapi_test_app.get(
        "/lineage/registry?project=demo_project&filter_object_type=featureView"
    )
    assert response.status_code == 200

    response = fastapi_test_app.get(
        "/lineage/registry?project=demo_project&filter_object_type=featureView&filter_object_name=user_profile"
    )
    assert response.status_code == 200


def test_object_relationships_via_rest(fastapi_test_app):
    """Test the /lineage/objects/{object_type}/{object_name} endpoint."""
    response = fastapi_test_app.get(
        "/lineage/objects/featureView/user_profile?project=demo_project"
    )
    assert response.status_code == 200

    data = response.json()
    assert "relationships" in data
    assert isinstance(data["relationships"], list)


def test_object_relationships_with_indirect_via_rest(fastapi_test_app):
    """Test the object relationships endpoint with indirect relationships."""
    response = fastapi_test_app.get(
        "/lineage/objects/featureView/user_profile?project=demo_project&include_indirect=true"
    )
    assert response.status_code == 200

    data = response.json()
    assert "relationships" in data
    assert isinstance(data["relationships"], list)


def test_object_relationships_invalid_type_via_rest(fastapi_test_app):
    """Test the object relationships endpoint with invalid object type."""
    response = fastapi_test_app.get(
        "/lineage/objects/invalidType/some_name?project=demo_project"
    )
    assert response.status_code == 422

    data = response.json()
    assert "status_code" in data
    assert data["status_code"] == 422
    assert "detail" in data
    assert "Invalid object_type" in data["detail"]
    assert "error_type" in data
    assert data["error_type"] == "ValueError"


def test_complete_registry_data_via_rest(fastapi_test_app):
    """Test the /lineage/complete endpoint."""
    response = fastapi_test_app.get("/lineage/complete?project=demo_project")
    assert response.status_code == 200

    data = response.json()

    assert "project" in data
    assert data["project"] == "demo_project"
    assert "objects" in data
    assert "relationships" in data
    assert "indirectRelationships" in data

    objects = data["objects"]
    assert "entities" in objects
    assert "dataSources" in objects
    assert "featureViews" in objects
    assert "featureServices" in objects

    assert isinstance(objects["entities"], list)
    assert isinstance(objects["dataSources"], list)
    assert isinstance(objects["featureViews"], list)
    assert isinstance(objects["featureServices"], list)


def test_complete_registry_data_cache_control_via_rest(fastapi_test_app):
    """Test the /lineage/complete endpoint with cache control."""
    response = fastapi_test_app.get(
        "/lineage/complete?project=demo_project&allow_cache=false"
    )
    assert response.status_code == 200

    data = response.json()
    assert "project" in data
    response = fastapi_test_app.get(
        "/lineage/complete?project=demo_project&allow_cache=true"
    )
    assert response.status_code == 200


def test_lineage_endpoint_error_handling(fastapi_test_app):
    """Test error handling in lineage endpoints."""
    # Test missing project parameter
    response = fastapi_test_app.get("/lineage/registry")
    assert response.status_code == 422  # Validation error

    data = response.json()
    assert "status_code" in data
    assert data["status_code"] == 422
    assert "detail" in data
    assert "error_type" in data
    assert data["error_type"] == "RequestValidationError"

    # Test invalid project
    response = fastapi_test_app.get("/lineage/registry?project=nonexistent_project")
    # Should still return 200 but with empty results
    assert response.status_code == 200

    # Test object relationships with missing parameters
    response = fastapi_test_app.get("/lineage/objects/featureView/test_fv")
    assert response.status_code == 422  # Missing required project parameter

    data = response.json()
    assert "status_code" in data
    assert data["status_code"] == 422
    assert "detail" in data
    assert "error_type" in data
    assert data["error_type"] == "RequestValidationError"


def test_saved_datasets_via_rest(fastapi_test_app):
    # Test list saved datasets endpoint
    response = fastapi_test_app.get("/saved_datasets?project=demo_project")
    assert response.status_code == 200
    response_data = response.json()
    assert "savedDatasets" in response_data
    assert isinstance(response_data["savedDatasets"], list)
    assert len(response_data["savedDatasets"]) == 1

    saved_dataset = response_data["savedDatasets"][0]
    assert saved_dataset["spec"]["name"] == "test_saved_dataset"
    assert "user_profile:age" in saved_dataset["spec"]["features"]
    assert "user_profile:income" in saved_dataset["spec"]["features"]
    assert "user_id" in saved_dataset["spec"]["joinKeys"]
    assert saved_dataset["spec"]["tags"]["environment"] == "test"
    assert saved_dataset["spec"]["tags"]["version"] == "1.0"

    # Test get specific saved dataset endpoint
    response = fastapi_test_app.get(
        "/saved_datasets/test_saved_dataset?project=demo_project"
    )
    assert response.status_code == 200
    response_data = response.json()
    assert response_data["spec"]["name"] == "test_saved_dataset"
    assert "user_profile:age" in response_data["spec"]["features"]
    assert "user_profile:income" in response_data["spec"]["features"]

    # Test with allow_cache parameter
    response = fastapi_test_app.get(
        "/saved_datasets/test_saved_dataset?project=demo_project&allow_cache=false"
    )
    assert response.status_code == 200
    assert response.json()["spec"]["name"] == "test_saved_dataset"

    # Test with tags filter
    response = fastapi_test_app.get(
        "/saved_datasets?project=demo_project&tags=environment:test"
    )
    assert response.status_code == 200
    assert len(response.json()["savedDatasets"]) == 1

    # Test with non-matching tags filter
    response = fastapi_test_app.get(
        "/saved_datasets?project=demo_project&tags=environment:production"
    )
    assert response.status_code == 200
    assert len(response.json()["savedDatasets"]) == 0

    # Test with multiple tags filter
    response = fastapi_test_app.get(
        "/saved_datasets?project=demo_project&tags=environment:test&tags=version:1.0"
    )
    assert response.status_code == 200
    assert len(response.json()["savedDatasets"]) == 1

    # Test non-existent saved dataset
    response = fastapi_test_app.get("/saved_datasets/non_existent?project=demo_project")
    assert response.status_code == 404

    data = response.json()
    assert "status_code" in data
    assert data["status_code"] == 404
    assert "detail" in data
    assert "error_type" in data
    assert data["error_type"] == "FeastObjectNotFoundException"

    # Test missing project parameter
    response = fastapi_test_app.get("/saved_datasets/test_saved_dataset")
    assert (
        response.status_code == 422
    )  # Unprocessable Entity for missing required query param

    data = response.json()
    assert "status_code" in data
    assert data["status_code"] == 422
    assert "detail" in data
    assert "error_type" in data
    assert data["error_type"] == "RequestValidationError"


def test_saved_dataset_preview_without_event_range_via_rest(fastapi_test_app):
    response = fastapi_test_app.get(
        "/saved_datasets/test_saved_dataset?project=demo_project"
    )
    storage_path = response.json()["spec"]["storage"]["fileStorage"]["uri"]

    # Registering existing storage stores no event range, and editing the
    # dataset registers it again with allow_override.
    payload = {
        "name": "registered_dataset",
        "project": "demo_project",
        "features": ["user_profile:age", "user_profile:income"],
        "join_keys": ["user_id"],
        "storage_path": storage_path,
    }
    response = fastapi_test_app.post("/saved_datasets", json=payload)
    assert response.status_code == 200
    payload.update(description="Edited description", allow_override=True)
    response = fastapi_test_app.post("/saved_datasets", json=payload)
    assert response.status_code == 200

    response = fastapi_test_app.get(
        "/saved_datasets/registered_dataset?project=demo_project"
    )
    assert response.status_code == 200
    meta = response.json()["meta"]
    assert "minEventTimestamp" not in meta
    assert "maxEventTimestamp" not in meta

    response = fastapi_test_app.get(
        "/saved_datasets/data/registered_dataset?project=demo_project"
    )
    assert response.status_code == 200
    data = response.json()
    assert data["total_rows"] == 3
    assert sorted(row["user_id"] for row in data["rows"]) == [1, 2, 3]


@pytest.fixture
def fastapi_test_app_with_multiple_objects():
    """Test app with multiple objects for pagination and sorting tests."""
    tmp_dir = tempfile.TemporaryDirectory()
    registry_path = os.path.join(tmp_dir.name, "registry.db")

    parquet_file_path = os.path.join(tmp_dir.name, "data.parquet")

    df = pd.DataFrame(
        {
            "user_id": [1, 2, 3],
            "age": [25, 30, 22],
            "income": [50000.0, 60000.0, 45000.0],
            "event_timestamp": pd.to_datetime(
                ["2024-01-01", "2024-01-02", "2024-01-03"]
            ),
        }
    )
    df.to_parquet(parquet_file_path)
    config = {
        "registry": registry_path,
        "project": "demo_project",
        "provider": "local",
        "offline_store": {"type": "file"},
        "online_store": {"type": "sqlite", "path": ":memory:"},
    }

    store = FeatureStore(config=RepoConfig.model_validate(config))

    # Create multiple entities for testing
    entities = [
        Entity(name="user_id", value_type=ValueType.INT64, description="User ID"),
        Entity(
            name="customer_id", value_type=ValueType.INT64, description="Customer ID"
        ),
        Entity(name="product_id", value_type=ValueType.INT64, description="Product ID"),
        Entity(name="order_id", value_type=ValueType.INT64, description="Order ID"),
        Entity(name="session_id", value_type=ValueType.INT64, description="Session ID"),
    ]

    data_sources = [
        FileSource(
            name="user_profile_source",
            path=parquet_file_path,
            event_timestamp_column="event_timestamp",
        ),
        FileSource(
            name="customer_data_source",
            path=parquet_file_path,
            event_timestamp_column="event_timestamp",
        ),
        FileSource(
            name="product_catalog_source",
            path=parquet_file_path,
            event_timestamp_column="event_timestamp",
        ),
    ]

    feature_views = [
        FeatureView(
            name="user_profile",
            entities=[entities[0]],
            ttl=None,
            schema=[
                Field(name="age", dtype=Int64),
                Field(name="income", dtype=Float64),
            ],
            source=data_sources[0],
        ),
        FeatureView(
            name="customer_features",
            entities=[entities[1]],
            ttl=None,
            schema=[
                Field(name="age", dtype=Int64),
            ],
            source=data_sources[1],
        ),
        FeatureView(
            name="product_features",
            entities=[entities[2]],
            ttl=None,
            schema=[
                Field(name="income", dtype=Float64),
            ],
            source=data_sources[2],
        ),
    ]

    feature_services = [
        FeatureService(
            name="user_service",
            features=[feature_views[0]],
        ),
        FeatureService(
            name="customer_service",
            features=[feature_views[1]],
        ),
        FeatureService(
            name="analytics_service",
            features=[feature_views[0], feature_views[1]],
        ),
    ]

    saved_datasets = [
        SavedDataset(
            name="dataset_alpha",
            features=["user_profile:age"],
            join_keys=["user_id"],
            storage=SavedDatasetFileStorage(path=parquet_file_path),
            tags={"environment": "test", "version": "1.0"},
        ),
        SavedDataset(
            name="dataset_beta",
            features=["user_profile:income"],
            join_keys=["user_id"],
            storage=SavedDatasetFileStorage(path=parquet_file_path),
            tags={"environment": "prod", "version": "2.0"},
        ),
        SavedDataset(
            name="dataset_gamma",
            features=["customer_features:age"],
            join_keys=["customer_id"],
            storage=SavedDatasetFileStorage(path=parquet_file_path),
            tags={"environment": "test", "version": "1.5"},
        ),
    ]
    store.apply(entities + data_sources + feature_views + feature_services)

    for dataset in saved_datasets:
        store.registry.apply_saved_dataset(dataset, "demo_project")

    rest_server = RestRegistryServer(store)
    client = TestClient(rest_server.app)

    yield client

    tmp_dir.cleanup()


def test_entities_pagination_via_rest(fastapi_test_app_with_multiple_objects):
    """Test pagination for entities endpoint."""
    client = fastapi_test_app_with_multiple_objects

    # Test basic pagination - first page
    response = client.get("/entities?project=demo_project&page=1&limit=2")
    assert response.status_code == 200
    data = response.json()
    assert "entities" in data
    assert "pagination" in data
    assert len(data["entities"]) == 2
    assert data["pagination"]["page"] == 1
    assert data["pagination"]["limit"] == 2
    assert data["pagination"]["totalCount"] == 6
    assert data["pagination"]["totalPages"] == 3
    assert data["pagination"]["hasNext"] is True

    # Test pagination - second page
    response = client.get("/entities?project=demo_project&page=2&limit=2")
    assert response.status_code == 200
    data = response.json()
    assert len(data["entities"]) == 2
    assert data["pagination"]["page"] == 2
    assert data["pagination"]["hasNext"] is True

    # Test pagination - last page
    response = client.get("/entities?project=demo_project&page=3&limit=2")
    assert response.status_code == 200
    data = response.json()
    # Page 3 might be beyond available pages
    assert data["pagination"]["page"] == 3

    # Test pagination beyond available pages
    response = client.get("/entities?project=demo_project&page=5&limit=2")
    assert response.status_code == 200
    data = response.json()
    # Beyond available pages should not include entities key
    assert "entities" not in data or len(data["entities"]) == 0
    assert data["pagination"]["page"] == 5


def test_entities_sorting_via_rest(fastapi_test_app_with_multiple_objects):
    """Test sorting for entities endpoint."""
    client = fastapi_test_app_with_multiple_objects

    # Test sorting by name ascending
    response = client.get("/entities?project=demo_project&sort_by=name&sort_order=asc")
    assert response.status_code == 200
    data = response.json()
    entity_names = [entity["spec"]["name"] for entity in data["entities"]]
    assert entity_names == sorted(entity_names)

    # Test sorting by name descending
    response = client.get("/entities?project=demo_project&sort_by=name&sort_order=desc")
    assert response.status_code == 200
    data = response.json()
    entity_names = [entity["spec"]["name"] for entity in data["entities"]]
    assert entity_names == sorted(entity_names, reverse=True)


def test_entities_pagination_with_sorting_via_rest(
    fastapi_test_app_with_multiple_objects,
):
    """Test combined pagination and sorting for entities endpoint."""
    client = fastapi_test_app_with_multiple_objects

    # Test pagination with sorting
    response = client.get(
        "/entities?project=demo_project&page=1&limit=2&sort_by=name&sort_order=asc"
    )
    assert response.status_code == 200
    data = response.json()
    assert len(data["entities"]) == 2
    entity_names = [entity["spec"]["name"] for entity in data["entities"]]
    assert entity_names == sorted(entity_names)
    assert data["pagination"]["page"] == 1
    assert data["pagination"]["limit"] == 2
    assert data["pagination"]["totalCount"] == 6


def test_feature_views_pagination_via_rest(fastapi_test_app_with_multiple_objects):
    """Test pagination for feature views endpoint."""
    client = fastapi_test_app_with_multiple_objects

    response = client.get("/feature_views?project=demo_project&page=1&limit=2")
    assert response.status_code == 200
    data = response.json()
    assert "featureViews" in data
    assert "pagination" in data
    assert len(data["featureViews"]) == 2
    assert data["pagination"]["page"] == 1
    assert data["pagination"]["limit"] == 2
    assert data["pagination"]["totalCount"] == 3
    assert data["pagination"]["totalPages"] == 2
    assert data["pagination"]["hasNext"] is True


def test_feature_views_sorting_via_rest(fastapi_test_app_with_multiple_objects):
    """Test sorting for feature views endpoint."""
    client = fastapi_test_app_with_multiple_objects

    # Test sorting by name ascending
    response = client.get(
        "/feature_views?project=demo_project&sort_by=name&sort_order=asc"
    )
    assert response.status_code == 200
    data = response.json()
    fv_names = [fv["spec"]["name"] for fv in data["featureViews"]]
    assert fv_names == sorted(fv_names)

    # Test sorting by name descending
    response = client.get(
        "/feature_views?project=demo_project&sort_by=name&sort_order=desc"
    )
    assert response.status_code == 200
    data = response.json()
    fv_names = [fv["spec"]["name"] for fv in data["featureViews"]]
    assert fv_names == sorted(fv_names, reverse=True)


def test_feature_services_pagination_via_rest(fastapi_test_app_with_multiple_objects):
    """Test pagination for feature services endpoint."""
    client = fastapi_test_app_with_multiple_objects

    # Test basic pagination
    response = client.get("/feature_services?project=demo_project&page=1&limit=2")
    assert response.status_code == 200
    data = response.json()
    assert "featureServices" in data
    assert "pagination" in data
    assert len(data["featureServices"]) == 2
    assert data["pagination"]["page"] == 1
    assert data["pagination"]["limit"] == 2
    assert data["pagination"]["totalCount"] == 3
    assert data["pagination"]["totalPages"] == 2


def test_feature_services_sorting_via_rest(fastapi_test_app_with_multiple_objects):
    """Test sorting for feature services endpoint."""
    client = fastapi_test_app_with_multiple_objects

    # Test sorting by name ascending
    response = client.get(
        "/feature_services?project=demo_project&sort_by=name&sort_order=asc"
    )
    assert response.status_code == 200
    data = response.json()
    fs_names = [fs["spec"]["name"] for fs in data["featureServices"]]
    assert fs_names == sorted(fs_names)


def test_data_sources_pagination_via_rest(fastapi_test_app_with_multiple_objects):
    """Test pagination for data sources endpoint."""
    client = fastapi_test_app_with_multiple_objects

    # Test basic pagination
    response = client.get("/data_sources?project=demo_project&page=1&limit=2")
    assert response.status_code == 200
    data = response.json()
    assert "dataSources" in data
    assert "pagination" in data
    assert len(data["dataSources"]) == 2
    assert data["pagination"]["page"] == 1
    assert data["pagination"]["limit"] == 2
    assert data["pagination"]["totalCount"] == 3
    assert data["pagination"]["totalPages"] == 2


def test_data_sources_sorting_via_rest(fastapi_test_app_with_multiple_objects):
    """Test sorting for data sources endpoint."""
    client = fastapi_test_app_with_multiple_objects

    # Test sorting by name ascending
    response = client.get(
        "/data_sources?project=demo_project&sort_by=name&sort_order=asc"
    )
    assert response.status_code == 200
    data = response.json()
    ds_names = [ds["name"] for ds in data["dataSources"]]
    assert ds_names == sorted(ds_names)


def test_saved_datasets_pagination_via_rest(fastapi_test_app_with_multiple_objects):
    """Test pagination for saved datasets endpoint."""
    client = fastapi_test_app_with_multiple_objects

    # Test basic pagination
    response = client.get("/saved_datasets?project=demo_project&page=1&limit=2")
    assert response.status_code == 200
    data = response.json()
    assert "savedDatasets" in data
    assert "pagination" in data
    assert len(data["savedDatasets"]) == 2
    assert data["pagination"]["page"] == 1
    assert data["pagination"]["limit"] == 2
    assert data["pagination"]["totalCount"] == 3
    assert data["pagination"]["totalPages"] == 2


def test_saved_datasets_sorting_via_rest(fastapi_test_app_with_multiple_objects):
    """Test sorting for saved datasets endpoint."""
    client = fastapi_test_app_with_multiple_objects

    # Test sorting by name ascending
    response = client.get(
        "/saved_datasets?project=demo_project&sort_by=name&sort_order=asc"
    )
    assert response.status_code == 200
    data = response.json()
    sd_names = [sd["spec"]["name"] for sd in data["savedDatasets"]]
    assert sd_names == sorted(sd_names)

    # Test sorting by name descending
    response = client.get(
        "/saved_datasets?project=demo_project&sort_by=name&sort_order=desc"
    )
    assert response.status_code == 200
    data = response.json()
    sd_names = [sd["spec"]["name"] for sd in data["savedDatasets"]]
    assert sd_names == sorted(sd_names, reverse=True)


def test_projects_pagination_via_rest(fastapi_test_app_with_multiple_objects):
    """Test pagination for projects endpoint."""
    client = fastapi_test_app_with_multiple_objects

    # Test basic pagination
    response = client.get("/projects?page=1&limit=2")
    assert response.status_code == 200
    data = response.json()
    assert "projects" in data
    assert "pagination" in data
    # Should have at least 1 project (demo_project)
    assert len(data["projects"]) >= 1
    assert data["pagination"]["page"] == 1
    assert data["pagination"]["limit"] == 2


def test_projects_sorting_via_rest(fastapi_test_app_with_multiple_objects):
    """Test sorting for projects endpoint."""
    client = fastapi_test_app_with_multiple_objects

    # Test sorting by name ascending
    response = client.get("/projects?sort_by=name&sort_order=asc")
    assert response.status_code == 200
    data = response.json()
    project_names = [project["spec"]["name"] for project in data["projects"]]
    assert project_names == sorted(project_names)


def test_pagination_invalid_parameters_via_rest(fastapi_test_app_with_multiple_objects):
    """Test pagination with invalid parameters."""
    client = fastapi_test_app_with_multiple_objects

    # Test invalid page number (negative)
    response = client.get("/entities?project=demo_project&page=-1&limit=2")
    assert response.status_code == 422  # Validation error

    data = response.json()
    assert "status_code" in data
    assert data["status_code"] == 422
    assert "detail" in data
    assert "error_type" in data
    assert data["error_type"] == "RequestValidationError"

    # Test invalid limit (negative)
    response = client.get("/entities?project=demo_project&page=1&limit=-1")
    assert response.status_code == 422  # Validation error

    data = response.json()
    assert "status_code" in data
    assert data["status_code"] == 422
    assert "detail" in data
    assert "error_type" in data
    assert data["error_type"] == "RequestValidationError"

    # Test invalid limit (too large)
    response = client.get("/entities?project=demo_project&page=1&limit=1000")
    assert response.status_code == 422  # Validation error

    data = response.json()
    assert "status_code" in data
    assert data["status_code"] == 422
    assert "detail" in data
    assert "error_type" in data
    assert data["error_type"] == "RequestValidationError"

    # Test invalid page number (zero)
    response = client.get("/entities?project=demo_project&page=0&limit=2")
    assert response.status_code == 422  # Validation error

    data = response.json()
    assert "status_code" in data
    assert data["status_code"] == 422
    assert "detail" in data
    assert "error_type" in data
    assert data["error_type"] == "RequestValidationError"


def test_sorting_invalid_parameters_via_rest(fastapi_test_app_with_multiple_objects):
    """Test sorting with invalid parameters."""
    client = fastapi_test_app_with_multiple_objects

    # Test invalid sort_order
    response = client.get(
        "/entities?project=demo_project&sort_by=name&sort_order=invalid"
    )
    assert response.status_code == 422  # Validation error

    data = response.json()
    assert "status_code" in data
    assert data["status_code"] == 422
    assert "detail" in data
    assert "error_type" in data
    assert data["error_type"] == "RequestValidationError"

    # Test with only sort_by (should default to asc)
    response = client.get("/entities?project=demo_project&sort_by=name")
    assert response.status_code == 200
    data = response.json()
    entity_names = [entity["spec"]["name"] for entity in data["entities"]]
    assert entity_names == sorted(entity_names)


def test_pagination_no_parameters_via_rest(fastapi_test_app_with_multiple_objects):
    """Test that endpoints work without pagination parameters."""
    client = fastapi_test_app_with_multiple_objects

    # Test entities without pagination
    response = client.get("/entities?project=demo_project")
    assert response.status_code == 200
    data = response.json()
    assert "entities" in data
    assert "pagination" in data
    # All entities should be returned (includes the dummy entity)
    assert len(data["entities"]) == 6
    assert data["pagination"]["totalCount"] == 6
    assert data["pagination"]["totalPages"] == 1


def test_lineage_pagination_via_rest(fastapi_test_app_with_multiple_objects):
    """Test pagination for lineage endpoints."""
    client = fastapi_test_app_with_multiple_objects

    # Test lineage registry endpoint with pagination
    response = client.get("/lineage/registry?project=demo_project&page=1&limit=5")
    assert response.status_code == 200
    data = response.json()
    assert "relationships" in data
    assert "indirect_relationships" in data
    assert "relationships_pagination" in data
    assert "indirect_relationships_pagination" in data

    # Test object relationships endpoint with pagination
    response = client.get(
        "/lineage/objects/featureView/user_profile?project=demo_project&page=1&limit=5"
    )
    assert response.status_code == 200
    data = response.json()
    assert "relationships" in data
    assert "pagination" in data


def test_lineage_sorting_via_rest(fastapi_test_app_with_multiple_objects):
    """Test sorting for lineage endpoints."""
    client = fastapi_test_app_with_multiple_objects

    # Test lineage registry endpoint with sorting
    response = client.get(
        "/lineage/registry?project=demo_project&sort_by=id&sort_order=asc"
    )
    assert response.status_code == 200
    data = response.json()
    assert "relationships" in data
    assert "indirect_relationships" in data

    # Test object relationships endpoint with sorting
    response = client.get(
        "/lineage/objects/featureView/user_profile?project=demo_project&sort_by=id&sort_order=asc"
    )
    assert response.status_code == 200
    data = response.json()
    assert "relationships" in data


def test_features_list_via_rest(fastapi_test_app):
    """Test the /features endpoint (list features in a project)."""
    response = fastapi_test_app.get("/features?project=demo_project")
    assert response.status_code == 200
    data = response.json()
    assert "features" in data
    assert "pagination" in data
    for feature in data["features"]:
        assert "name" in feature
        assert "featureView" in feature
        assert "type" in feature

    pagination = data["pagination"]
    assert "totalCount" in pagination
    assert "totalPages" in pagination


def test_features_list_with_relationships_via_rest(fastapi_test_app):
    """Test the /features endpoint with include_relationships."""
    response = fastapi_test_app.get(
        "/features?project=demo_project&include_relationships=true"
    )
    assert response.status_code == 200
    data = response.json()
    assert "features" in data
    assert "relationships" in data
    assert isinstance(data["relationships"], dict)
    for k, v in data["relationships"].items():
        assert isinstance(v, list)
        for rel in v:
            assert "source" in rel and "target" in rel


def test_features_get_invalid_feature_view_via_rest(fastapi_test_app):
    """Test the /features/{feature_view}/{name} endpoint with invalid feature_view."""
    response = fastapi_test_app.get(
        "/features/invalid_fv/invalid_feature?project=demo_project"
    )
    assert response.status_code == 404
    data = response.json()
    assert "status_code" in data
    assert data["status_code"] == 404
    assert "detail" in data
    assert "not found" in data["detail"].lower()
    assert "error_type" in data
    assert data["error_type"] == "FeastObjectNotFoundException"


def test_features_get_via_rest(fastapi_test_app):
    """Test the /features/{feature_view}/{name} endpoint (get single feature)."""
    response = fastapi_test_app.get("/features/user_profile/age?project=demo_project")
    assert response.status_code == 200
    data = response.json()
    assert data["name"] == "age"
    assert data["featureView"] == "user_profile"
    assert data["type"] == "Int64"
    # Check featureDefinition
    assert "featureDefinition" in data
    code = data["featureDefinition"]
    assert code
    assert "Feature" in code
    assert "age" in code
    try:
        ast.parse(code)
    except SyntaxError as e:
        pytest.fail(f"featureDefinition is not valid Python: {e}")

    response = fastapi_test_app.get(
        "/features/user_profile/age?project=demo_project&include_relationships=true"
    )
    assert response.status_code == 200
    data = response.json()
    assert "relationships" in data
    assert isinstance(data["relationships"], list)
    for rel in data["relationships"]:
        assert "source" in rel and "target" in rel


def test_features_list_all_via_rest(fastapi_test_app):
    """Test the /features/all endpoint (all projects)."""
    response = fastapi_test_app.get("/features/all")
    assert response.status_code == 200
    data = response.json()
    assert "features" in data
    assert "pagination" in data
    for feature in data["features"]:
        assert "project" in feature
        assert "name" in feature
        assert "featureView" in feature
        assert "type" in feature


def test_features_filtering_and_sorting_via_rest(fastapi_test_app):
    """Test filtering and sorting for /features endpoint."""
    response = fastapi_test_app.get(
        "/features?project=demo_project&feature_view=user_profile"
    )
    assert response.status_code == 200
    data = response.json()
    for feature in data["features"]:
        assert feature["featureView"] == "user_profile"

    response = fastapi_test_app.get("/features?project=demo_project&name=age")
    assert response.status_code == 200
    data = response.json()
    for feature in data["features"]:
        assert feature["name"] == "age"

    response = fastapi_test_app.get(
        "/features?project=demo_project&sort_by=name&sort_order=asc"
    )
    assert response.status_code == 200
    data = response.json()
    names = [f["name"] for f in data["features"]]
    assert names == sorted(names)


def test_features_pagination_via_rest(fastapi_test_app_with_multiple_objects):
    """Test pagination for /features endpoint."""
    client = fastapi_test_app_with_multiple_objects
    response = client.get("/features?project=demo_project&page=1&limit=2")
    assert response.status_code == 200
    data = response.json()
    assert "features" in data
    assert "pagination" in data
    assert data["pagination"]["page"] == 1
    assert data["pagination"]["limit"] == 2

    response = client.get("/features?project=demo_project&page=2&limit=2")
    assert response.status_code == 200
    data = response.json()
    assert data["pagination"]["page"] == 2


def test_lineage_features_object_type_via_rest(fastapi_test_app):
    """Test lineage endpoints for features as a first-class object."""
    response = fastapi_test_app.get("/lineage/objects/feature/age?project=demo_project")
    assert response.status_code == 200
    data = response.json()
    assert "relationships" in data
    assert isinstance(data["relationships"], list)
    response = fastapi_test_app.get(
        "/lineage/registry?project=demo_project&filter_object_type=feature"
    )
    assert response.status_code == 200
    data = response.json()
    assert "relationships" in data
    assert isinstance(data["relationships"], list)


def test_feature_view_type_identification():
    """Test that we can properly identify feature view types from their structure."""
    from feast.api.registry.rest.feature_views import _extract_feature_view_from_any

    any_feature_view_1 = {"featureView": {"spec": {"name": "test_fv"}, "meta": {}}}
    any_feature_view_2 = {
        "onDemandFeatureView": {"spec": {"name": "test_odfv"}, "meta": {}}
    }
    any_feature_view_3 = {
        "streamFeatureView": {"spec": {"name": "test_sfv"}, "meta": {}}
    }

    result_1 = _extract_feature_view_from_any(any_feature_view_1)
    result_2 = _extract_feature_view_from_any(any_feature_view_2)
    result_3 = _extract_feature_view_from_any(any_feature_view_3)

    assert result_1["type"] == "featureView"
    assert result_2["type"] == "onDemandFeatureView"
    assert result_3["type"] == "streamFeatureView"


def test_entities_all_via_rest(fastapi_test_app):
    response = fastapi_test_app.get("/entities/all")
    assert response.status_code == 200
    data = response.json()
    assert "entities" in data
    for entity in data["entities"]:
        assert "project" in entity
        assert entity["project"] == "demo_project"


def test_feature_views_all_via_rest(fastapi_test_app):
    response = fastapi_test_app.get("/feature_views/all")
    assert response.status_code == 200
    data = response.json()
    assert "featureViews" in data
    for fv in data["featureViews"]:
        assert "project" in fv
        assert fv["project"] == "demo_project"


def test_data_sources_all_via_rest(fastapi_test_app):
    response = fastapi_test_app.get("/data_sources/all")
    assert response.status_code == 200
    data = response.json()
    assert "dataSources" in data
    for ds in data["dataSources"]:
        assert "project" in ds
        assert ds["project"] == "demo_project"


def test_feature_services_all_via_rest(fastapi_test_app):
    response = fastapi_test_app.get("/feature_services/all")
    assert response.status_code == 200
    data = response.json()
    assert "featureServices" in data
    for fs in data["featureServices"]:
        assert "project" in fs
        assert fs["project"] == "demo_project"


def test_saved_datasets_all_via_rest(fastapi_test_app):
    response = fastapi_test_app.get("/saved_datasets/all")
    assert response.status_code == 200
    data = response.json()
    assert "savedDatasets" in data
    for sd in data["savedDatasets"]:
        assert "project" in sd
        assert sd["project"] == "demo_project"


@pytest.mark.parametrize(
    "path,key",
    [
        ("entities", "entities"),
        ("feature_views", "featureViews"),
        ("feature_services", "featureServices"),
        ("saved_datasets", "savedDatasets"),
    ],
)
def test_all_endpoints_sort_by_name_via_rest(
    fastapi_test_app_with_multiple_objects, path, key
):
    """The /all endpoints sort by fields nested under spec, like the per-project ones."""
    client = fastapi_test_app_with_multiple_objects

    for order in ("asc", "desc"):
        response = client.get(f"/{path}/all?sort_by=name&sort_order={order}")
        assert response.status_code == 200
        names = [obj["spec"]["name"] for obj in response.json()[key]]
        assert len(names) > 1
        assert names == sorted(names, reverse=(order == "desc"))

    first = client.get(f"/{path}/all?sort_by=name&page=1&limit=2").json()
    second = client.get(f"/{path}/all?sort_by=name&page=2&limit=2").json()
    paged = [obj["spec"]["name"] for obj in first[key] + second[key]]
    assert paged == sorted(paged)


def test_lineage_registry_all_via_rest(fastapi_test_app):
    response = fastapi_test_app.get("/lineage/registry/all")
    assert response.status_code == 200
    data = response.json()
    assert "relationships" in data
    assert "indirect_relationships" in data
    for rel in data["relationships"]:
        assert "project" in rel
        assert rel["project"] == "demo_project"
    for rel in data["indirect_relationships"]:
        assert "project" in rel
        assert rel["project"] == "demo_project"


def test_lineage_complete_all_via_rest(fastapi_test_app):
    response = fastapi_test_app.get("/lineage/complete/all")
    assert response.status_code == 200
    data = response.json()
    assert "projects" in data
    for project_data in data["projects"]:
        assert "project" in project_data
        assert project_data["project"] == "demo_project"
        assert "objects" in project_data
        assert "entities" in project_data["objects"]
        assert "dataSources" in project_data["objects"]
        assert "featureViews" in project_data["objects"]
        assert "featureServices" in project_data["objects"]


def test_invalid_project_name_with_relationships_via_rest(fastapi_test_app):
    """Test REST API response with invalid project name using include_relationships=true.
    The API should not throw 500 or any other error when an invalid project name is provided
    with include_relationships=true parameter.
    """
    response = fastapi_test_app.get(
        "/entities?project=invalid_project_name&include_relationships=true"
    )
    assert response.status_code == 200
    data = response.json()
    assert "entities" in data
    assert isinstance(data["entities"], list)
    assert len(data["entities"]) == 0
    assert "relationships" in data
    assert isinstance(data["relationships"], dict)
    assert len(data["relationships"]) == 0

    response = fastapi_test_app.get(
        "/feature_views?project=invalid_project_name&include_relationships=true"
    )
    assert response.status_code == 200
    data = response.json()
    assert "featureViews" in data
    assert isinstance(data["featureViews"], list)
    assert len(data["featureViews"]) == 0
    assert "relationships" in data
    assert isinstance(data["relationships"], dict)
    assert len(data["relationships"]) == 0

    response = fastapi_test_app.get(
        "/data_sources?project=invalid_project_name&include_relationships=true"
    )
    # Should return 200 with empty results, not 500 or other errors
    assert response.status_code == 200
    data = response.json()
    assert "dataSources" in data
    assert isinstance(data["dataSources"], list)
    assert len(data["dataSources"]) == 0
    assert "relationships" in data
    assert isinstance(data["relationships"], dict)
    assert len(data["relationships"]) == 0

    response = fastapi_test_app.get(
        "/feature_services?project=invalid_project_name&include_relationships=true"
    )
    assert response.status_code == 200
    data = response.json()
    assert "featureServices" in data
    assert isinstance(data["featureServices"], list)
    assert len(data["featureServices"]) == 0
    assert "relationships" in data
    assert isinstance(data["relationships"], dict)
    assert len(data["relationships"]) == 0

    response = fastapi_test_app.get(
        "/features?project=invalid_project_name&include_relationships=true"
    )
    assert response.status_code == 200
    data = response.json()
    assert "features" in data
    assert isinstance(data["features"], list)
    assert len(data["features"]) == 0
    assert "relationships" in data
    assert isinstance(data["relationships"], dict)
    assert len(data["relationships"]) == 0


def test_metrics_resource_counts_via_rest(fastapi_test_app):
    """Test the /metrics/resource_counts endpoint."""
    # Test with specific project
    response = fastapi_test_app.get("/metrics/resource_counts?project=demo_project")
    assert response.status_code == 200
    data = response.json()
    assert "project" in data
    assert data["project"] == "demo_project"
    assert "counts" in data

    counts = data["counts"]
    assert "entities" in counts
    assert "dataSources" in counts
    assert "savedDatasets" in counts
    assert "features" in counts
    assert "featureViews" in counts
    assert "featureServices" in counts

    for key, value in counts.items():
        assert isinstance(value, int)
        assert value >= 0

    # Verify feature services summaries
    assert "featureServices" in data
    assert isinstance(data["featureServices"], list)
    assert len(data["featureServices"]) == counts["featureServices"]
    for fs in data["featureServices"]:
        assert "name" in fs
        assert "project" in fs
        assert fs["project"] == "demo_project"
    service_names = [fs["name"] for fs in data["featureServices"]]
    assert "user_service" in service_names

    # Verify feature views summaries with detail
    assert "featureViews" in data
    assert isinstance(data["featureViews"], list)
    assert len(data["featureViews"]) == counts["featureViews"]
    for fv in data["featureViews"]:
        assert "name" in fv
        assert "project" in fv
        assert "type" in fv
        assert "featureCount" in fv
        assert isinstance(fv["featureCount"], int)
        assert fv["featureCount"] >= 0
        assert fv["project"] == "demo_project"
    fv_names = [fv["name"] for fv in data["featureViews"]]
    assert "user_profile" in fv_names
    user_profile_fv = next(
        fv for fv in data["featureViews"] if fv["name"] == "user_profile"
    )
    assert user_profile_fv["featureCount"] == 2

    # Verify projects list
    assert "projects" in data
    assert isinstance(data["projects"], list)
    assert len(data["projects"]) == 1
    assert data["projects"][0]["name"] == "demo_project"

    # Verify registry last updated
    assert "registryLastUpdated" in data
    assert data["registryLastUpdated"] is not None

    # Test without project parameter (should return all projects)
    response = fastapi_test_app.get("/metrics/resource_counts")
    assert response.status_code == 200
    data = response.json()
    assert "total" in data
    assert "perProject" in data

    total = data["total"]
    assert "entities" in total
    assert "dataSources" in total
    assert "savedDatasets" in total
    assert "features" in total
    assert "featureViews" in total
    assert "featureServices" in total

    per_project = data["perProject"]
    assert "demo_project" in per_project
    assert isinstance(per_project["demo_project"], dict)

    # Verify metadata in all-projects mode
    assert "featureServices" in data
    assert isinstance(data["featureServices"], list)

    assert "featureViews" in data
    assert isinstance(data["featureViews"], list)
    for fv in data["featureViews"]:
        assert "name" in fv
        assert "project" in fv
        assert "type" in fv
        assert "featureCount" in fv

    assert "projects" in data
    assert isinstance(data["projects"], list)
    assert len(data["projects"]) >= 1
    for proj in data["projects"]:
        assert "name" in proj
        assert "description" in proj

    assert "registryLastUpdated" in data
    assert data["registryLastUpdated"] is not None


def test_metrics_resource_counts_with_permission_errors(fastapi_test_app):
    """
    Test that /metrics/resource_counts returns 200 with zero counts for
    resource types that raise FeastPermissionError, instead of failing
    the entire request. This simulates the scenario where access is
    restricted for some resource types via GroupBasedPolicy,
    NamespaceBasedPolicy, or CombinedGroupNamespacePolicy.
    """
    from unittest.mock import patch

    from feast.errors import FeastPermissionError

    original_get = fastapi_test_app.get

    # First, get the baseline counts to know which resources have data
    baseline = original_get("/metrics/resource_counts?project=demo_project").json()
    baseline_counts = baseline["counts"]

    # Patch grpc_call to raise FeastPermissionError for entities and data sources
    # while allowing other resource types to succeed
    original_grpc_call = None

    def grpc_call_entities_denied(handler_fn, request):
        handler_name = getattr(handler_fn, "__name__", "")
        if handler_name in ("ListEntities", "ListDataSources"):
            raise FeastPermissionError(f"Permission denied for {handler_name}")
        return original_grpc_call(handler_fn, request)

    with patch("feast.api.registry.rest.metrics.grpc_call") as mock_grpc_call:
        import feast.api.registry.rest.metrics as metrics_module

        original_grpc_call = metrics_module.__dict__.get("grpc_call")
        # Restore actual import since patch replaces it
        from feast.api.registry.rest.rest_utils import grpc_call as real_grpc_call

        original_grpc_call = real_grpc_call
        mock_grpc_call.side_effect = grpc_call_entities_denied

        response = fastapi_test_app.get("/metrics/resource_counts?project=demo_project")

    assert response.status_code == 200, (
        f"Expected 200 but got {response.status_code}: {response.text}"
    )
    data = response.json()
    assert "counts" in data
    counts = data["counts"]

    # Denied resource types should have 0 counts
    assert counts["entities"] == 0
    assert counts["dataSources"] == 0

    # Permitted resource types should still have their original counts
    assert counts["featureViews"] == baseline_counts["featureViews"]
    assert counts["featureServices"] == baseline_counts["featureServices"]
    assert counts["features"] == baseline_counts["features"]
    assert counts["savedDatasets"] == baseline_counts["savedDatasets"]

    # Permitted metadata summaries should still be populated
    assert len(data["featureViews"]) == baseline_counts["featureViews"]
    assert len(data["featureServices"]) == baseline_counts["featureServices"]

    # Now test with ALL resource types denied
    def grpc_call_all_denied(handler_fn, request):
        handler_name = getattr(handler_fn, "__name__", "")
        if handler_name.startswith("List") and handler_name != "ListProjects":
            raise FeastPermissionError(f"Permission denied for {handler_name}")
        return real_grpc_call(handler_fn, request)

    with patch("feast.api.registry.rest.metrics.grpc_call") as mock_grpc_call:
        mock_grpc_call.side_effect = grpc_call_all_denied

        response = fastapi_test_app.get("/metrics/resource_counts?project=demo_project")

    assert response.status_code == 200
    data = response.json()
    counts = data["counts"]

    # All counts should be 0 when all resource types are denied
    for resource_type, count in counts.items():
        assert count == 0, (
            f"Expected 0 for {resource_type} when permission denied, got {count}"
        )

    # Metadata summaries should be empty when all permissions are denied
    assert data["featureViews"] == []
    assert data["featureServices"] == []


def test_feature_views_all_types_and_resource_counts_match(fastapi_test_app):
    """
    Test that verifies:
    1. All types of feature views (regular, on-demand, stream) are returned in /feature_views/all
    2. The count from /metrics/resource_counts matches the count from /feature_views/all
    """
    response_all = fastapi_test_app.get("/feature_views/all")
    assert response_all.status_code == 200
    data_all = response_all.json()
    assert "featureViews" in data_all

    feature_views = data_all["featureViews"]

    # Count should include at least:
    # - 3 regular feature views: user_profile, user_behavior, user_preferences
    # - 1 on-demand feature view: test_on_demand_feature_view
    assert len(feature_views) >= 4, (
        f"Expected at least 4 feature views, got {len(feature_views)}"
    )

    # Verify we have different types of feature views
    feature_view_names = {fv["spec"]["name"] for fv in feature_views}

    # Check for regular feature views
    assert "user_profile" in feature_view_names, (
        "Regular feature view 'user_profile' not found"
    )
    assert "user_behavior" in feature_view_names, (
        "Regular feature view 'user_behavior' not found"
    )
    assert "user_preferences" in feature_view_names, (
        "Regular feature view 'user_preferences' not found"
    )

    # Check for on-demand feature view
    assert "test_on_demand_feature_view" in feature_view_names, (
        "On-demand feature view 'test_on_demand_feature_view' not found"
    )

    # Verify all have the correct project
    for fv in feature_views:
        assert fv["project"] == "demo_project", (
            f"Feature view has incorrect project: {fv.get('project')}"
        )

    # Now get resource counts from /metrics/resource_counts endpoint
    response_metrics = fastapi_test_app.get(
        "/metrics/resource_counts?project=demo_project"
    )
    assert response_metrics.status_code == 200
    data_metrics = response_metrics.json()
    assert "counts" in data_metrics

    counts = data_metrics["counts"]
    assert "featureViews" in counts

    # Verify that the count from metrics matches the count from feature_views/all
    feature_views_count_from_all = len(feature_views)
    feature_views_count_from_metrics = counts["featureViews"]

    assert feature_views_count_from_all == feature_views_count_from_metrics, (
        f"Feature views count mismatch: /feature_views/all returned {feature_views_count_from_all} "
        f"but /metrics/resource_counts returned {feature_views_count_from_metrics}"
    )

    # Test without project parameter (all projects)
    response_all_projects = fastapi_test_app.get("/feature_views/all")
    assert response_all_projects.status_code == 200
    data_all_projects = response_all_projects.json()

    response_metrics_all = fastapi_test_app.get("/metrics/resource_counts")
    assert response_metrics_all.status_code == 200
    data_metrics_all = response_metrics_all.json()

    total_fv_count_from_all = len(data_all_projects["featureViews"])
    total_fv_count_from_metrics = data_metrics_all["total"]["featureViews"]

    assert total_fv_count_from_all == total_fv_count_from_metrics, (
        f"Total feature views count mismatch across all projects: "
        f"/feature_views/all returned {total_fv_count_from_all} "
        f"but /metrics/resource_counts returned {total_fv_count_from_metrics}"
    )


def test_metrics_recently_visited_via_rest(fastapi_test_app):
    """Test the /metrics/recently_visited endpoint."""
    # First, make some requests to generate visit data
    fastapi_test_app.get("/entities?project=demo_project")
    fastapi_test_app.get("/entities/user_id?project=demo_project")
    fastapi_test_app.get("/feature_services?project=demo_project")

    # Test basic recently visited endpoint
    response = fastapi_test_app.get("/metrics/recently_visited?project=demo_project")
    assert response.status_code == 200
    data = response.json()
    assert "visits" in data
    assert "pagination" in data

    visits = data["visits"]
    assert isinstance(visits, list)

    # Check visit structure
    if visits:
        visit = visits[0]
        assert "path" in visit
        assert "timestamp" in visit
        assert "project" in visit
        assert "user" in visit
        assert "object" in visit
        assert "object_name" in visit
        assert "method" in visit

        # Verify timestamp format
        import datetime

        datetime.datetime.fromisoformat(visit["timestamp"].replace("Z", "+00:00"))

    pagination = data["pagination"]
    assert "totalCount" in pagination
    assert isinstance(pagination["totalCount"], int)


def test_metrics_recently_visited_with_object_filter(fastapi_test_app):
    """Test filtering by object type for recently visited endpoint."""
    # Generate visit data for different object types
    fastapi_test_app.get("/entities?project=demo_project")
    fastapi_test_app.get("/feature_services?project=demo_project")
    fastapi_test_app.get("/data_sources?project=demo_project")

    # Test filtering by entities only
    response = fastapi_test_app.get(
        "/metrics/recently_visited?project=demo_project&object=entities"
    )
    assert response.status_code == 200
    data = response.json()
    assert "visits" in data

    visits = data["visits"]
    for visit in visits:
        assert visit["object"] == "entities"

    # Test filtering by feature_services
    response = fastapi_test_app.get(
        "/metrics/recently_visited?project=demo_project&object=feature_services"
    )
    assert response.status_code == 200
    data = response.json()
    visits = data["visits"]
    for visit in visits:
        assert visit["object"] == "feature_services"


def test_metrics_recently_visited_error_handling(fastapi_test_app):
    """Test error handling for recently visited endpoint."""
    # Test with non-existent project
    response = fastapi_test_app.get(
        "/metrics/recently_visited?project=nonexistent_project"
    )
    assert response.status_code == 200
    data = response.json()
    assert "visits" in data
    assert len(data["visits"]) == 0

    # Test with invalid object type
    response = fastapi_test_app.get(
        "/metrics/recently_visited?project=demo_project&object=invalid_type"
    )
    assert response.status_code == 200
    data = response.json()
    assert "visits" in data
    assert len(data["visits"]) == 0


def test_metrics_recently_visited_user_isolation(fastapi_test_app):
    """Test that visits are isolated per user."""
    # Make requests as "anonymous" user (default)
    fastapi_test_app.get("/entities?project=demo_project")

    # Check that visits are recorded for anonymous user
    response = fastapi_test_app.get("/metrics/recently_visited?project=demo_project")
    assert response.status_code == 200
    data = response.json()
    visits = data["visits"]

    # All visits should be for anonymous user
    for visit in visits:
        assert visit["user"] == "anonymous"


def test_metrics_recently_visited_all_projects_keeps_newest():
    """Without a project, the newest visits across projects are kept."""
    import json

    from fastapi import FastAPI

    from feast.api.registry.rest.metrics import get_metrics_router

    def visit(project, day):
        return {"project": project, "timestamp": f"2026-01-0{day}T00:00:00"}

    # Visits of each project are stored oldest first
    stored = {
        "p1": [visit("p1", 1), visit("p1", 3), visit("p1", 5)],
        "p2": [visit("p2", 2), visit("p2", 4), visit("p2", 6)],
    }
    server = MagicMock()
    server.recent_visits_limit = 3
    server.registry.get_project_metadata.side_effect = lambda project, key: json.dumps(
        stored[project]
    )

    app = FastAPI()
    app.include_router(get_metrics_router(MagicMock(), server=server))
    projects = {"projects": [{"spec": {"name": "p1"}}, {"spec": {"name": "p2"}}]}
    with patch("feast.api.registry.rest.metrics.grpc_call", return_value=projects):
        response = TestClient(app).get("/metrics/recently_visited")

    assert response.status_code == 200
    timestamps = [v["timestamp"][:10] for v in response.json()["visits"]]
    assert timestamps == ["2026-01-06", "2026-01-05", "2026-01-04"]


def test_metrics_popular_tags_via_rest(fastapi_test_app):
    """Test the /metrics/popular_tags endpoint."""
    response = fastapi_test_app.get("/metrics/popular_tags?project=demo_project")
    assert response.status_code == 200
    data = response.json()

    assert "popular_tags" in data
    assert "metadata" in data

    metadata = data["metadata"]
    assert "totalFeatureViews" in metadata
    assert "totalTags" in metadata
    assert "limit" in metadata

    assert metadata["totalFeatureViews"] >= 3
    assert metadata["totalTags"] >= 3  # environment, team, version

    popular_tags = data["popular_tags"]
    assert isinstance(popular_tags, list)
    assert len(popular_tags) > 0

    for tag_info in popular_tags:
        assert "tag_key" in tag_info
        assert "tag_value" in tag_info
        assert "feature_views" in tag_info
        assert "total_feature_views" in tag_info
        assert isinstance(tag_info["total_feature_views"], int)
        assert tag_info["total_feature_views"] > 0
        assert isinstance(tag_info["feature_views"], list)

        for fv in tag_info["feature_views"]:
            assert "name" in fv
            assert "project" in fv
            assert isinstance(fv["name"], str)
            assert isinstance(fv["project"], str)

    response = fastapi_test_app.get(
        "/metrics/popular_tags?project=demo_project&limit=2"
    )
    assert response.status_code == 200
    data = response.json()

    assert len(data["popular_tags"]) <= 2

    response = fastapi_test_app.get("/metrics/popular_tags")
    assert response.status_code == 200
    data = response.json()

    assert "popular_tags" in data
    assert "metadata" in data

    popular_tags = data["popular_tags"]
    assert isinstance(popular_tags, list)
    # May be empty if no feature views exist, but structure should be correct
    if len(popular_tags) > 0:
        for tag_info in popular_tags:
            assert "tag_key" in tag_info
            assert "tag_value" in tag_info
            assert "feature_views" in tag_info
            assert "total_feature_views" in tag_info


def test_all_endpoints_return_404_for_invalid_objects(fastapi_test_app):
    """Test that all REST API endpoints return 404 errors when objects are not found."""

    # Test entities endpoint
    response = fastapi_test_app.get(
        "/entities/non_existent_entity?project=demo_project"
    )
    assert response.status_code == 404
    data = response.json()
    assert data["status_code"] == 404
    assert data["error_type"] == "FeastObjectNotFoundException"

    # Test feature views endpoint
    response = fastapi_test_app.get(
        "/feature_views/non_existent_fv?project=demo_project"
    )
    assert response.status_code == 404
    data = response.json()
    assert data["status_code"] == 404
    assert data["error_type"] == "FeastObjectNotFoundException"

    # Test feature services endpoint
    response = fastapi_test_app.get(
        "/feature_services/non_existent_fs?project=demo_project"
    )
    assert response.status_code == 404
    data = response.json()
    assert data["status_code"] == 404
    assert data["error_type"] == "FeastObjectNotFoundException"

    # Test data sources endpoint
    response = fastapi_test_app.get(
        "/data_sources/non_existent_ds?project=demo_project"
    )
    assert response.status_code == 404
    data = response.json()
    assert data["status_code"] == 404
    assert data["error_type"] == "FeastObjectNotFoundException"

    # Test saved datasets endpoint
    response = fastapi_test_app.get(
        "/saved_datasets/non_existent_sd?project=demo_project"
    )
    assert response.status_code == 404
    data = response.json()
    assert data["status_code"] == 404
    assert data["error_type"] == "FeastObjectNotFoundException"

    # Test features endpoint
    response = fastapi_test_app.get(
        "/features/non_existent_fv/non_existent_feature?project=demo_project"
    )
    assert response.status_code == 404
    data = response.json()
    assert data["status_code"] == 404
    assert data["error_type"] == "FeastObjectNotFoundException"

    # Test projects endpoint
    response = fastapi_test_app.get("/projects/non_existent_project")
    assert response.status_code == 404
    data = response.json()
    assert data["status_code"] == 404
    assert data["error_type"] == "FeastObjectNotFoundException"

    # Test permissions endpoint
    response = fastapi_test_app.get(
        "/permissions/non_existent_perm?project=demo_project"
    )
    assert response.status_code == 404
    data = response.json()
    assert data["status_code"] == 404
    assert data["error_type"] == "FeastObjectNotFoundException"


def test_apply_and_delete_entity_via_rest(fastapi_test_app):
    """Test POST /entities and DELETE /entities/{name} endpoints."""
    # Apply a new entity
    response = fastapi_test_app.post(
        "/entities",
        json={
            "name": "driver_id",
            "project": "demo_project",
            "join_key": "driver_id",
            "value_type": 2,
            "description": "Driver entity",
            "owner": "ml-team",
        },
    )
    assert response.status_code == 201
    data = response.json()
    assert data["name"] == "driver_id"
    assert data["status"] == "applied"

    # Verify it exists
    response = fastapi_test_app.get("/entities/driver_id?project=demo_project")
    assert response.status_code == 200
    assert response.json()["spec"]["name"] == "driver_id"

    # Delete it
    response = fastapi_test_app.delete("/entities/driver_id?project=demo_project")
    assert response.status_code == 200
    data = response.json()
    assert data["name"] == "driver_id"
    assert data["status"] == "deleted"

    # Verify it's gone
    response = fastapi_test_app.get("/entities/driver_id?project=demo_project")
    assert response.status_code == 404


def test_apply_and_delete_data_source_via_rest(fastapi_test_app):
    """Test POST /data_sources and DELETE /data_sources/{name} endpoints."""
    # Apply a new file data source
    response = fastapi_test_app.post(
        "/data_sources",
        json={
            "name": "test_file_source",
            "project": "demo_project",
            "type": 1,
            "timestamp_field": "event_timestamp",
            "description": "Test file source",
            "file_options": {"uri": "s3://bucket/path/data.parquet"},
        },
    )
    assert response.status_code == 201
    data = response.json()
    assert data["name"] == "test_file_source"
    assert data["status"] == "applied"

    # Verify it exists
    response = fastapi_test_app.get(
        "/data_sources/test_file_source?project=demo_project"
    )
    assert response.status_code == 200
    assert response.json()["name"] == "test_file_source"

    # Delete it
    response = fastapi_test_app.delete(
        "/data_sources/test_file_source?project=demo_project"
    )
    assert response.status_code == 200
    data = response.json()
    assert data["name"] == "test_file_source"
    assert data["status"] == "deleted"

    # Verify it's gone
    response = fastapi_test_app.get(
        "/data_sources/test_file_source?project=demo_project"
    )
    assert response.status_code == 404


def test_apply_and_delete_feature_view_via_rest(fastapi_test_app):
    """Test POST /feature_views and DELETE /feature_views/{name} endpoints."""
    # Apply a new feature view (no batch_source: a bare DataSourceProto with only a
    # name but no type is rejected by the registry's source-type validation)
    response = fastapi_test_app.post(
        "/feature_views",
        json={
            "name": "driver_stats",
            "project": "demo_project",
            "entities": ["user_id"],
            "features": [
                {
                    "name": "trip_count",
                    "value_type": 2,
                    "description": "Number of completed trips",
                },
                {
                    "name": "avg_rating",
                    "value_type": 4,
                    "description": "Average driver rating",
                },
            ],
            "ttl_seconds": 86400,
            "online": True,
            "description": "Driver statistics feature view",
        },
    )
    assert response.status_code == 201
    data = response.json()
    assert data["name"] == "driver_stats"
    assert data["status"] == "applied"

    # Verify it exists
    response = fastapi_test_app.get("/feature_views/driver_stats?project=demo_project")
    assert response.status_code == 200
    spec = response.json()["spec"]
    assert spec["name"] == "driver_stats"
    assert spec["features"][0]["description"] == "Number of completed trips"
    assert spec["features"][1]["description"] == "Average driver rating"

    # Delete it
    response = fastapi_test_app.delete(
        "/feature_views/driver_stats?project=demo_project"
    )
    assert response.status_code == 200
    data = response.json()
    assert data["name"] == "driver_stats"
    assert data["status"] == "deleted"

    # Verify it's gone
    response = fastapi_test_app.get("/feature_views/driver_stats?project=demo_project")
    assert response.status_code == 404


def test_apply_and_delete_feature_service_via_rest(fastapi_test_app):
    """Test POST /feature_services and DELETE /feature_services/{name} endpoints."""
    response = fastapi_test_app.post(
        "/feature_views",
        json={
            "name": "driver_stats_for_service",
            "project": "demo_project",
            "entities": ["user_id"],
            "features": [
                {
                    "name": "trip_count",
                    "value_type": 2,
                    "description": "Number of completed trips",
                },
            ],
            "ttl_seconds": 86400,
            "online": True,
            "description": "Driver statistics feature view",
        },
    )
    assert response.status_code == 201

    response = fastapi_test_app.post(
        "/feature_services",
        json={
            "name": "driver_activity_v1",
            "project": "demo_project",
            "features": [
                {
                    "feature_view_name": "driver_stats_for_service",
                    "feature_names": ["trip_count"],
                }
            ],
            "description": "Driver activity feature service",
            "owner": "ml-team",
        },
    )
    assert response.status_code == 201
    data = response.json()
    assert data["name"] == "driver_activity_v1"
    assert data["status"] == "applied"

    response = fastapi_test_app.get(
        "/feature_services/driver_activity_v1?project=demo_project"
    )
    assert response.status_code == 200
    data = response.json()
    assert data["spec"]["name"] == "driver_activity_v1"
    projections = data["spec"]["features"]
    assert len(projections) == 1
    assert projections[0]["featureViewName"] == "driver_stats_for_service"
    assert len(projections[0]["featureColumns"]) == 1
    assert projections[0]["featureColumns"][0]["name"] == "trip_count"

    response = fastapi_test_app.get("/feature_services?project=demo_project")
    assert response.status_code == 200
    listed = next(
        fs
        for fs in response.json()["featureServices"]
        if fs["spec"]["name"] == "driver_activity_v1"
    )
    listed_projection = listed["spec"]["features"][0]
    assert listed_projection["featureColumns"][0]["name"] == "trip_count"

    response = fastapi_test_app.post(
        "/feature_services",
        json={
            "name": "driver_activity_all",
            "project": "demo_project",
            "features": [
                {"feature_view_name": "driver_stats_for_service"},
            ],
            "description": "All features from the feature view",
        },
    )
    assert response.status_code == 201

    response = fastapi_test_app.get(
        "/feature_services/driver_activity_all?project=demo_project"
    )
    assert response.status_code == 200
    all_features_projection = response.json()["spec"]["features"][0]
    assert all_features_projection["featureViewName"] == "driver_stats_for_service"
    assert len(all_features_projection["featureColumns"]) == 1
    assert all_features_projection["featureColumns"][0]["name"] == "trip_count"

    response = fastapi_test_app.delete(
        "/feature_services/driver_activity_all?project=demo_project"
    )
    assert response.status_code == 200

    response = fastapi_test_app.delete(
        "/feature_services/driver_activity_v1?project=demo_project"
    )
    assert response.status_code == 200
    data = response.json()
    assert data["name"] == "driver_activity_v1"
    assert data["status"] == "deleted"

    response = fastapi_test_app.get(
        "/feature_services/driver_activity_v1?project=demo_project"
    )
    assert response.status_code == 404

    response = fastapi_test_app.delete(
        "/feature_views/driver_stats_for_service?project=demo_project"
    )
    assert response.status_code == 200


def _apply_permission_body(**overrides):
    body = {
        "name": "fv_reader",
        "project": "demo_project",
        "types": ["FEATURE_VIEW"],
        "actions": ["DESCRIBE"],
        "policy": {"role_based_policy": {"roles": ["reader"]}},
    }
    body.update(overrides)
    return body


def test_apply_and_delete_permission_via_rest(fastapi_test_app):
    """Test POST /permissions and DELETE /permissions/{name} endpoints."""
    response = fastapi_test_app.post("/permissions", json=_apply_permission_body())
    assert response.status_code == 201
    assert response.json()["status"] == "applied"

    response = fastapi_test_app.get("/permissions/fv_reader?project=demo_project")
    assert response.status_code == 200
    spec = response.json()["spec"]
    assert spec["types"] == ["FEATURE_VIEW"]
    assert spec["actions"] == ["DESCRIBE"]

    response = fastapi_test_app.delete("/permissions/fv_reader?project=demo_project")
    assert response.status_code == 200

    response = fastapi_test_app.get("/permissions/fv_reader?project=demo_project")
    assert response.status_code == 404


@pytest.mark.parametrize(
    "overrides, invalid_name",
    [
        ({"types": ["feature_view"]}, "feature_view"),
        ({"types": ["FEATURE_VIEW", "FEATURE_VIWE"]}, "FEATURE_VIWE"),
        ({"actions": ["describe"]}, "describe"),
        ({"actions": ["DESCRIBE", "READ"]}, "READ"),
    ],
)
def test_apply_permission_rejects_unknown_names_via_rest(
    fastapi_test_app, overrides, invalid_name
):
    """Unknown types or actions must be rejected instead of silently dropped."""
    response = fastapi_test_app.post(
        "/permissions", json=_apply_permission_body(**overrides)
    )
    assert response.status_code == 400
    detail = response.json()["detail"]
    assert invalid_name in detail
    assert "Valid options are" in detail

    response = fastapi_test_app.get("/permissions/fv_reader?project=demo_project")
    assert response.status_code == 404


@pytest.mark.parametrize("policy", [{}, {"role_based_policy": None}])
def test_apply_permission_rejects_empty_policy_via_rest(fastapi_test_app, policy):
    """A request without a policy must not store an empty (unreadable) policy."""
    response = fastapi_test_app.post(
        "/permissions", json=_apply_permission_body(policy=policy)
    )
    assert response.status_code == 422
    assert "allow_all_policy" in response.json()["detail"]

    response = fastapi_test_app.get("/permissions/fv_reader?project=demo_project")
    assert response.status_code == 404


def test_apply_allow_all_permission_via_rest(fastapi_test_app):
    """An explicit allow_all_policy is stored and read back."""
    response = fastapi_test_app.post(
        "/permissions",
        json=_apply_permission_body(policy={"allow_all_policy": {}}),
    )
    assert response.status_code == 201

    response = fastapi_test_app.get("/permissions/fv_reader?project=demo_project")
    assert response.status_code == 200
    assert response.json()["spec"]["policy"] == {"allowAllPolicy": {}}

    response = fastapi_test_app.delete("/permissions/fv_reader?project=demo_project")
    assert response.status_code == 200


def test_metrics_resource_counts_nonexistent_project(fastapi_test_app):
    """Test /metrics/resource_counts with a non-existent project returns empty data."""
    response = fastapi_test_app.get(
        "/metrics/resource_counts?project=nonexistent_project"
    )
    assert response.status_code == 200
    data = response.json()

    counts = data["counts"]
    for value in counts.values():
        assert value == 0
    assert data["featureServices"] == []
    assert data["featureViews"] == []
    assert "registryLastUpdated" in data


def test_registry_refresh_via_rest(fastapi_test_app):
    """POST /registry/refresh invalidates the registry cache and returns 200."""
    response = fastapi_test_app.post("/registry/refresh")
    assert response.status_code == 200


def test_registry_refresh_via_rest_error():
    """POST /registry/refresh returns 500 when refresh fails."""
    from unittest.mock import patch

    from feast.api.registry.rest import register_all_routes
    from feast.registry_server import RegistryServer

    tmp_dir = tempfile.TemporaryDirectory()
    registry_path = os.path.join(tmp_dir.name, "registry.db")

    config = {
        "registry": registry_path,
        "project": "demo_project",
        "provider": "local",
        "offline_store": {"type": "file"},
        "online_store": {"type": "sqlite", "path": ":memory:"},
    }
    from fastapi import FastAPI

    from feast.repo_config import RepoConfig

    store = FeatureStore(config=RepoConfig.model_validate(config))
    store.apply([])

    app = FastAPI()
    grpc_handler = RegistryServer(store.registry, store=store)
    register_all_routes(app, grpc_handler, store=store)

    with patch.object(store, "refresh_registry", side_effect=Exception("db error")):
        client = TestClient(app, raise_server_exceptions=False)
        response = client.post("/registry/refresh")
        assert response.status_code == 500

    tmp_dir.cleanup()


@pytest.mark.parametrize(
    "list_fn",
    [
        rest_utils.list_entities,
        rest_utils.list_feature_views,
        rest_utils.list_feature_services,
        rest_utils.list_data_sources,
        rest_utils.list_saved_datasets,
        rest_utils.list_features,
        rest_utils.list_label_views,
        rest_utils.list_labels,
    ],
)
def test_list_helpers_do_not_swallow_base_exceptions(list_fn):
    # Regular errors are reported through err_msg, but KeyboardInterrupt /
    # SystemExit must propagate instead of turning into an empty result.
    with patch.object(rest_utils, "grpc_call", side_effect=KeyboardInterrupt):
        with pytest.raises(KeyboardInterrupt):
            list_fn(grpc_handler=MagicMock(), project="p", allow_cache=True)


def test_list_all_projects_does_not_swallow_base_exceptions():
    with patch.object(rest_utils, "grpc_call", side_effect=KeyboardInterrupt):
        with pytest.raises(KeyboardInterrupt):
            rest_utils.list_all_projects(grpc_handler=MagicMock(), allow_cache=True)


def test_get_all_project_resources_does_not_swallow_base_exceptions():
    with patch.object(rest_utils, "list_entities", side_effect=KeyboardInterrupt):
        with pytest.raises(KeyboardInterrupt):
            rest_utils.get_all_project_resources(
                grpc_handler=MagicMock(), project="p", allow_cache=True
            )


def test_validate_projects_does_not_swallow_base_exceptions():
    with patch.object(search, "list_all_projects", side_effect=KeyboardInterrupt):
        with pytest.raises(KeyboardInterrupt):
            search._validate_projects(["p"], MagicMock(), allow_cache=True)


def test_openlineage_hides_lineage_from_user_without_projects(tmp_path):
    """A user allowed no Feast project must see no lineage, not all of it."""
    from fastapi import FastAPI

    from feast.api.registry import rest as rest_module
    from feast.openlineage.config import OpenLineageConfig, OpenLineageConsumerConfig
    from feast.openlineage.store import OpenLineageStore
    from feast.permissions import security_manager as sm_module

    connection_string = f"sqlite:///{tmp_path}/lineage.db"
    ol_store = OpenLineageStore(connection_string=connection_string)
    ol_store.initialize()
    ol_store.upsert_job("other-team", "secret_job", {"facets": {}})

    feast_store = MagicMock()
    feast_store.config.openlineage = OpenLineageConfig(
        enabled=True,
        consumer=OpenLineageConsumerConfig(
            enabled=True, connection_string=connection_string
        ),
    )
    app = FastAPI()
    rest_module._register_openlineage_consumer(app, feast_store)

    with (
        patch.object(sm_module, "get_security_manager", return_value=MagicMock()),
        patch.object(sm_module, "permitted_resources", return_value=[]),
    ):
        resp = TestClient(app).get("/lineage/openlineage/jobs")

    assert resp.status_code == 200
    assert resp.json()["jobs"] == []
