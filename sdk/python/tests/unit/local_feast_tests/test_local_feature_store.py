import sqlite3
from datetime import datetime, timedelta, timezone
from tempfile import mkstemp
from unittest.mock import AsyncMock, Mock, patch

import pandas as pd
import pytest
from pytest_lazyfixture import lazy_fixture

from feast import BatchFeatureView, utils
from feast.aggregation import Aggregation
from feast.batch_feature_view import batch_feature_view
from feast.data_format import AvroFormat, ParquetFormat
from feast.data_source import KafkaSource, PushMode, PushSource
from feast.diff.property_diff import TransitionType
from feast.entity import Entity
from feast.errors import ConflictingFeatureViewNames, FeatureViewNotFoundException
from feast.feast_object import ALL_RESOURCE_TYPES
from feast.feature_store import FeatureStore
from feast.feature_view import DUMMY_ENTITY_ID, DUMMY_ENTITY_NAME, FeatureView
from feast.field import Field
from feast.infra.offline_stores.file_source import FileSource, SavedDatasetFileStorage
from feast.infra.online_stores.dynamodb import DynamoDBOnlineStore
from feast.infra.online_stores.sqlite import SqliteOnlineStoreConfig
from feast.infra.registry.sql import SqlRegistryConfig
from feast.on_demand_feature_view import OnDemandFeatureView
from feast.permissions.action import AuthzedAction
from feast.permissions.permission import Permission
from feast.permissions.policy import RoleBasedPolicy
from feast.project import Project
from feast.repo_config import MaterializationConfig, RegistryConfig, RepoConfig
from feast.repo_contents import RepoContents
from feast.saved_dataset import SavedDataset
from feast.stream_feature_view import stream_feature_view
from feast.transformation.pandas_transformation import PandasTransformation
from feast.types import (
    Array,
    Bytes,
    Float32,
    Float64,
    Int64,
    String,
    ValueType,
    from_value_type,
)
from tests.universal.feature_repos.universal.feature_views import TAGS
from tests.utils.cli_repo_creator import CliRunner, get_example_repo
from tests.utils.data_source_test_creator import prep_file_source


@pytest.mark.parametrize(
    "test_feature_store",
    [lazy_fixture("feature_store_with_local_registry")],
)
def test_apply_entity(test_feature_store):
    entity = Entity(
        name="driver_car_id",
        description="Car driver id",
        tags={"team": "matchmaking"},
    )

    # Register Entity
    test_feature_store.apply(entity)

    entities = test_feature_store.list_entities()

    entity = entities[0]
    assert (
        len(entities) == 1
        and entity.name == "driver_car_id"
        and entity.description == "Car driver id"
        and "team" in entity.tags
        and entity.tags["team"] == "matchmaking"
    )

    test_feature_store.teardown()


@pytest.mark.parametrize(
    "test_feature_store",
    [lazy_fixture("feature_store_with_local_registry")],
)
def test_apply_feature_view(test_feature_store):
    # Create Feature Views
    batch_source = FileSource(
        file_format=ParquetFormat(),
        path="file://feast/*",
        timestamp_field="ts_col",
        created_timestamp_column="timestamp",
    )

    entity = Entity(name="fs1_my_entity_1", join_keys=["entity_id"])

    fv1 = FeatureView(
        name="my_feature_view_1",
        schema=[
            Field(name="fs1_my_feature_1", dtype=Int64),
            Field(name="fs1_my_feature_2", dtype=String),
            Field(name="fs1_my_feature_3", dtype=Array(String)),
            Field(name="fs1_my_feature_4", dtype=Array(Bytes)),
            Field(name="entity_id", dtype=Int64),
        ],
        entities=[entity],
        tags={"team": "matchmaking"},
        source=batch_source,
        ttl=timedelta(minutes=5),
    )

    bfv = BatchFeatureView(
        name="batch_feature_view",
        schema=[
            Field(name="fs1_my_feature_1", dtype=Int64),
            Field(name="fs1_my_feature_2", dtype=String),
            Field(name="fs1_my_feature_3", dtype=Array(String)),
            Field(name="fs1_my_feature_4", dtype=Array(Bytes)),
            Field(name="entity_id", dtype=Int64),
        ],
        udf=lambda df: df,
        entities=[entity],
        tags={"team": "matchmaking", "tag": "two"},
        source=batch_source,
        ttl=timedelta(minutes=5),
    )

    # Register Feature View
    test_feature_store.apply([entity, fv1, bfv])

    # List Feature Views
    assert len(test_feature_store.list_batch_feature_views({})) == 2
    feature_views = test_feature_store.list_batch_feature_views()
    assert (
        len(feature_views) == 2
        and feature_views[0].name == "my_feature_view_1"
        and feature_views[0].features[0].name == "fs1_my_feature_1"
        and feature_views[0].features[0].dtype == Int64
        and feature_views[0].features[1].name == "fs1_my_feature_2"
        and feature_views[0].features[1].dtype == String
        and feature_views[0].features[2].name == "fs1_my_feature_3"
        and feature_views[0].features[2].dtype == Array(String)
        and feature_views[0].features[3].name == "fs1_my_feature_4"
        and feature_views[0].features[3].dtype == Array(Bytes)
        and feature_views[0].entities[0] == "fs1_my_entity_1"
    )

    assert utils.tags_str_to_dict() == {}
    assert utils.tags_list_to_dict() is None
    assert utils.tags_list_to_dict([]) is None
    assert utils.tags_list_to_dict([""]) == {}
    assert utils.tags_list_to_dict(
        (
            "team : driver_performance, other:tag",
            "blanktag:",
            "other:two",
            "other:3",
            "missing",
        )
    ) == {"team": "driver_performance", "other": "3", "blanktag": ""}
    assert utils.has_all_tags({})

    tags_dict = {"team": "matchmaking"}
    tags_filter = utils.tags_str_to_dict("('team:matchmaking',)")
    assert tags_filter == tags_dict
    tags_filter = utils.tags_list_to_dict(("team:matchmaking", "test"))
    assert tags_filter == tags_dict

    # List Feature Views
    feature_views = test_feature_store.list_batch_feature_views(tags=tags_filter)
    assert (
        len(feature_views) == 2
        and utils.has_all_tags(feature_views[0].tags, tags_filter)
        and utils.has_all_tags(feature_views[1].tags, tags_filter)
        and feature_views[0].name == "my_feature_view_1"
        and feature_views[0].features[0].name == "fs1_my_feature_1"
        and feature_views[0].features[0].dtype == Int64
        and feature_views[0].features[1].name == "fs1_my_feature_2"
        and feature_views[0].features[1].dtype == String
        and feature_views[0].features[2].name == "fs1_my_feature_3"
        and feature_views[0].features[2].dtype == Array(String)
        and feature_views[0].features[3].name == "fs1_my_feature_4"
        and feature_views[0].features[3].dtype == Array(Bytes)
        and feature_views[0].entities[0] == "fs1_my_entity_1"
    )

    tags_dict = {"team": "matchmaking", "tag": "two"}
    tags_filter = utils.tags_list_to_dict((" team :matchmaking, tag: two ",))
    assert tags_filter == tags_dict

    # List Feature Views
    feature_views = test_feature_store.list_batch_feature_views(tags=tags_filter)
    assert (
        len(feature_views) == 1
        and utils.has_all_tags(feature_views[0].tags, tags_filter)
        and feature_views[0].name == "batch_feature_view"
        and feature_views[0].features[0].name == "fs1_my_feature_1"
        and feature_views[0].features[0].dtype == Int64
        and feature_views[0].features[1].name == "fs1_my_feature_2"
        and feature_views[0].features[1].dtype == String
        and feature_views[0].features[2].name == "fs1_my_feature_3"
        and feature_views[0].features[2].dtype == Array(String)
        and feature_views[0].features[3].name == "fs1_my_feature_4"
        and feature_views[0].features[3].dtype == Array(Bytes)
        and feature_views[0].entities[0] == "fs1_my_entity_1"
    )

    tags_dict = {"missing": "tag"}
    tags_filter = utils.tags_list_to_dict(("missing:tag,fdsa", "fdas"))
    assert tags_filter == tags_dict

    # List Feature Views
    assert len(test_feature_store.list_batch_feature_views(tags=tags_filter)) == 0

    test_feature_store.teardown()


@pytest.mark.parametrize(
    "test_feature_store",
    [lazy_fixture("feature_store_with_local_registry")],
)
def test_apply_feature_view_with_inline_batch_source(
    test_feature_store, simple_dataset_1
) -> None:
    """Test that a feature view and an inline batch source are both correctly applied."""
    with prep_file_source(df=simple_dataset_1, timestamp_field="ts_1") as file_source:
        entity = Entity(name="driver_entity", join_keys=["test_key"])
        driver_fv = FeatureView(
            name="driver_fv",
            entities=[entity],
            schema=[Field(name="test_key", dtype=Int64)],
            source=file_source,
        )

        test_feature_store.apply([entity, driver_fv])

        fvs = test_feature_store.list_batch_feature_views()
        dfv = fvs[0]
        assert len(fvs) == 1
        assert dfv == driver_fv

        ds = test_feature_store.list_data_sources()
        assert len(ds) == 1
        assert ds[0] == file_source


def test_apply_feature_view_with_inline_batch_source_from_repo() -> None:
    """Test that a feature view and an inline batch source are both correctly applied."""
    runner = CliRunner()
    with runner.local_repo(
        get_example_repo("example_feature_repo_with_inline_batch_source.py"), "file"
    ) as store:
        ds = store.list_data_sources()
        assert len(ds) == 1


@pytest.mark.parametrize(
    "test_feature_store",
    [lazy_fixture("feature_store_with_local_registry")],
)
def test_apply_feature_view_with_inline_stream_source(
    test_feature_store, simple_dataset_1
) -> None:
    """Test that a feature view and an inline stream source are both correctly applied."""
    with prep_file_source(df=simple_dataset_1, timestamp_field="ts_1") as file_source:
        entity = Entity(name="driver_entity", join_keys=["test_key"])

        stream_source = KafkaSource(
            name="kafka",
            timestamp_field="event_timestamp",
            kafka_bootstrap_servers="",
            message_format=AvroFormat(""),
            topic="topic",
            batch_source=file_source,
            watermark_delay_threshold=timedelta(days=1),
        )

        driver_fv = FeatureView(
            name="driver_fv",
            entities=[entity],
            schema=[Field(name="test_key", dtype=Int64)],
            source=stream_source,
        )

        test_feature_store.apply([entity, driver_fv])

        fvs = test_feature_store.list_batch_feature_views()
        assert len(fvs) == 1
        assert fvs[0] == driver_fv

        ds = test_feature_store.list_data_sources()
        assert len(ds) == 2
        if isinstance(ds[0], FileSource):
            assert ds[0] == file_source
            assert ds[1] == stream_source
        else:
            assert ds[0] == stream_source
            assert ds[1] == file_source


def test_apply_feature_view_with_inline_stream_source_from_repo() -> None:
    """Test that a feature view and an inline stream source are both correctly applied."""
    runner = CliRunner()
    with runner.local_repo(
        get_example_repo("example_feature_repo_with_inline_stream_source.py"), "file"
    ) as store:
        ds = store.list_data_sources()
        assert len(ds) == 2


@pytest.mark.parametrize(
    "test_feature_store",
    [lazy_fixture("feature_store_with_local_registry")],
)
def test_apply_entities_and_feature_views(test_feature_store):
    assert isinstance(test_feature_store, FeatureStore)
    # Create Feature Views
    batch_source = FileSource(
        file_format=ParquetFormat(),
        path="file://feast/*",
        timestamp_field="ts_col",
        created_timestamp_column="timestamp",
    )

    e1 = Entity(name="fs1_my_entity_1", description="something")

    e2 = Entity(name="fs1_my_entity_2", description="something")

    fv1 = FeatureView(
        name="my_feature_view_1",
        schema=[
            Field(name="fs1_my_feature_1", dtype=Int64),
            Field(name="fs1_my_feature_2", dtype=String),
            Field(name="fs1_my_feature_3", dtype=Array(String)),
            Field(name="fs1_my_feature_4", dtype=Array(Bytes)),
            Field(name="fs1_my_entity_1", dtype=Int64),
        ],
        entities=[e1],
        tags={"team": "matchmaking"},
        source=batch_source,
        ttl=timedelta(minutes=5),
    )

    fv2 = FeatureView(
        name="my_feature_view_2",
        schema=[
            Field(name="fs1_my_feature_1", dtype=Int64),
            Field(name="fs1_my_feature_2", dtype=String),
            Field(name="fs1_my_feature_3", dtype=Array(String)),
            Field(name="fs1_my_feature_4", dtype=Array(Bytes)),
            Field(name="fs1_my_entity_2", dtype=Int64),
        ],
        entities=[e2],
        tags={"team": "matchmaking"},
        source=batch_source,
        ttl=timedelta(minutes=5),
    )

    # Register Feature View
    test_feature_store.apply([fv1, e1, fv2, e2])

    fv1_actual = test_feature_store.get_feature_view("my_feature_view_1")
    e1_actual = test_feature_store.get_entity("fs1_my_entity_1")

    assert e1 == e1_actual
    assert fv2 != fv1_actual
    assert e2 != e1_actual

    test_feature_store.teardown()


@pytest.mark.parametrize(
    "test_feature_store",
    [lazy_fixture("feature_store_with_local_registry")],
)
def test_apply_dummy_entity_and_feature_view_columns(test_feature_store):
    assert isinstance(test_feature_store, FeatureStore)
    # Create Feature Views
    batch_source = FileSource(
        file_format=ParquetFormat(),
        path="file://feast/*",
        timestamp_field="ts_col",
        created_timestamp_column="timestamp",
    )

    e1 = Entity(
        name="fs1_my_entity_1", description="something", value_type=ValueType.INT64
    )

    fv_no_entity = FeatureView(
        name="my_feature_view_no_entity",
        schema=[
            Field(name="fs1_my_feature_1", dtype=Int64),
            Field(name="fs1_my_entity_1", dtype=Int64),
        ],
        entities=[],
        tags={"team": "matchmaking"},
        source=batch_source,
        ttl=timedelta(minutes=5),
    )
    fv_with_entity = FeatureView(
        name="my_feature_view_with_entity",
        schema=[
            Field(name="fs1_my_feature_1", dtype=Int64),
            Field(name="fs1_my_entity_1", dtype=Int64),
        ],
        entities=[e1],
        tags={"team": "matchmaking"},
        source=batch_source,
        ttl=timedelta(minutes=5),
    )

    # Check that the entity_columns are empty before applying
    assert fv_no_entity.entities == [DUMMY_ENTITY_NAME]
    assert fv_no_entity.entity_columns == []
    # Note that this test is a special case rooted in the entity being included in the schema
    assert fv_with_entity.entity_columns == [
        Field(name=e1.join_key, dtype=from_value_type(e1.value_type))
    ]
    # Register Feature View
    test_feature_store.apply([e1, fv_no_entity, fv_with_entity])
    fv_from_online_store = test_feature_store.get_feature_view(
        "my_feature_view_no_entity"
    )
    # Note that after the apply() the feature_view serializes the Dummy Entity ID
    assert fv_no_entity.entity_columns[0].name == DUMMY_ENTITY_ID
    assert fv_from_online_store.entity_columns[0].name == DUMMY_ENTITY_ID
    assert fv_from_online_store.entities == []
    assert fv_no_entity.entities == [DUMMY_ENTITY_NAME]
    assert fv_with_entity.entity_columns[0].name == e1.join_key

    test_feature_store.teardown()


@pytest.mark.parametrize(
    "test_feature_store",
    [lazy_fixture("feature_store_with_local_registry")],
)
def test_apply_permissions(test_feature_store):
    assert isinstance(test_feature_store, FeatureStore)

    permission = Permission(
        name="reader",
        types=ALL_RESOURCE_TYPES,
        policy=RoleBasedPolicy(roles=["reader"]),
        actions=[AuthzedAction.DESCRIBE],
    )

    # Register Permission
    test_feature_store.apply([permission])

    permissions = test_feature_store.list_permissions()
    assert len(permissions) == 1
    assert permissions[0] == permission

    # delete Permission
    test_feature_store.apply(objects=[], objects_to_delete=[permission], partial=False)

    permissions = test_feature_store.list_permissions()
    assert len(permissions) == 0

    test_feature_store.teardown()


@pytest.mark.parametrize(
    "test_feature_store",
    [lazy_fixture("feature_store_with_local_registry")],
)
def test_apply_delete_saved_dataset(test_feature_store):
    """Test that a saved dataset can be deleted using objects_to_delete with partial=False."""
    assert isinstance(test_feature_store, FeatureStore)

    saved_dataset = SavedDataset(
        name="my_saved_dataset",
        features=["driver_fv:conv_rate"],
        join_keys=["driver_id"],
        storage=SavedDatasetFileStorage(path="my_saved_dataset.parquet"),
    )
    test_feature_store.registry.apply_saved_dataset(
        saved_dataset, test_feature_store.project, commit=True
    )
    assert len(test_feature_store.list_saved_datasets()) == 1

    test_feature_store.apply(
        objects=[], objects_to_delete=[saved_dataset], partial=False
    )

    assert test_feature_store.list_saved_datasets() == []

    test_feature_store.teardown()


def _apply_feature_view_to_delete(test_feature_store, file_source):
    """Register an entity and a feature view, and return the feature view."""
    entity = Entity(
        name="driver_entity", join_keys=["test_key"], value_type=ValueType.INT64
    )
    driver_fv = FeatureView(
        name="driver_fv_to_delete",
        entities=[entity],
        schema=[Field(name="test_key", dtype=Int64)],
        source=file_source,
    )
    test_feature_store.apply([entity, driver_fv])

    fvs = test_feature_store.list_batch_feature_views()
    assert len(fvs) == 1
    assert fvs[0].name == driver_fv.name

    return driver_fv


def _deletion_source_dataframe():
    """Build the small source frame both deletion tests register against."""
    now = pd.Timestamp.utcnow().round("ms")
    return pd.DataFrame(
        {
            "test_key": [1, 2, 1, 3, 3],
            "feature_value": [0.1, 0.2, 0.3, 4.0, 5.0],
            "ts_1": [
                now,
                now - pd.Timedelta(hours=4),
                now - pd.Timedelta(hours=3),
                now - pd.Timedelta(hours=2),
                now - pd.Timedelta(hours=1),
            ],
        }
    )


@pytest.mark.parametrize(
    "test_feature_store",
    [lazy_fixture("feature_store_with_local_registry")],
)
def test_delete_feature_view(test_feature_store):
    """Test the delete_feature_view lifecycle documented in registry.md.

    Mirrors the end-to-end snippet in docs/getting-started/components/registry.md:
    list the object, delete it by name, list again to confirm it is gone, and
    check that fetching it afterwards raises FeatureViewNotFoundException.
    """
    assert isinstance(test_feature_store, FeatureStore)

    with prep_file_source(
        df=_deletion_source_dataframe(), timestamp_field="ts_1"
    ) as file_source:
        driver_fv = _apply_feature_view_to_delete(test_feature_store, file_source)

        # Delete the feature view by name
        test_feature_store.delete_feature_view(driver_fv.name)

        # Verify feature view is deleted
        assert len(test_feature_store.list_batch_feature_views()) == 0

        # Verify get_feature_view raises FeatureViewNotFoundException
        with pytest.raises(FeatureViewNotFoundException):
            test_feature_store.get_feature_view(driver_fv.name)

    test_feature_store.teardown()


@pytest.mark.parametrize(
    "test_feature_store",
    [lazy_fixture("feature_store_with_local_registry")],
)
def test_delete_feature_view_raises_when_missing(test_feature_store):
    """Deleting a feature view that was never registered raises, as documented."""
    assert isinstance(test_feature_store, FeatureStore)

    with pytest.raises(FeatureViewNotFoundException):
        test_feature_store.delete_feature_view("feature_view_that_does_not_exist")

    test_feature_store.teardown()


@pytest.mark.parametrize(
    "test_feature_store",
    [lazy_fixture("feature_store_with_local_registry")],
)
def test_apply_delete_feature_view(test_feature_store):
    """Test that a feature view can be deleted using objects_to_delete with partial=False.

    This is the `feast apply` path called out in the hint block in registry.md,
    and is distinct from the delete_feature_view path covered above.
    """
    assert isinstance(test_feature_store, FeatureStore)

    with prep_file_source(
        df=_deletion_source_dataframe(), timestamp_field="ts_1"
    ) as file_source:
        driver_fv = _apply_feature_view_to_delete(test_feature_store, file_source)

        # Delete the feature view using objects_to_delete
        test_feature_store.apply(
            objects=[], objects_to_delete=[driver_fv], partial=False
        )

        # Verify feature view is deleted
        assert len(test_feature_store.list_batch_feature_views()) == 0

        # Verify get_feature_view raises FeatureViewNotFoundException
        with pytest.raises(FeatureViewNotFoundException):
            test_feature_store.get_feature_view(driver_fv.name)

    test_feature_store.teardown()


@pytest.mark.parametrize(
    "test_feature_store",
    [lazy_fixture("feature_store_with_local_registry")],
)
@pytest.mark.parametrize("dataframe_source", [lazy_fixture("simple_dataset_1")])
def test_reapply_feature_view(test_feature_store, dataframe_source):
    with prep_file_source(df=dataframe_source, timestamp_field="ts_1") as file_source:
        e = Entity(name="id", join_keys=["id_join_key"])

        # Create Feature View
        fv1 = FeatureView(
            name="my_feature_view_1",
            schema=[Field(name="string_col", dtype=String)],
            entities=[e],
            source=file_source,
            ttl=timedelta(minutes=5),
        )

        # Register Feature View
        test_feature_store.apply([fv1, e])

        # Check Feature View
        fv_stored = test_feature_store.get_feature_view(fv1.name)
        assert len(fv_stored.materialization_intervals) == 0

        # Run materialization
        test_feature_store.materialize(datetime(2020, 1, 1), datetime(2021, 1, 1))

        # Check Feature View
        fv_stored = test_feature_store.get_feature_view(fv1.name)
        assert len(fv_stored.materialization_intervals) == 1

        # Apply again
        test_feature_store.apply([fv1])

        # Check Feature View
        fv_stored = test_feature_store.get_feature_view(fv1.name)
        assert len(fv_stored.materialization_intervals) == 1

        # Change and apply Feature View
        fv1 = FeatureView(
            name="my_feature_view_1",
            schema=[Field(name="int64_col", dtype=Int64)],
            entities=[e],
            source=file_source,
            ttl=timedelta(minutes=5),
        )
        test_feature_store.apply([fv1])

        # Check Feature View
        fv_stored = test_feature_store.get_feature_view(fv1.name)
        assert len(fv_stored.materialization_intervals) == 1

        # Change and apply Feature View, this time, only the name
        fv2 = FeatureView(
            name="my_feature_view_2",
            schema=[Field(name="int64_col", dtype=Int64)],
            entities=[e],
            source=file_source,
            ttl=timedelta(minutes=5),
        )
        test_feature_store.apply([fv2])

        # Check Feature View
        fv_stored = test_feature_store.get_feature_view(fv2.name)
        assert len(fv_stored.materialization_intervals) == 0

        test_feature_store.teardown()


@pytest.mark.parametrize(
    "test_feature_store",
    [lazy_fixture("feature_store_with_local_registry")],
)
@pytest.mark.parametrize("dataframe_source", [lazy_fixture("simple_dataset_1")])
def test_materialize_incremental_odfv_entity_name_differs_from_join_key(
    test_feature_store, dataframe_source
):
    """Regression test for https://github.com/feast-dev/feast/issues/5965.

    _materialize_odfv must resolve source feature views' join key *columns*
    (FeatureView.join_keys), not their entity *names* (FeatureView.entities),
    when building the entity_df and querying the offline store. Before the
    fix, this failed whenever an Entity's name differed from its join_keys.
    """
    with prep_file_source(df=dataframe_source, timestamp_field="ts_1") as file_source:
        # Entity name ("id") intentionally differs from its join key
        # ("id_join_key"), mirroring the exact repro from the issue.
        e = Entity(name="id", join_keys=["id_join_key"])

        source_fv = FeatureView(
            name="my_feature_view_1",
            schema=[Field(name="float_col", dtype=Float32)],
            entities=[e],
            source=file_source,
            ttl=timedelta(days=3650),
        )

        def transform(features_df: pd.DataFrame) -> pd.DataFrame:
            out = pd.DataFrame()
            out["label"] = features_df["float_col"].apply(
                lambda v: "high" if v >= 1 else "low"
            )
            return out

        odfv = OnDemandFeatureView(
            name="my_odfv",
            entities=[e],
            sources=[source_fv],
            schema=[Field(name="label", dtype=String)],
            feature_transformation=PandasTransformation(
                udf=transform, udf_string="transform"
            ),
            write_to_online_store=True,
        )

        test_feature_store.apply([e, source_fv, odfv])

        # Should not raise. Before the fix, this raised
        # FeastJoinKeysDuringMaterialization because _materialize_odfv
        # queried the offline store for a column named "id" (the entity
        # name) instead of "id_join_key" (the actual join key column).
        test_feature_store.materialize_incremental(end_date=datetime.now(timezone.utc))

        response = test_feature_store.get_online_features(
            features=["my_odfv:label"],
            entity_rows=[{"id_join_key": 1}],
        ).to_dict()
        assert response["label"][0] is not None

        test_feature_store.teardown()


@pytest.mark.parametrize(
    "test_feature_store",
    [lazy_fixture("feature_store_with_local_registry")],
)
def test_materialize_odfv_with_source_field_mapping(test_feature_store, tmp_path):
    """The source file names its columns differently from the feature view."""
    now = datetime.now(timezone.utc).replace(microsecond=0)
    path = tmp_path / "orders.parquet"
    pd.DataFrame(
        {
            "cust": [1, 1, 2],
            "amt": [10, 25, 40],
            "ts": [now - timedelta(hours=h) for h in (3, 1, 2)],
        }
    ).to_parquet(path)

    customer = Entity(
        name="customer", join_keys=["customer_id"], value_type=ValueType.INT64
    )
    orders = FeatureView(
        name="orders",
        entities=[customer],
        schema=[
            Field(name="customer_id", dtype=Int64),
            Field(name="amount", dtype=Int64),
        ],
        source=FileSource(
            path=str(path),
            timestamp_field="ordered_at",
            field_mapping={"cust": "customer_id", "amt": "amount", "ts": "ordered_at"},
        ),
        ttl=timedelta(days=1),
    )

    def double(inputs: pd.DataFrame) -> pd.DataFrame:
        return pd.DataFrame({"amount_doubled": inputs["amount"] * 2})

    doubled_orders = OnDemandFeatureView(
        name="doubled_orders",
        entities=[customer],
        sources=[orders],
        schema=[Field(name="amount_doubled", dtype=Int64)],
        feature_transformation=PandasTransformation(udf=double, udf_string="double"),
        write_to_online_store=True,
    )
    test_feature_store.apply([customer, orders, doubled_orders])

    test_feature_store.materialize(now - timedelta(days=1), now)

    response = test_feature_store.get_online_features(
        features=["orders:amount", "doubled_orders:amount_doubled"],
        entity_rows=[{"customer_id": 1}, {"customer_id": 2}],
    ).to_dict()
    assert response["amount"] == [25, 40]
    assert response["amount_doubled"] == [50, 80]

    test_feature_store.teardown()


@pytest.mark.parametrize(
    "test_feature_store",
    [
        lazy_fixture("feature_store_with_local_registry"),
        lazy_fixture("feature_store_with_duckdb"),
    ],
)
@pytest.mark.parametrize("mixed_tz", [False, True])
def test_materialize_odfv_sources_updated_at_different_times(
    test_feature_store, tmp_path, mixed_tz
):
    """Sources last updated at different times still combine at the newest.

    Regression test for
    https://github.com/feast-dev/feast/issues/7566: materializing also
    transformed each entity as of the older source update, where the
    newer source had no value yet, and that row could win online. With
    ``mixed_tz``, one source stores naive timestamps and the other
    tz-aware ones, which must not break picking the newest timestamp.
    Runs on both offline stores: Dask normalises timestamps itself, so
    only the DuckDB case guards the mixed-tz regression.
    """
    now = datetime.now(timezone.utc).replace(microsecond=0)
    driver = Entity(name="driver", join_keys=["driver_id"], value_type=ValueType.INT64)

    def source_view(name, value, hours_ago, tz_aware=True):
        path = tmp_path / f"{name}.parquet"
        event_timestamp = now - timedelta(hours=hours_ago)
        if not tz_aware:
            event_timestamp = event_timestamp.replace(tzinfo=None)
        pd.DataFrame(
            {
                "driver_id": [1, 2],
                name: [value, value],
                "event_timestamp": [event_timestamp] * 2,
            }
        ).to_parquet(path)
        return FeatureView(
            name=f"{name}_view",
            entities=[driver],
            ttl=timedelta(days=7),
            schema=[Field(name=name, dtype=Float64)],
            source=FileSource(path=str(path), timestamp_field="event_timestamp"),
        )

    a_view = source_view("a", 1.0, hours_ago=10, tz_aware=not mixed_tz)
    b_view = source_view("b", 100.0, hours_ago=1)

    def total(inputs: pd.DataFrame) -> pd.DataFrame:
        return pd.DataFrame({"total": inputs["a"] + inputs["b"]})

    total_view = OnDemandFeatureView(
        name="total_view",
        entities=[driver],
        sources=[a_view, b_view],
        schema=[Field(name="total", dtype=Float64)],
        feature_transformation=PandasTransformation(udf=total, udf_string="total"),
        write_to_online_store=True,
    )
    test_feature_store.apply([driver, a_view, b_view, total_view])

    test_feature_store.materialize(now - timedelta(days=2), now)

    response = test_feature_store.get_online_features(
        features=["total_view:total"],
        entity_rows=[{"driver_id": 1}, {"driver_id": 2}],
    ).to_dict()
    assert response["total"] == [101.0, 101.0]

    test_feature_store.teardown()


def test_apply_conflicting_feature_view_names(feature_store_with_local_registry):
    """Test applying feature views with non-case-insensitively unique names"""
    driver = Entity(name="driver", join_keys=["driver_id"])
    customer = Entity(name="customer", join_keys=["customer_id"])

    driver_stats = FeatureView(
        name="driver_hourly_stats",
        entities=[driver],
        schema=[Field(name="driver_id", dtype=Int64)],
        ttl=timedelta(seconds=10),
        online=False,
        source=FileSource(path="driver_stats.parquet"),
        tags={},
    )

    customer_stats = FeatureView(
        name="DRIVER_HOURLY_STATS",
        entities=[customer],
        schema=[Field(name="customer_id", dtype=Int64)],
        ttl=timedelta(seconds=10),
        online=False,
        source=FileSource(path="customer_stats.parquet"),
        tags={},
    )
    with pytest.raises(ConflictingFeatureViewNames) as exc_info:
        feature_store_with_local_registry.apply([driver_stats, customer_stats])

    assert "Feature view names must be case-insensitively unique" in str(exc_info.value)

    feature_store_with_local_registry.teardown()


@pytest.mark.parametrize(
    "test_feature_store",
    [lazy_fixture("feature_store_with_local_registry")],
)
def test_apply_stream_feature_view(test_feature_store, simple_dataset_1) -> None:
    """Test that a stream feature view is correctly applied."""
    with prep_file_source(df=simple_dataset_1, timestamp_field="ts_1") as file_source:
        entity = Entity(name="driver_entity", join_keys=["test_key"])

        stream_source = KafkaSource(
            name="kafka",
            timestamp_field="event_timestamp",
            kafka_bootstrap_servers="",
            message_format=AvroFormat(""),
            topic="topic",
            batch_source=file_source,
            watermark_delay_threshold=timedelta(days=1),
        )

        @stream_feature_view(
            entities=[entity],
            ttl=timedelta(days=30),
            owner="test@example.com",
            online=True,
            schema=[Field(name="dummy_field", dtype=Float32)],
            description="desc",
            aggregations=[
                Aggregation(
                    column="dummy_field",
                    function="max",
                    time_window=timedelta(days=1),
                ),
                Aggregation(
                    column="dummy_field2",
                    function="count",
                    time_window=timedelta(days=24),
                ),
            ],
            timestamp_field="event_timestamp",
            mode="spark",
            source=stream_source,
            tags={},
        )
        def simple_sfv(df):
            return df

        test_feature_store.apply([entity, simple_sfv])

        stream_feature_views = test_feature_store.list_stream_feature_views()
        assert len(stream_feature_views) == 1
        assert stream_feature_views[0] == simple_sfv

        features = test_feature_store.get_online_features(
            features=["simple_sfv:dummy_field"],
            entity_rows=[{"test_key": 1001}],
        ).to_dict(include_event_timestamps=True)

        assert "test_key" in features
        assert features["test_key"] == [1001]
        assert "dummy_field" in features
        assert features["dummy_field"] == [None]


@pytest.mark.parametrize(
    "test_feature_store",
    [lazy_fixture("feature_store_with_local_registry")],
)
def test_apply_stream_feature_view_udf(test_feature_store, simple_dataset_1) -> None:
    """Test that a stream feature view with a udf is correctly applied."""
    with prep_file_source(df=simple_dataset_1, timestamp_field="ts_1") as file_source:
        entity = Entity(name="driver_entity", join_keys=["test_key"])

        stream_source = KafkaSource(
            name="kafka",
            timestamp_field="event_timestamp",
            kafka_bootstrap_servers="",
            message_format=AvroFormat(""),
            topic="topic",
            batch_source=file_source,
            watermark_delay_threshold=timedelta(days=1),
        )

        @stream_feature_view(
            entities=[entity],
            ttl=timedelta(days=30),
            owner="test@example.com",
            online=True,
            schema=[Field(name="dummy_field", dtype=Float32)],
            description="desc",
            aggregations=[
                Aggregation(
                    column="dummy_field",
                    function="max",
                    time_window=timedelta(days=1),
                ),
                Aggregation(
                    column="dummy_field2",
                    function="count",
                    time_window=timedelta(days=24),
                ),
            ],
            timestamp_field="event_timestamp",
            mode="spark",
            source=stream_source,
            tags={},
        )
        def pandas_view(pandas_df):
            import pandas as pd

            assert type(pandas_df) == pd.DataFrame
            df = pandas_df.transform(lambda x: x + 10)
            df.insert(2, "C", [20.2, 230.0, 34.0], True)
            return df

        import pandas as pd

        test_feature_store.apply([entity, pandas_view])

        stream_feature_views = test_feature_store.list_stream_feature_views()
        assert len(stream_feature_views) == 1
        assert stream_feature_views[0] == pandas_view

        sfv = stream_feature_views[0]

        df = pd.DataFrame({"A": [1, 2, 3], "B": [10, 20, 30]})
        new_df = sfv.udf(df)
        expected_df = pd.DataFrame(
            {"A": [11, 12, 13], "B": [20, 30, 40], "C": [20.2, 230.0, 34.0]}
        )
        assert new_df.equals(expected_df)


@pytest.mark.parametrize(
    "test_feature_store",
    [lazy_fixture("feature_store_with_local_registry")],
)
def test_apply_batch_source(test_feature_store, simple_dataset_1) -> None:
    """Test that a batch source is applied correctly."""
    with prep_file_source(df=simple_dataset_1, timestamp_field="ts_1") as file_source:
        # Store original timestamps before applying
        original_created = file_source.created_timestamp
        original_updated = file_source.last_updated_timestamp

        test_feature_store.apply([file_source])

        ds = test_feature_store.list_data_sources()
        assert len(ds) == 1
        assert ds[0] == file_source

        # Verify timestamps are handled correctly during apply/registry operations
        applied_source = ds[0]
        assert applied_source.created_timestamp == original_created
        assert applied_source.last_updated_timestamp >= original_updated

        # Verify timestamps are included in protobuf representation
        proto = applied_source.to_proto()
        assert proto.HasField("meta")
        assert proto.meta.HasField("created_timestamp")
        assert proto.meta.HasField("last_updated_timestamp")

        # Verify roundtrip serialization preserves timestamps
        from feast.data_source import DataSource

        roundtrip_source = DataSource.from_proto(proto)
        assert roundtrip_source.created_timestamp == original_created
        assert (
            roundtrip_source.last_updated_timestamp
            == applied_source.last_updated_timestamp
        )


@pytest.mark.parametrize(
    "test_feature_store",
    [lazy_fixture("feature_store_with_local_registry")],
)
def test_apply_stream_source(test_feature_store, simple_dataset_1) -> None:
    """Test that a stream source is applied correctly."""
    with prep_file_source(df=simple_dataset_1, timestamp_field="ts_1") as file_source:
        stream_source = KafkaSource(
            name="kafka",
            timestamp_field="event_timestamp",
            kafka_bootstrap_servers="",
            message_format=AvroFormat(""),
            topic="topic",
            batch_source=file_source,
            watermark_delay_threshold=timedelta(days=1),
            tags=TAGS,
        )

        # Store original timestamps before applying
        original_stream_created = stream_source.created_timestamp
        original_stream_updated = stream_source.last_updated_timestamp
        original_file_created = file_source.created_timestamp
        original_file_updated = file_source.last_updated_timestamp

        test_feature_store.apply([stream_source])

        assert len(test_feature_store.list_data_sources(tags=TAGS)) == 1
        ds = test_feature_store.list_data_sources()
        assert len(ds) == 2

        # Find the applied sources
        applied_stream_source = None
        applied_file_source = None
        for source in ds:
            if isinstance(source, FileSource):
                applied_file_source = source
            else:
                applied_stream_source = source

        assert applied_file_source == file_source
        assert applied_stream_source == stream_source

        assert applied_stream_source.created_timestamp == original_stream_created
        assert applied_stream_source.last_updated_timestamp >= original_stream_updated
        assert applied_file_source.created_timestamp == original_file_created
        assert applied_file_source.last_updated_timestamp >= original_file_updated

        stream_proto = applied_stream_source.to_proto()
        assert stream_proto.HasField("meta")
        assert stream_proto.meta.HasField("created_timestamp")
        assert stream_proto.meta.HasField("last_updated_timestamp")

        file_proto = applied_file_source.to_proto()
        assert file_proto.HasField("meta")
        assert file_proto.meta.HasField("created_timestamp")
        assert file_proto.meta.HasField("last_updated_timestamp")


def test_apply_stream_source_from_repo() -> None:
    """Test that a stream source is applied correctly."""
    runner = CliRunner()
    with runner.local_repo(
        get_example_repo("example_feature_repo_with_stream_source.py"), "file"
    ) as store:
        ds = store.list_data_sources()
        assert len(ds) == 2


@pytest.fixture
def feature_store_with_local_registry():
    fd, registry_path = mkstemp()
    fd, online_store_path = mkstemp()
    return FeatureStore(
        config=RepoConfig(
            registry=registry_path,
            project="default",
            provider="local",
            online_store=SqliteOnlineStoreConfig(path=online_store_path),
            entity_key_serialization_version=3,
        )
    )


@pytest.fixture
def feature_store_with_duckdb():
    fd, registry_path = mkstemp()
    fd, online_store_path = mkstemp()
    return FeatureStore(
        config=RepoConfig(
            registry=registry_path,
            project="default",
            provider="local",
            online_store=SqliteOnlineStoreConfig(path=online_store_path),
            offline_store={"type": "duckdb"},
            entity_key_serialization_version=3,
        )
    )


def _sqlite_tables(path) -> set:
    conn = sqlite3.connect(path)
    try:
        return {
            row[0] for row in conn.execute("SELECT name FROM sqlite_master").fetchall()
        }
    finally:
        conn.close()


def _sqlite_store_config(
    tmp_path,
    project: str,
    online_store: str = "online_store.db",
    offline_store: str = "dask",
) -> RepoConfig:
    return RepoConfig(
        registry=str(tmp_path / "registry.db"),
        project=project,
        provider="local",
        online_store=SqliteOnlineStoreConfig(path=str(tmp_path / online_store)),
        offline_store={"type": offline_store},
        entity_key_serialization_version=3,
    )


def _plan_and_apply(store: FeatureStore, entity: Entity, feature_views) -> None:
    """Applies like `feast apply` does: plan against the registry, then apply the diffs."""
    repo_contents = RepoContents(
        projects=[Project(name=store.project)],
        data_sources=[fv.batch_source for fv in feature_views],
        feature_views=list(feature_views),
        on_demand_feature_views=[],
        stream_feature_views=[],
        label_views=[],
        entities=[entity],
        feature_services=[],
        permissions=[],
    )
    registry_diff, infra_diff, new_infra = store.plan(repo_contents)
    store._apply_diffs(registry_diff, infra_diff, new_infra)


def _driver_stats_view(tmp_path, entity: Entity, name: str) -> FeatureView:
    return FeatureView(
        name=name,
        entities=[entity],
        schema=[Field(name="conv_rate", dtype=Float32)],
        source=FileSource(
            path=str(tmp_path / "driver_stats.parquet"),
            timestamp_field="event_timestamp",
        ),
    )


def test_apply_after_teardown_recreates_online_store_tables(tmp_path):
    config = _sqlite_store_config(tmp_path, "teardown_apply")
    online_store_path = tmp_path / "online_store.db"
    entity = Entity(name="driver", join_keys=["driver_id"], value_type=ValueType.INT64)
    feature_view = _driver_stats_view(tmp_path, entity, "driver_stats")

    store = FeatureStore(config=config)
    _plan_and_apply(store, entity, [feature_view])
    assert "teardown_apply_driver_stats" in _sqlite_tables(online_store_path)

    store.teardown()
    assert not online_store_path.exists()

    store = FeatureStore(config=config)
    _plan_and_apply(store, entity, [feature_view])
    assert "teardown_apply_driver_stats" in _sqlite_tables(online_store_path)

    store.teardown()


def test_materialize_transformation_view_with_pull_latest_features(tmp_path) -> None:
    """A transformation must see all feature values in the time range."""
    end = datetime(2026, 11, 30, tzinfo=timezone.utc)
    pd.DataFrame(
        {
            "user_id": [1, 1, 1],
            "amount": [10.0, 20.0, 30.0],
            "event_timestamp": [end - timedelta(hours=h) for h in (3, 2, 1)],
        }
    ).to_parquet(tmp_path / "transactions.parquet")
    user = Entity(name="user", join_keys=["user_id"])
    transactions = FileSource(
        path=str(tmp_path / "transactions.parquet"), timestamp_field="event_timestamp"
    )

    @batch_feature_view(
        mode="pandas",
        # The decorator is annotated List[str] but requires Entity objects.
        entities=[user],  # type: ignore[list-item]
        source=transactions,
        schema=[
            Field(name="user_id", dtype=Int64),
            Field(name="sum_amount", dtype=Float32),
            Field(name="count_amount", dtype=Int64),
        ],
        offline=False,
    )
    def user_amount_stats(df: pd.DataFrame) -> pd.DataFrame:
        return (
            df.groupby("user_id")
            .agg(
                sum_amount=("amount", "sum"),
                count_amount=("amount", "count"),
                event_timestamp=("event_timestamp", "max"),
            )
            .reset_index()
        )

    config = _sqlite_store_config(tmp_path, "pull_latest")
    config.materialization_config = MaterializationConfig(pull_latest_features=True)
    store = FeatureStore(config=config)
    store.apply([user, user_amount_stats])
    store.materialize(end - timedelta(days=1), end)

    online = store.get_online_features(
        features=["user_amount_stats:sum_amount", "user_amount_stats:count_amount"],
        entity_rows=[{"user_id": 1}],
    ).to_dict()
    assert online["sum_amount"] == [60.0]
    assert online["count_amount"] == [3]


def test_materialize_push_source_view_with_batch_field_mapping(tmp_path) -> None:
    """Materialization reads the batch source of a push source, so it must use
    the batch source's field mapping."""
    end = datetime(2026, 11, 30, tzinfo=timezone.utc)
    pd.DataFrame(
        {
            "driver_id": [1, 2],
            "raw_score": [0.5, 0.7],
            "event_timestamp": [end - timedelta(hours=1)] * 2,
        }
    ).to_parquet(tmp_path / "driver_scores.parquet")
    driver = Entity(name="driver", join_keys=["driver_id"])
    scores = FileSource(
        name="driver_scores",
        path=str(tmp_path / "driver_scores.parquet"),
        timestamp_field="event_timestamp",
        field_mapping={"raw_score": "score"},
    )
    scores_push = PushSource(name="driver_scores_push", batch_source=scores)
    driver_scores = FeatureView(
        name="driver_scores",
        entities=[driver],
        schema=[Field(name="score", dtype=Float32)],
        source=scores_push,
        ttl=timedelta(days=1),
    )

    store = FeatureStore(config=_sqlite_store_config(tmp_path, "push_field_mapping"))
    store.apply([driver, scores, scores_push, driver_scores])
    store.materialize(end - timedelta(days=1), end)

    online = store.get_online_features(
        features=["driver_scores:score"],
        entity_rows=[{"driver_id": 1}, {"driver_id": 2}],
    ).to_dict()
    assert online["score"] == pytest.approx([0.5, 0.7])


@pytest.mark.parametrize("offline_store", ["dask", "duckdb"])
def test_push_to_offline_store_with_batch_field_mapping(
    tmp_path, offline_store: str
) -> None:
    """Offline writes go to the batch source, so the pushed rows must keep the
    source column names and be mapped only when they are read back."""
    now = datetime(2026, 11, 30, tzinfo=timezone.utc)
    path = tmp_path / "driver_scores.parquet"
    pd.DataFrame(
        {
            "driver_id": [1],
            "raw_score": [0.5],
            "event_timestamp": [now - timedelta(hours=2)],
        }
    ).to_parquet(path)
    driver = Entity(name="driver", join_keys=["driver_id"])
    scores = FileSource(
        name="driver_scores",
        path=str(path),
        timestamp_field="event_timestamp",
        field_mapping={"raw_score": "score"},
    )
    scores_push = PushSource(name="driver_scores_push", batch_source=scores)
    driver_scores = FeatureView(
        name="driver_scores",
        entities=[driver],
        schema=[Field(name="score", dtype=Float64)],
        source=scores_push,
        ttl=timedelta(days=1),
    )

    store = FeatureStore(
        config=_sqlite_store_config(
            tmp_path, "push_offline_field_mapping", offline_store=offline_store
        )
    )
    store.apply([driver, scores, scores_push, driver_scores])
    store.push(
        "driver_scores_push",
        pd.DataFrame(
            {
                "driver_id": [1],
                "raw_score": [0.9],
                "event_timestamp": [now - timedelta(hours=1)],
            }
        ),
        to=PushMode.ONLINE_AND_OFFLINE,
    )

    written = pd.read_parquet(path)
    assert list(written.columns) == ["driver_id", "raw_score", "event_timestamp"]
    assert sorted(written["raw_score"]) == [0.5, 0.9]

    historical = store.get_historical_features(
        entity_df=pd.DataFrame({"driver_id": [1], "event_timestamp": [now]}),
        features=["driver_scores:score"],
    ).to_df()
    assert historical["score"].tolist() == [0.9]


def test_registry_only_project_delete_keeps_tracked_infra(tmp_path):
    """`feast projects delete` only deletes registry metadata, not online store
    tables, so the tracked infra must survive it: a later apply of a renamed view
    still has to drop the obsolete table."""
    config = _sqlite_store_config(tmp_path, "projects_delete")
    online_store_path = tmp_path / "online_store.db"
    entity = Entity(name="driver", join_keys=["driver_id"], value_type=ValueType.INT64)

    store = FeatureStore(config=config)
    _plan_and_apply(store, entity, [_driver_stats_view(tmp_path, entity, "old_stats")])
    assert "projects_delete_old_stats" in _sqlite_tables(online_store_path)

    # Same as `feast projects delete`: registry metadata only, no teardown_infra.
    store.registry.delete_project("projects_delete")

    store = FeatureStore(config=config)
    _plan_and_apply(store, entity, [_driver_stats_view(tmp_path, entity, "new_stats")])

    tables = _sqlite_tables(online_store_path)
    assert "projects_delete_new_stats" in tables
    assert "projects_delete_old_stats" not in tables

    store.teardown()


def test_teardown_keeps_infra_of_other_projects_in_shared_registry(tmp_path):
    """Two projects share a file registry but not an online store. Tearing one
    down must not forget the other's tables, or a later apply of the other
    project can no longer drop the tables it removes."""
    entity = Entity(name="driver", join_keys=["driver_id"], value_type=ValueType.INT64)
    gone_config = _sqlite_store_config(tmp_path, "gone", "gone_online.db")
    kept_config = _sqlite_store_config(tmp_path, "kept", "kept_online.db")
    gone_online_store_path = tmp_path / "gone_online.db"
    kept_online_store_path = tmp_path / "kept_online.db"

    gone_store = FeatureStore(config=gone_config)
    _plan_and_apply(gone_store, entity, [_driver_stats_view(tmp_path, entity, "stats")])
    kept_store = FeatureStore(config=kept_config)
    _plan_and_apply(
        kept_store, entity, [_driver_stats_view(tmp_path, entity, "old_stats")]
    )
    assert "kept_old_stats" in _sqlite_tables(kept_online_store_path)

    gone_store = FeatureStore(config=gone_config)
    gone_store.teardown()
    assert not gone_online_store_path.exists()

    kept_store = FeatureStore(config=kept_config)
    tracked = {
        infra_object.name
        for infra_object in kept_store.registry.get_infra("kept").infra_objects
    }
    assert tracked == {"kept_old_stats"}

    _plan_and_apply(
        kept_store, entity, [_driver_stats_view(tmp_path, entity, "new_stats")]
    )
    tables = _sqlite_tables(kept_online_store_path)
    assert "kept_new_stats" in tables
    assert "kept_old_stats" not in tables
    assert not gone_online_store_path.exists()

    kept_store.teardown()


@pytest.mark.parametrize("registry_kind", ["file", "sql"])
def test_teardown_only_deletes_current_project_in_shared_registry(
    tmp_path, registry_kind
):
    """Tearing down one project in a shared registry must leave other projects intact."""
    if registry_kind == "file":
        shared_registry = RegistryConfig(
            path=str(tmp_path / "shared_registry.db"), cache_ttl_seconds=0
        )
    else:
        shared_registry = SqlRegistryConfig(
            registry_type="sql",
            path=f"sqlite:///{tmp_path / 'shared_registry.db'}",
            cache_ttl_seconds=0,
        )

    entity = Entity(name="driver", join_keys=["driver_id"], value_type=ValueType.INT64)
    gone_config = RepoConfig(
        project="gone",
        registry=shared_registry,
        provider="local",
        online_store=SqliteOnlineStoreConfig(path=str(tmp_path / "gone_online.db")),
        entity_key_serialization_version=3,
    )
    kept_config = RepoConfig(
        project="kept",
        registry=shared_registry,
        provider="local",
        online_store=SqliteOnlineStoreConfig(path=str(tmp_path / "kept_online.db")),
        entity_key_serialization_version=3,
    )

    gone_store = FeatureStore(config=gone_config)
    _plan_and_apply(
        gone_store, entity, [_driver_stats_view(tmp_path, entity, "gone_stats")]
    )

    kept_store = FeatureStore(config=kept_config)
    _plan_and_apply(
        kept_store, entity, [_driver_stats_view(tmp_path, entity, "kept_stats")]
    )

    gone_store.teardown()

    # Re-open kept_store against the shared registry to verify persisted state.
    kept_check = FeatureStore(config=kept_config)
    assert [p.name for p in kept_check.list_projects()] == ["kept"]
    assert [fv.name for fv in kept_check.list_feature_views()] == ["kept_stats"]
    assert [e.name for e in kept_check.list_entities()] == ["driver"]
    assert {
        obj.name for obj in kept_check.registry.get_infra("kept").infra_objects
    } == {"kept_kept_stats"}

    # Tearing down the already-deleted project again is a no-op and still leaves `kept` intact.
    FeatureStore(config=gone_config).teardown()
    kept_after_repeat = FeatureStore(config=kept_config)
    assert [p.name for p in kept_after_repeat.list_projects()] == ["kept"]
    assert [fv.name for fv in kept_after_repeat.list_feature_views()] == ["kept_stats"]

    kept_after_repeat.teardown()
    assert FeatureStore(config=kept_config).list_projects() == []


@pytest.mark.parametrize(
    "test_feature_store",
    [lazy_fixture("feature_store_with_local_registry")],
)
def test_apply_refreshes_registry_cache_sync_mode(test_feature_store):
    """Test that apply() refreshes registry cache when cache_mode is 'sync' (default)"""
    # Create a simple entity (no FeatureView to avoid file path issues)
    entity = Entity(name="test_entity", join_keys=["id"])

    # Mock the refresh_registry method to verify it's called
    with patch.object(test_feature_store, "refresh_registry") as mock_refresh:
        # Apply the entity
        test_feature_store.apply([entity])

        # Verify refresh_registry was called once (due to sync mode)
        mock_refresh.assert_called_once()

    test_feature_store.teardown()


@pytest.mark.parametrize(
    "test_feature_store",
    [lazy_fixture("feature_store_with_local_registry")],
)
def test_apply_skips_refresh_registry_cache_thread_mode(test_feature_store):
    """Test that apply() skips registry refresh when cache_mode is 'thread'"""
    # Create a simple entity
    entity = Entity(name="test_entity", join_keys=["id"])

    # Temporarily change cache_mode to 'thread'
    original_cache_mode = test_feature_store.config.registry.cache_mode
    test_feature_store.config.registry.cache_mode = "thread"

    try:
        # Mock the refresh_registry method to verify it's NOT called
        with patch.object(test_feature_store, "refresh_registry") as mock_refresh:
            # Apply the entity
            test_feature_store.apply([entity])

            # Verify refresh_registry was NOT called (due to thread mode)
            mock_refresh.assert_not_called()
    finally:
        # Restore original cache_mode
        test_feature_store.config.registry.cache_mode = original_cache_mode

    test_feature_store.teardown()


def test_registry_config_cache_mode_default():
    """Test that RegistryConfig has cache_mode with default value 'sync'"""
    config = RegistryConfig()
    assert hasattr(config, "cache_mode")
    assert config.cache_mode == "sync"


def test_registry_config_cache_mode_can_be_set():
    """Test that RegistryConfig cache_mode can be set to different values"""
    config = RegistryConfig(cache_mode="thread")
    assert config.cache_mode == "thread"

    config = RegistryConfig(cache_mode="sync")
    assert config.cache_mode == "sync"


# Tests for update_online_store functionality


@pytest.mark.asyncio
async def test_update_online_store_not_supported():
    """Test that update raises NotImplementedError for non-DynamoDB stores."""

    fd, registry_path = mkstemp()
    fd, online_store_path = mkstemp()
    store = FeatureStore(
        config=RepoConfig(
            registry=registry_path,
            project="default",
            provider="local",
            online_store=SqliteOnlineStoreConfig(path=online_store_path),
            entity_key_serialization_version=3,
        )
    )

    df = pd.DataFrame({"entity_id": ["1", "2"], "transactions": [["tx1"], ["tx2"]]})

    update_expressions = {"transactions": "list_append(transactions, :new_val)"}

    with pytest.raises(NotImplementedError) as exc_info:
        await store.update_online_store(
            feature_view_name="test_fv", df=df, update_expressions=update_expressions
        )

    assert "does not support async update expressions" in str(exc_info.value)
    assert "DynamoDB online store" in str(exc_info.value)


@pytest.mark.asyncio
async def test_update_online_store_success():
    """Test successful update_online_store call."""

    with (
        patch(
            "feast.feature_store.FeatureStore._get_feature_view_and_df_for_online_write"
        ) as mock_get_fv_df,
        patch(
            "feast.infra.passthrough_provider.PassthroughProvider._prep_rows_to_write_for_ingestion"
        ) as mock_prep,
        patch("feast.feature_store.load_repo_config") as mock_load_config,
        patch("feast.feature_store.Registry"),
        patch("feast.feature_store.get_provider") as mock_get_provider,
    ):
        mock_online_store = Mock(spec=DynamoDBOnlineStore)
        mock_online_store.update_online_store_async = AsyncMock()
        mock_provider = Mock()
        mock_provider.online_store = mock_online_store
        mock_get_provider.return_value = mock_provider
        mock_prep.return_value = []
        mock_load_config.return_value = Mock()

        df = pd.DataFrame({"entity_id": ["1", "2"], "transactions": [["tx1"], ["tx2"]]})
        mock_feature_view = Mock()
        mock_feature_view.features = [Field(name="transactions", dtype=Array(String))]
        mock_get_fv_df.return_value = (mock_feature_view, df)

        store = FeatureStore()
        update_expressions = {"transactions": "list_append(transactions, :new_val)"}

        await store.update_online_store(
            feature_view_name="test_fv", df=df, update_expressions=update_expressions
        )

        mock_online_store.update_online_store_async.assert_called_once()


@pytest.mark.parametrize(
    "test_feature_store",
    [lazy_fixture("feature_store_with_local_registry")],
)
def test_plan_after_apply_with_entityless_views(test_feature_store, simple_dataset_1):
    with prep_file_source(df=simple_dataset_1, timestamp_field="ts_1") as file_source:
        feature_view = FeatureView(
            name="entityless_view",
            entities=[],
            schema=[Field(name="int64_col", dtype=Int64)],
            source=file_source,
        )

        def double(inputs: pd.DataFrame) -> pd.DataFrame:
            return pd.DataFrame({"doubled": inputs["int64_col"] * 2})

        odfv = OnDemandFeatureView(
            name="doubled_view",
            sources=[feature_view],
            schema=[Field(name="doubled", dtype=Int64)],
            feature_transformation=PandasTransformation(
                udf=double, udf_string="double"
            ),
            mode="pandas",
        )
        test_feature_store.apply([file_source, feature_view, odfv])

        registry_diff, _, _ = test_feature_store.plan(
            RepoContents(
                projects=[],
                data_sources=[file_source],
                feature_views=[feature_view],
                on_demand_feature_views=[odfv],
                stream_feature_views=[],
                label_views=[],
                entities=[],
                feature_services=[],
                permissions=[],
            )
        )

        assert [f.name for f in feature_view.features] == ["int64_col"]
        assert [f.name for f in odfv.features] == ["doubled"]
        changed = {
            diff.name
            for diff in registry_diff.feast_object_diffs
            if diff.transition_type != TransitionType.UNCHANGED
        }
        assert not changed & {"entityless_view", "doubled_view"}

    test_feature_store.teardown()
