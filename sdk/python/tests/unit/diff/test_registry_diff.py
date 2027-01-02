from copy import copy

import pandas as pd

from feast import Field, PushSource
from feast.batch_feature_view import batch_feature_view
from feast.diff.property_diff import TransitionType
from feast.diff.registry_diff import (
    diff_registry_objects,
    tag_objects_for_keep_delete_update_add,
)
from feast.entity import Entity
from feast.feast_object import ALL_RESOURCE_TYPES
from feast.feature_view import FeatureView
from feast.on_demand_feature_view import on_demand_feature_view
from feast.online_config import OnlineConfig
from feast.permissions.action import AuthzedAction
from feast.permissions.permission import Permission
from feast.permissions.policy import RoleBasedPolicy
from feast.types import String
from tests.utils.data_source_test_creator import prep_file_source


def test_tag_objects_for_keep_delete_update_add(simple_dataset_1):
    with prep_file_source(df=simple_dataset_1, timestamp_field="ts_1") as file_source:
        entity = Entity(name="id", join_keys=["id"])
        to_delete = FeatureView(
            name="to_delete",
            entities=[entity],
            source=file_source,
        )
        unchanged_fv = FeatureView(
            name="fv1",
            entities=[entity],
            source=file_source,
        )
        pre_changed = FeatureView(
            name="fv2",
            entities=[entity],
            source=file_source,
            tags={"when": "before"},
        )
        post_changed = FeatureView(
            name="fv2",
            entities=[entity],
            source=file_source,
            tags={"when": "after"},
        )
        to_add = FeatureView(
            name="to_add",
            entities=[entity],
            source=file_source,
        )

        keep, delete, update, add = tag_objects_for_keep_delete_update_add(
            [unchanged_fv, pre_changed, to_delete], [unchanged_fv, post_changed, to_add]
        )

        assert len(list(keep)) == 2
        assert unchanged_fv in keep
        assert pre_changed in keep
        assert post_changed not in keep
        assert len(list(delete)) == 1
        assert to_delete in delete
        assert len(list(update)) == 2
        assert unchanged_fv in update
        assert post_changed in update
        assert pre_changed not in update
        assert len(list(add)) == 1
        assert to_add in add


def test_diff_registry_objects_feature_views(simple_dataset_1):
    with prep_file_source(df=simple_dataset_1, timestamp_field="ts_1") as file_source:
        entity = Entity(name="id", join_keys=["id"])
        pre_changed = FeatureView(
            name="fv2",
            entities=[entity],
            source=file_source,
            tags={"when": "before"},
        )
        post_changed = FeatureView(
            name="fv2",
            entities=[entity],
            source=file_source,
            tags={"when": "after"},
        )

        feast_object_diffs = diff_registry_objects(
            pre_changed, pre_changed, "feature view"
        )
        assert len(feast_object_diffs.feast_object_property_diffs) == 0

        feast_object_diffs = diff_registry_objects(
            pre_changed, post_changed, "feature view"
        )
        assert len(feast_object_diffs.feast_object_property_diffs) == 1

        assert feast_object_diffs.feast_object_property_diffs[0].property_name == "tags"
        assert feast_object_diffs.feast_object_property_diffs[0].val_existing == {
            "when": "before"
        }
        assert feast_object_diffs.feast_object_property_diffs[0].val_declared == {
            "when": "after"
        }


def test_diff_registry_objects_online_config_presence():
    without_config = FeatureView(name="fv")
    with_default_config = FeatureView(name="fv", online_config=OnlineConfig())

    for current, new in [
        (without_config, with_default_config),
        (with_default_config, without_config),
    ]:
        feast_object_diffs = diff_registry_objects(current, new, "feature view")
        assert feast_object_diffs.transition_type == TransitionType.UPDATE
        assert [
            p.property_name for p in feast_object_diffs.feast_object_property_diffs
        ] == ["online_config"]


def test_diff_registry_objects_enabled(simple_dataset_1):
    with prep_file_source(df=simple_dataset_1, timestamp_field="ts_1") as file_source:
        entity = Entity(name="id", join_keys=["id"])
        fv = FeatureView(name="fv", entities=[entity], source=file_source)
        disabled_fv = copy(fv)
        disabled_fv.enabled = False

        @on_demand_feature_view(
            sources=[fv],
            schema=[Field(name="first_char", dtype=String)],
        )
        def odfv(inputs: pd.DataFrame) -> pd.DataFrame:
            df = pd.DataFrame()
            df["first_char"] = inputs["string_col"].str[:1].astype("string")
            return df

        disabled_odfv = copy(odfv)
        disabled_odfv.enabled = False

        for current, new, object_type in [
            (fv, disabled_fv, "feature view"),
            (disabled_fv, fv, "feature view"),
            (odfv, disabled_odfv, "on demand feature view"),
            (disabled_odfv, odfv, "on demand feature view"),
        ]:
            feast_object_diffs = diff_registry_objects(current, new, object_type)
            assert feast_object_diffs.transition_type == TransitionType.UPDATE
            assert [
                p.property_name for p in feast_object_diffs.feast_object_property_diffs
            ] == ["disabled"]


def test_diff_odfv(simple_dataset_1):
    with prep_file_source(df=simple_dataset_1, timestamp_field="ts_1") as file_source:
        entity = Entity(name="id", join_keys=["id"])
        fv = FeatureView(
            name="fv2",
            entities=[entity],
            source=file_source,
            tags={"when": "before"},
        )

        @on_demand_feature_view(
            sources=[fv],
            schema=[Field(name="first_char", dtype=String)],
        )
        def pre_changed(inputs: pd.DataFrame) -> pd.DataFrame:
            df = pd.DataFrame()
            df["first_char"] = inputs["string_col"].str[:1].astype("string")
            return df

        @on_demand_feature_view(
            sources=[fv],
            schema=[Field(name="first_char", dtype=String)],
        )
        def post_changed(inputs: pd.DataFrame) -> pd.DataFrame:
            df = pd.DataFrame()
            df["first_char"] = inputs["string_col"].str[:1].astype("string") + "hi"
            return df

        feast_object_diffs = diff_registry_objects(
            pre_changed, pre_changed, "on demand feature view"
        )
        assert len(feast_object_diffs.feast_object_property_diffs) == 0

        feast_object_diffs = diff_registry_objects(
            pre_changed, post_changed, "on demand feature view"
        )

        # Note that user_defined_function.body is excluded because it always changes (dill is non-deterministic), even
        # if no code is changed
        assert len(feast_object_diffs.feast_object_property_diffs) == 3
        assert feast_object_diffs.feast_object_property_diffs[0].property_name == "name"
        # Note we should only now be looking at changes for the feature_transformation field
        assert (
            feast_object_diffs.feast_object_property_diffs[1].property_name
            == "feature_transformation.name"
        )
        assert (
            feast_object_diffs.feast_object_property_diffs[2].property_name
            == "feature_transformation.body_text"
        )


def test_diff_batch_feature_view_with_transformation(simple_dataset_1):
    with prep_file_source(df=simple_dataset_1, timestamp_field="ts_1") as file_source:
        entity = Entity(name="id", join_keys=["id"])
        args = dict(
            name="bfv",
            entities=[entity],
            schema=[Field(name="first_char", dtype=String)],
            source=file_source,
            mode="pandas",
        )

        def make_bfv(tags):
            @batch_feature_view(tags=tags, **args)
            def bfv(inputs: pd.DataFrame) -> pd.DataFrame:
                inputs["first_char"] = inputs["string_col"].str[:1]
                return inputs

            return bfv

        def make_changed_bfv(tags):
            @batch_feature_view(tags=tags, **args)
            def bfv(inputs: pd.DataFrame) -> pd.DataFrame:
                inputs["first_char"] = inputs["string_col"].str[:1] + "hi"
                return inputs

            return bfv

        # The registry hands back a view rebuilt from its proto
        pre_changed = FeatureView.from_proto(make_bfv({"when": "before"}).to_proto())

        # Note that feature_transformation.body is excluded because it always changes (dill is non-deterministic), even
        # if no code is changed
        feast_object_diffs = diff_registry_objects(
            pre_changed, make_bfv({"when": "after"}), "feature view"
        )
        assert [
            diff.property_name
            for diff in feast_object_diffs.feast_object_property_diffs
        ] == ["tags"]

        feast_object_diffs = diff_registry_objects(
            pre_changed, make_changed_bfv({"when": "after"}), "feature view"
        )
        assert [
            diff.property_name
            for diff in feast_object_diffs.feast_object_property_diffs
        ] == ["tags", "feature_transformation.body_text"]


def test_diff_registry_objects_batch_to_push_source(simple_dataset_1):
    with prep_file_source(df=simple_dataset_1, timestamp_field="ts_1") as file_source:
        entity = Entity(name="id", join_keys=["id"])
        pre_changed = FeatureView(
            name="fv2",
            entities=[entity],
            source=file_source,
        )
        post_changed = FeatureView(
            name="fv2",
            entities=[entity],
            source=PushSource(name="push_source", batch_source=file_source),
        )

        feast_object_diffs = diff_registry_objects(
            pre_changed, post_changed, "feature view"
        )
        assert len(feast_object_diffs.feast_object_property_diffs) == 1
        assert (
            feast_object_diffs.feast_object_property_diffs[0].property_name
            == "stream_source"
        )


def test_diff_registry_objects_permissions():
    pre_changed = Permission(
        name="reader",
        types=ALL_RESOURCE_TYPES,
        policy=RoleBasedPolicy(roles=["reader"]),
        actions=[AuthzedAction.DESCRIBE],
    )
    post_changed = Permission(
        name="reader",
        types=ALL_RESOURCE_TYPES,
        policy=RoleBasedPolicy(roles=["reader"]),
        actions=[AuthzedAction.CREATE],
    )

    feast_object_diffs = diff_registry_objects(pre_changed, post_changed, "permission")
    assert len(feast_object_diffs.feast_object_property_diffs) == 1
    assert feast_object_diffs.feast_object_property_diffs[0].property_name == "actions"
