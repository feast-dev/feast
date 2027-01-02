import re
from datetime import timedelta

import pytest
from google.protobuf import wrappers_pb2

from feast import Entity, FeatureService, FeatureView, Field, FileSource
from feast.diff.property_diff import PropertyDiff, property_diff_to_string
from feast.diff.registry_diff import RegistryDiff, diff_registry_objects
from feast.infra.registry.registry import FeastObjectType
from feast.online_config import OnlineConfig
from feast.permissions.action import AuthzedAction
from feast.permissions.permission import Permission
from feast.permissions.policy import RoleBasedPolicy
from feast.protos.feast.core.DataSource_pb2 import DataSource as DataSourceProto
from feast.protos.feast.core.Feature_pb2 import FeatureSpecV2
from feast.protos.feast.core.FeatureView_pb2 import FeatureViewSpec
from feast.protos.feast.types.Value_pb2 import ValueType
from feast.types import Float32, Float64, Int64


def _render(old, new, name="prop", field=None):
    return _plain(property_diff_to_string(PropertyDiff(name, old, new, field)))


def _plain(text):
    return re.sub(r"\x1b\[[0-9;]*m", "", text)


def _spec(*features, **kwargs):
    return FeatureViewSpec(
        features=[FeatureSpecV2(name=n, value_type=t) for n, t in features], **kwargs
    )


def _plan(old, new, object_type=FeastObjectType.FEATURE_VIEW):
    registry_diff = RegistryDiff()
    registry_diff.add_feast_object_diff(diff_registry_objects(old, new, object_type))
    return _plain(registry_diff.to_string())


A = ("a", ValueType.FLOAT)
B = ("b", ValueType.INT64)
C = ("c", ValueType.STRING)


@pytest.mark.parametrize(
    "old, new, expected",
    [
        ([A, B], [A], '\t- features["b"]: {name: "b" value_type: INT64}\n'),
        ([A], [A, B], '\t+ features["b"]: {name: "b" value_type: INT64}\n'),
        (
            [A, B],
            [("a", ValueType.DOUBLE), B],
            '\t~ features["a"].value_type: FLOAT -> DOUBLE\n',
        ),
        ([A, B], [B, A], '\t~ features order: ["a", "b"] -> ["b", "a"]\n'),
        # An added element does not hide that the others were reordered
        (
            [A, B],
            [B, A, C],
            '\t+ features["c"]: {name: "c" value_type: STRING}\n'
            '\t~ features order: ["a", "b"] -> ["b", "a"]\n',
        ),
        # Elements that can't be told apart by name are compared as a whole
        ([A, A], [A], '\t- features: {name: "a" value_type: FLOAT}\n'),
    ],
)
def test_repeated_messages(old, new, expected):
    assert _render(_spec(*old).features, _spec(*new).features, "features") == expected


def test_repeated_scalars():
    old, new = FeatureViewSpec(entities=["a", "b"]), FeatureViewSpec(entities=["b"])
    swapped = FeatureViewSpec(entities=["b", "a"])

    assert _render(old.entities, new.entities) == '\t- prop: "a"\n'
    assert _render(new.entities, old.entities) == '\t+ prop: "a"\n'
    assert (
        _render(old.entities, swapped.entities)
        == '\t~ prop order: ["a", "b"] -> ["b", "a"]\n'
    )


def test_maps_do_not_gain_keys_when_compared():
    old = FeatureViewSpec(tags={"kept": "1", "changed": "old", "removed": "2"})
    new = FeatureViewSpec(tags={"kept": "1", "changed": "new", "added": "3"})

    assert _render(old.tags, new.tags, "tags") == (
        '\t+ tags["added"]: "3"\n'
        '\t~ tags["changed"]: "old" -> "new"\n'
        '\t- tags["removed"]: "2"\n'
    )
    assert set(old.tags) == {"kept", "changed", "removed"}
    assert set(new.tags) == {"kept", "changed", "added"}


def test_multiline_text_shows_changed_lines_only():
    old = DataSourceProto.BigQueryOptions(query="SELECT\n  a,\n  b,\n  c,\n  d\nFROM t")
    new = DataSourceProto.BigQueryOptions(query="SELECT\n  a,\n  b,\n  c,\n  d\nFROM u")

    assert _render(old, new, "options") == (
        "\t~ options.query:\n"
        "\t\t@@ -4,3 +4,3 @@\n"
        "\t\t   c,\n"
        "\t\t   d\n"
        "\t\t-FROM t\n"
        "\t\t+FROM u\n"
    )


def test_multiline_text_with_different_line_endings():
    assert _render("a\nb", "a\r\nb") == ('\t~ prop:\n\t\t-"a\\nb"\n\t\t+"a\\r\\nb"\n')


def test_other_values():
    assert _render("", "x") == '\t~ prop: "" -> "x"\n'
    assert _render(True, False) == "\t~ prop: True -> False\n"
    assert _render(b"abc", b"abcd") == "\t~ prop: <3 bytes> -> <4 bytes>\n"
    assert (
        _render(
            wrappers_pb2.StringValue(value="pre"),
            wrappers_pb2.StringValue(value="post"),
        )
        == '\t~ prop: "pre" -> "post"\n'
    )


def test_plan_shows_only_changed_values_of_feature_view():
    entity = Entity(name="driver", join_keys=["driver_id"])
    source = FileSource(name="source", path="x.parquet", timestamp_field="ts")

    def feature_view(schema, **kwargs):
        return FeatureView(
            name="fv", entities=[entity], source=source, schema=schema, **kwargs
        )

    old = feature_view(
        [Field(name="kept", dtype=Int64), Field(name="removed", dtype=Float32)],
        ttl=timedelta(days=1),
    )
    new = feature_view([Field(name="kept", dtype=Float64)], ttl=timedelta(hours=2))

    assert _plan(old, new) == (
        "Updated feature view fv\n"
        '\t~ features["kept"].value_type: INT64 -> DOUBLE\n'
        '\t- features["removed"]: {name: "removed" value_type: FLOAT}\n'
        "\t~ ttl: 1 day, 0:00:00 -> 2:00:00\n"
    )


def test_plan_shows_changed_projection_of_feature_service():
    source = FileSource(name="source", path="x.parquet", timestamp_field="ts")
    fv = FeatureView(
        name="fv",
        source=source,
        schema=[Field(name="a", dtype=Int64), Field(name="b", dtype=Int64)],
    )

    assert _plan(
        FeatureService(name="fs", features=[fv[["a"]]]),
        FeatureService(name="fs", features=[fv[["a", "b"]]]),
        FeastObjectType.FEATURE_SERVICE,
    ) == (
        "Updated feature service fs\n"
        '\t+ features["fv"].feature_columns["b"]: {name: "b" value_type: INT64}\n'
    )


def test_plan_shows_enum_names():
    def permission(action):
        return Permission(
            name="p",
            types=[FeatureView],
            policy=RoleBasedPolicy(roles=["reader"]),
            actions=[action],
        )

    assert _plan(
        permission(AuthzedAction.CREATE),
        permission(AuthzedAction.DELETE),
        FeastObjectType.PERMISSION,
    ) == ("Updated permission p\n\t- actions: CREATE\n\t+ actions: DELETE\n")


def test_plan_shows_change_from_unset_to_default_values():
    assert _plan(
        FeatureView(name="fv"), FeatureView(name="fv", online_config=OnlineConfig())
    ) == (
        "Updated feature view fv\n"
        "\t~ online_config: changed between unset and default values\n"
    )
