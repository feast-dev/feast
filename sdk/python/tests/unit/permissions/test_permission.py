from unittest.mock import Mock

import assertpy
import pytest

from feast.batch_feature_view import BatchFeatureView
from feast.data_source import DataSource
from feast.entity import Entity
from feast.feast_object import ALL_RESOURCE_TYPES
from feast.feature_service import FeatureService
from feast.feature_view import FeatureView
from feast.on_demand_feature_view import OnDemandFeatureView
from feast.permissions.action import ALL_ACTIONS, AuthzedAction
from feast.permissions.enforcer import enforce_policy
from feast.permissions.matcher import _resource_name_matches_name_patterns
from feast.permissions.permission import Permission, _normalize_name_patterns
from feast.permissions.policy import AllowAll, Policy, RoleBasedPolicy
from feast.permissions.user import User
from feast.protos.feast.core.Permission_pb2 import Permission as PermissionProto
from feast.protos.feast.core.Permission_pb2 import PermissionSpec as PermissionSpecProto
from feast.protos.feast.core.Policy_pb2 import Policy as PolicyProto
from feast.saved_dataset import ValidationReference
from feast.stream_feature_view import StreamFeatureView


def test_defaults():
    p = Permission(name="test")
    assertpy.assert_that(type(p.types)).is_equal_to(list)
    assertpy.assert_that(p.types).is_equal_to(ALL_RESOURCE_TYPES)
    assertpy.assert_that(p.name_patterns).is_equal_to([])
    assertpy.assert_that(p.tags).is_none()
    assertpy.assert_that(type(p.actions)).is_equal_to(list)
    assertpy.assert_that(p.actions).is_equal_to(ALL_ACTIONS)
    assertpy.assert_that(type(p.actions)).is_equal_to(list)
    assertpy.assert_that(isinstance(p.policy, Policy)).is_true()
    assertpy.assert_that(p.policy).is_equal_to(AllowAll)


def test_allow_all_policy_round_trips_through_proto():
    # AllowAll is stored as an explicit allow_all_policy, so reading the
    # permission back from the registry restores AllowAll.
    p = Permission(name="test", policy=AllowAll)

    proto = p.to_proto()
    assertpy.assert_that(proto.spec.policy.WhichOneof("policy_type")).is_equal_to(
        "allow_all_policy"
    )

    restored = Permission.from_proto(proto)

    assertpy.assert_that(restored.policy).is_equal_to(AllowAll)
    assertpy.assert_that(restored).is_equal_to(p)


def test_empty_policy_proto_is_not_read_as_allow_all():
    # An empty policy must not open the project: it is rejected rather than
    # read back as AllowAll.
    with pytest.raises(ValueError, match="no policy_type set"):
        Policy.from_proto(PolicyProto())

    proto = PermissionProto(
        spec=PermissionSpecProto(name="no_policy", policy=PolicyProto())
    )
    with pytest.raises(ValueError, match="Permission 'no_policy'.*no policy_type set"):
        Permission.from_proto(proto)


@pytest.mark.parametrize(
    "dict, result",
    [
        ({"types": None}, True),
        ({"types": []}, True),
        ({"types": ALL_RESOURCE_TYPES}, True),
        ({"types": [FeatureView, FeatureService]}, True),
        ({"actions": None}, False),
        ({"actions": []}, False),
        ({"actions": ALL_ACTIONS}, True),
        ({"actions": ALL_ACTIONS}, True),
        ({"actions": [AuthzedAction.CREATE, AuthzedAction.DELETE]}, True),
        ({"policy": None}, False),
        ({"policy": []}, False),
        ({"policy": Mock(spec=Policy)}, True),
    ],
)
def test_validity(dict, result):
    if not result:
        with pytest.raises(ValueError):
            Permission(name="test", **dict)
    else:
        Permission(name="test", **dict)


def test_normalized_args():
    p = Permission(name="test")
    assertpy.assert_that(type(p.types)).is_equal_to(list)
    assertpy.assert_that(p.types).is_equal_to(ALL_RESOURCE_TYPES)

    p = Permission(name="test", actions=AuthzedAction.CREATE)
    assertpy.assert_that(type(p.actions)).is_equal_to(list)
    assertpy.assert_that(p.actions).is_equal_to([AuthzedAction.CREATE])

    p = Permission(name="test", name_patterns=None)
    assertpy.assert_that(type(p.name_patterns)).is_equal_to(list)
    assertpy.assert_that(p.name_patterns).is_equal_to([])

    p = Permission(name="test", name_patterns="a_pattern")
    assertpy.assert_that(type(p.name_patterns)).is_equal_to(list)
    assertpy.assert_that(p.name_patterns).is_equal_to(["a_pattern"])

    p = Permission(name="test", name_patterns=["pattern1", "pattern2"])
    assertpy.assert_that(type(p.name_patterns)).is_equal_to(list)
    assertpy.assert_that(p.name_patterns).is_equal_to(["pattern1", "pattern2"])

    p = Permission(
        name="test", name_patterns=["   pattern1  ", "  pattern2", "pattern3  "]
    )
    assertpy.assert_that(type(p.name_patterns)).is_equal_to(list)
    assertpy.assert_that(p.name_patterns).is_equal_to(
        ["pattern1", "pattern2", "pattern3"]
    )


@pytest.mark.parametrize(
    "name, patterns, result",
    [
        (None, None, True),
        (None, "", True),
        (None, [], True),
        (None, [""], True),
        ("name", "name", True),
        ("name", "another", False),
        ("name", ".*me", True),
        ("name", "^na.*", True),
        ("123_must_start_by_number", r"^[\d].*", True),
        ("name", ["invalid", "another_invalid"], False),
        ("name", ["invalid", "name"], True),
        ("name", ["name", "invalid"], True),
        ("name", ["invalid", "another_invalid", "name"], True),
        ("name", ["invalid", "name", "name"], True),
    ],
)
def test_match_name_patterns(name, patterns, result):
    assertpy.assert_that(
        _resource_name_matches_name_patterns(
            Permission(name=name), _normalize_name_patterns(patterns)
        )
    ).is_equal_to(result)


@pytest.mark.parametrize(
    "resource, types, result",
    [
        (None, ALL_RESOURCE_TYPES, False),
        ("invalid string", ALL_RESOURCE_TYPES, False),
        ("ALL", ALL_RESOURCE_TYPES, False),
        ("ALL", ALL_RESOURCE_TYPES, False),
        (
            Mock(spec=FeatureView),
            [t for t in ALL_RESOURCE_TYPES if t not in [FeatureView]],
            False,
        ),
        (
            Mock(spec=OnDemandFeatureView),
            [t for t in ALL_RESOURCE_TYPES if t not in [OnDemandFeatureView]],
            False,
        ),  # OnDemandFeatureView is a BaseFeatureView
        (
            Mock(spec=BatchFeatureView),
            FeatureView,
            True,
        ),  # BatchFeatureView is a FeatureView
        (
            Mock(spec=BatchFeatureView),
            [t for t in ALL_RESOURCE_TYPES if t not in [FeatureView, BatchFeatureView]],
            False,
        ),
        (
            Mock(spec=StreamFeatureView),
            FeatureView,
            True,
        ),  # StreamFeatureView is a FeatureView
        (
            Mock(spec=StreamFeatureView),
            [
                t
                for t in ALL_RESOURCE_TYPES
                if t not in [FeatureView, StreamFeatureView]
            ],
            False,
        ),
        (
            Mock(spec=Entity),
            [t for t in ALL_RESOURCE_TYPES if t not in [Entity]],
            False,
        ),
        (
            Mock(spec=FeatureService),
            [t for t in ALL_RESOURCE_TYPES if t not in [FeatureService]],
            False,
        ),
        (
            Mock(spec=DataSource),
            [t for t in ALL_RESOURCE_TYPES if t not in [DataSource]],
            False,
        ),
        (
            Mock(spec=ValidationReference),
            [t for t in ALL_RESOURCE_TYPES if t not in [ValidationReference]],
            False,
        ),
        (
            Mock(spec=Permission),
            [t for t in ALL_RESOURCE_TYPES if t not in [Permission]],
            False,
        ),
    ]
    + [(Mock(spec=t), ALL_RESOURCE_TYPES, True) for t in ALL_RESOURCE_TYPES]
    + [(Mock(spec=t), [t], True) for t in ALL_RESOURCE_TYPES],
)
def test_match_resource_with_subclasses(resource, types, result):
    p = Permission(name="test", types=types)
    assertpy.assert_that(p.match_resource(resource)).is_equal_to(result)


@pytest.mark.parametrize(
    "pattern, name, match",
    [
        ("test.*", "test", True),
        ("test.*", "test1", True),
        ("test.*", "wrongtest", False),
        (".*test.*", "wrongtest", True),
    ],
)
def test_resource_match_with_name_filter(pattern, name, match):
    p = Permission(name="test", name_patterns=pattern)
    for t in ALL_RESOURCE_TYPES:
        resource = Mock(spec=t)
        resource.name = name
        assertpy.assert_that(p.match_resource(resource)).is_equal_to(match)


@pytest.mark.parametrize(
    ("required_tags, tags, result"),
    [
        ({"owner": "dev"}, {}, False),
        ({"owner": "dev"}, {"owner": "master"}, False),
        ({"owner": "dev"}, {"owner": "dev", "other": 1}, True),
        ({"owner": "dev", "dep": 1}, {"owner": "dev", "other": 1}, False),
        ({"owner": "dev", "dep": 1}, {"owner": "dev", "other": 1, "dep": 1}, True),
    ],
)
def test_resource_match_with_tags(required_tags, tags, result):
    # Missing tags
    p = Permission(name="test", required_tags=required_tags)
    for t in ALL_RESOURCE_TYPES:
        resource = Mock(spec=t)
        resource.name = "test"
        resource.tags = tags
        assertpy.assert_that(p.match_resource(resource)).is_equal_to(result)

    # Real objects keep their tags in `tags`, so match them too.
    entity = Entity(name="test", join_keys=["id"], tags=tags)
    assertpy.assert_that(p.match_resource(entity)).is_equal_to(result)


def test_list_filtering_with_required_tags_keeps_only_own_team():
    # Team separation by tag, as in the production deployment guide: listing
    # resources must drop other teams' (and untagged) resources, not fail.
    team_a = Entity(name="a", join_keys=["id"], tags={"team": "team-a"})
    team_b = Entity(name="b", join_keys=["id"], tags={"team": "team-b"})
    untagged = Entity(name="c", join_keys=["id"])
    permissions = [
        Permission(
            name=f"{team}-describe",
            types=[Entity],
            required_tags={"team": team},
            policy=RoleBasedPolicy(roles=[team]),
            actions=[AuthzedAction.DESCRIBE],
        )
        for team in ("team-a", "team-b")
    ]

    permitted = enforce_policy(
        permissions,
        User(username="alice", roles=["team-a"]),
        [team_a, team_b, untagged],
        [AuthzedAction.DESCRIBE],
        filter_only=True,
    )

    assertpy.assert_that(permitted).is_equal_to([team_a])


@pytest.mark.parametrize(
    ("permitted_actions, requested_actions, result"),
    [(ALL_ACTIONS, [a], True) for a in AuthzedAction.__members__.values()]
    + [
        (
            [AuthzedAction.CREATE, AuthzedAction.DELETE],
            [AuthzedAction.CREATE, AuthzedAction.DELETE],
            True,
        ),
        ([AuthzedAction.CREATE, AuthzedAction.DELETE], [AuthzedAction.CREATE], True),
        ([AuthzedAction.CREATE, AuthzedAction.DELETE], [AuthzedAction.DELETE], True),
        ([AuthzedAction.CREATE, AuthzedAction.DELETE], [AuthzedAction.UPDATE], False),
        (
            [AuthzedAction.CREATE, AuthzedAction.DELETE],
            [AuthzedAction.CREATE, AuthzedAction.DELETE, AuthzedAction.UPDATE],
            False,
        ),
    ],
)
def test_match_actions(permitted_actions, requested_actions, result):
    p = Permission(name="test", actions=permitted_actions)
    assertpy.assert_that(
        p.match_actions(requested_actions=requested_actions)
    ).is_equal_to(result)
