"""Feature services whose features come from a model, and unapplied services."""

import asyncio
import warnings
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pandas as pd
import pytest

from feast import (
    Entity,
    FeatureService,
    FeatureStore,
    FeatureView,
    Field,
    FileSource,
    utils,
)
from feast import feature_server as server
from feast.errors import (
    FeastPermissionError,
    ModelFeatureSyncError,
    ModelVersionNotFoundException,
)
from feast.feature_service import MAX_MODEL_VERSIONS
from feast.infra.online_stores.remote import RemoteOnlineStore, RemoteOnlineStoreConfig
from feast.mlflow_integration.client import _parse_model_uri
from feast.mlflow_integration.model_features import (
    ModelFeaturesError,
    projections_from_model_metadata,
    to_model_metadata,
)
from feast.permissions.action import AuthzedAction
from feast.permissions.permission import Permission
from feast.permissions.policy import RoleBasedPolicy
from feast.permissions.security_manager import (
    SecurityManager,
    no_security_manager,
    set_security_manager,
)
from feast.permissions.user import User
from feast.repo_config import RegistryConfig, RepoConfig
from feast.types import Float64, Int64

URI = "models:/fraud@production"


class FakeMlflow:
    """The part of FeastMlflowClient that syncing uses, over an in-memory model."""

    def __init__(self, store):
        self.store = store
        self.models = {}
        self.production = None

    def push(self, version, service):
        self.models[version] = to_model_metadata(
            service.detach(self.store.registry, self.store.project)
        )
        self.production = version

    def load_model_projections(self, model_uri, feature_views=None):
        if self.production is None:
            raise ConnectionError("no such alias")
        return self.production, projections_from_model_metadata(
            self.models[self.production],
            model_uri,
            self.store.registry,
            self.store.project,
            feature_views,
        )


@pytest.fixture
def env(tmp_path):
    now = datetime.now(tz=timezone.utc)
    path = str(tmp_path / "cards.parquet")
    pd.DataFrame(
        {
            "card_id": [1, 2],
            "spend": [10.0, 20.0],
            "count": [1, 2],
            "event_timestamp": [now - timedelta(hours=1)] * 2,
        }
    ).to_parquet(path)
    store = FeatureStore(
        config=RepoConfig(
            project="demo",
            provider="local",
            registry=RegistryConfig(path=str(tmp_path / "r.db"), cache_ttl_seconds=600),
            online_store={"type": "sqlite", "path": str(tmp_path / "o.db")},
            entity_key_serialization_version=3,
        )
    )
    card = Entity(name="card", join_keys=["card_id"])

    def view(name):
        return FeatureView(
            name=name,
            entities=[card],
            schema=[
                Field(name="card_id", dtype=Int64),
                Field(name="spend", dtype=Float64),
                Field(name="count", dtype=Int64),
            ],
            source=FileSource(path=path, timestamp_field="event_timestamp"),
            ttl=timedelta(days=1),
        )

    cards, other = view("cards"), view("other")
    store.apply([card, cards, other])
    store.materialize(now - timedelta(days=1), now)
    mlflow = store._mlflow_client = FakeMlflow(store)
    yield SimpleNamespace(store=store, cards=cards, other=other, mlflow=mlflow)
    no_security_manager()


def _online(store, service):
    row = store.get_online_features(service, [{"card_id": 1}]).to_dict()
    row.pop("card_id")
    return {name: values[0] for name, values in row.items()}


def _pointer():
    return FeatureService(name="fraud", model=URI)


def _deploy(env):
    """v1 reads spend, v2 reads count; both have been in production."""
    env.mlflow.push("1", FeatureService(name="x", features=[env.cards[["spend"]]]))
    env.store.apply([_pointer()])
    env.mlflow.push("2", FeatureService(name="x", features=[env.other[["count"]]]))
    env.store.sync_model_feature_services()


# --- unapplied services


def test_unapplied_service_can_be_read(env):
    service = FeatureService(name="scratch", features=[env.cards[["spend"]]])
    assert _online(env.store, service) == {"spend": 10.0}

    entity_df = pd.DataFrame(
        {"card_id": [2], "event_timestamp": [datetime.now(tz=timezone.utc)]}
    )
    df = env.store.get_historical_features(entity_df, service).to_df()
    assert df["spend"].tolist() == [20.0]
    assert env.store.list_feature_services() == []


def test_unapplied_service_with_string_refs(env):
    service = FeatureService(name="scratch", features=["cards:count"])
    assert _online(env.store, service) == {"count": 1}
    assert service._pending_feature_refs == ["cards:count"]


def test_same_name_with_different_features_does_not_share_cache(env):
    env.store.refresh_registry()
    first = FeatureService(name="scratch", features=[env.cards[["spend"]]])
    second = FeatureService(name="scratch", features=[env.cards[["count"]]])
    assert _online(env.store, first) == {"spend": 10.0}
    assert _online(env.store, second) == {"count": 1}


def test_applied_service_still_wins_over_the_passed_object(env):
    env.store.apply([FeatureService(name="s", features=[env.cards[["spend"]]])])
    local = FeatureService(name="s", features=[env.cards[["count"]]])
    with pytest.warns(UserWarning, match="inconsistent"):
        refs = utils._get_features(env.store.registry, "demo", local)
    assert refs == ["cards:spend"]


# --- definition stored in the model


def test_definition_round_trip_keeps_order_alias_and_join_keys(env):
    service = FeatureService(
        name="x",
        features=[
            env.cards[["count", "spend"]]
            .with_name("sender")
            .with_join_key_map({"card_id": "sender_id"}),
            env.other[["spend"]],
        ],
    )
    metadata = to_model_metadata(service)
    projections = projections_from_model_metadata(
        metadata, URI, env.store.registry, "demo"
    )
    assert [p.name_to_use() for p in projections] == ["sender", "other"]
    assert [f.name for f in projections[0].features] == ["count", "spend"]
    assert projections[0].join_key_map == {"card_id": "sender_id"}


def test_model_without_or_with_unusable_definition(env):
    registry = env.store.registry
    with pytest.raises(ModelFeaturesError, match="no feature definition"):
        projections_from_model_metadata(None, URI, registry, "demo")

    metadata = to_model_metadata(FeatureService(name="x", features=[env.cards]))
    metadata["feast_features"]["feature_views"][0]["features"].append("gone")
    with pytest.raises(ModelFeaturesError, match="does not have: gone"):
        projections_from_model_metadata(metadata, URI, registry, "demo")

    metadata["feast_features"]["format_version"] = 99
    with pytest.raises(ModelFeaturesError, match="format 99"):
        projections_from_model_metadata(metadata, URI, registry, "demo")


@pytest.mark.parametrize(
    "uri,expected",
    [
        ("models:/fraud/3", ("fraud", "3")),
        ("models:/fraud/production", ("fraud", "production")),
        ("models:/fraud@production", ("fraud", "production")),
        ("runs:/abc/model", None),
    ],
)
def test_parse_model_uri(uri, expected):
    assert _parse_model_uri(uri) == expected


# --- model-backed services


def test_invalid_combinations(env):
    with pytest.raises(ValueError, match="either 'features' or 'model'"):
        FeatureService(name="fraud")
    with pytest.raises(ValueError, match="cannot be set too"):
        FeatureService(name="fraud", features=[env.cards], model=URI)
    with pytest.raises(ValueError, match="precompute_online"):
        FeatureService(name="fraud", model=URI, precompute_online=True)


def test_versions_stay_available_after_promotion(env):
    _deploy(env)
    store = env.store
    assert _online(store, store.get_feature_service("fraud")) == {"count": 1}
    for version, expected in [("1", {"spend": 10.0}), ("2", {"count": 1})]:
        service = store.get_feature_service("fraud", model_version=version)
        assert _online(store, service) == expected
    with pytest.raises(ModelVersionNotFoundException, match="Available versions: 1, 2"):
        store.get_feature_service("fraud", model_version="3")


def test_pointer_object_reads_the_synced_features(env):
    _deploy(env)
    with warnings.catch_warnings():
        warnings.simplefilter("error", UserWarning)
        assert _online(env.store, _pointer()) == {"count": 1}


def test_training_with_the_deployed_name_uses_the_local_features(env):
    _deploy(env)
    local = FeatureService(name="fraud", features=[env.cards[["spend"]]])
    assert _online(env.store, local) == {"spend": 10.0}


def test_rollback_makes_the_old_version_current(env):
    _deploy(env)
    env.mlflow.production = "1"
    assert env.store.sync_model_feature_services() == {"fraud": ("2", "1")}
    service = env.store.get_feature_service("fraud")
    assert _online(env.store, service) == {"spend": 10.0}
    assert set(service.model_versions) == {"1", "2"}


def test_apply_before_first_model_then_sync(env):
    with pytest.warns(UserWarning, match="has no features yet"):
        env.store.apply([_pointer()])
    with pytest.raises(ModelVersionNotFoundException, match="no model version"):
        _online(env.store, env.store.get_feature_service("fraud"))

    env.mlflow.push("1", FeatureService(name="x", features=[env.cards[["spend"]]]))
    assert env.store.sync_model_feature_services(["fraud"]) == {"fraud": (None, "1")}


def test_reapply_during_outage_keeps_versions(env):
    _deploy(env)
    env.mlflow.production = None
    with pytest.warns(UserWarning, match="keeping version 2"):
        env.store.apply([_pointer()])
    service = env.store.get_feature_service("fraud")
    assert service.current_model_version == "2"
    assert set(service.model_versions) == {"1", "2"}


def test_failed_sync_keeps_last_good_version(env):
    _deploy(env)
    env.mlflow.push("3", FeatureService(name="x", features=[env.cards[["spend"]]]))
    entry = env.mlflow.models["3"]["feast_features"]["feature_views"][0]
    entry["features"] = ["gone"]
    with pytest.raises(ModelFeatureSyncError, match="gone"):
        env.store.sync_model_feature_services()
    assert env.store.get_feature_service("fraud").current_model_version == "2"


def test_old_versions_are_trimmed(env):
    service = _pointer()
    for version in range(MAX_MODEL_VERSIONS + 3):
        service.set_model_version(str(version), [env.cards.projection])
    assert len(service.model_versions) == MAX_MODEL_VERSIONS
    assert "2" not in service.model_versions and "3" in service.model_versions


def test_proto_round_trip(env):
    _deploy(env)
    service = env.store.get_feature_service("fraud")
    restored = FeatureService.from_proto(service.to_proto())
    assert restored == service
    assert list(restored.model_versions) == ["1", "2"]
    assert restored != _pointer()


# --- feature server


def _request(**kwargs):
    return server.GetOnlineFeaturesRequest(entities={"card_id": [1]}, **kwargs)


def _served(env, user=None, **kwargs):
    env.store.refresh_registry()
    if user:
        manager = SecurityManager("demo", env.store.registry)
        set_security_manager(manager)

        async def run():
            manager.set_current_user(user)
            return await server._get_features(_request(**kwargs), env.store)

        return asyncio.run(run())
    return asyncio.run(server._get_features(_request(**kwargs), env.store))


def _grant(name, types, role, pattern):
    return Permission(
        name=name,
        types=types,
        name_patterns=[pattern],
        policy=RoleBasedPolicy(roles=[role]),
        actions=[AuthzedAction.READ_ONLINE],
    )


@pytest.fixture
def secured(env):
    _deploy(env)
    env.store.apply(
        [
            _grant("app", FeatureService, "app", "^fraud$"),
        ]
    )
    return env


APP, NOBODY = User("app", ["app"]), User("nobody", [])


@pytest.mark.parametrize("version,expected", [("1", "spend"), ("2", "count")])
def test_app_needs_only_the_service_for_any_version(secured, version, expected):
    service = _served(secured, APP, feature_service="fraud", model_version=version)
    (projection,) = service.feature_view_projections
    assert [f.name for f in projection.features] == [expected]


def test_service_access_does_not_give_direct_view_access(secured):
    with pytest.raises(FeastPermissionError):
        _served(secured, APP, features=["cards:spend"])


def test_user_without_any_grant_is_denied_and_learns_no_versions(secured):
    with pytest.raises(FeastPermissionError):
        _served(secured, NOBODY, feature_service="fraud", model_version="1")
    with pytest.raises(FeastPermissionError):
        _served(secured, NOBODY, feature_service="fraud", model_version="99")


def test_model_version_requires_feature_service(env):
    with pytest.raises(server.HTTPException) as e:
        _served(env, features=["cards:spend"], model_version="1")
    assert e.value.status_code == 422


# --- remote online store


def test_remote_store_request_body(env, monkeypatch):
    _deploy(env)
    bodies = []

    def fake_call(config, req_body):
        bodies.append(req_body)
        return SimpleNamespace(status_code=200, json=lambda: {})

    monkeypatch.setattr(
        "feast.infra.online_stores.remote.get_remote_online_features", fake_call
    )
    config = SimpleNamespace(online_store=RemoteOnlineStoreConfig(path="http://x"))

    def send(service):
        RemoteOnlineStore().get_online_features(
            config, service, [{"card_id": 1}], env.store.registry, "demo"
        )
        return bodies[-1]

    body = send(env.store.get_feature_service("fraud", model_version="1"))
    assert (body["feature_service"], body["model_version"]) == ("fraud", "1")

    local = FeatureService(name="local", features=[env.cards[["spend"]]])
    body = send(local.detach(env.store.registry, "demo"))
    assert body["features"] == ["cards:spend"] and "feature_service" not in body

    renamed = FeatureService(name="local", features=[env.cards.with_name("c")])
    with pytest.raises(ValueError, match="cannot resolve"):
        send(renamed.detach(env.store.registry, "demo"))
