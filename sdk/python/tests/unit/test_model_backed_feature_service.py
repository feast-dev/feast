"""Feature services whose features come from a model, and unapplied services."""

import asyncio
import json
import warnings
from contextlib import nullcontext
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pandas as pd
import pytest
import requests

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
from feast.mlflow_integration.client import FeastMlflowClient
from feast.mlflow_integration.model_features import (
    ModelFeaturesError,
    feature_refs_from_model_metadata,
    projections_from_model_metadata,
    to_model_metadata,
)
from feast.mlflow_integration.model_resolver import (
    FeastMlflowModelResolutionError,
    FeastMlflowModelResolver,
    _parse_model_uri,
)
from feast.offline_server import OfflineServer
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
        self.down = False
        self.reads = 0

    def check_connection(self):
        if self.down:
            raise ConnectionError("mlflow is down")

    def push(self, version, service):
        self.models[version] = to_model_metadata(
            service.detach(self.store.registry, self.store.project)
        )
        self.production = version

    def load_model_projections(self, model_uri, feature_views=None):
        self.reads += 1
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


def _write_other(env):
    """Give the two views different values for the same feature."""
    row = {"card_id": [1], "spend": [999.0], "count": [77]}
    row["event_timestamp"] = [datetime.now(tz=timezone.utc)]
    env.store.write_to_online_store("other", pd.DataFrame(row))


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
        ("models:/team@fraud/3", ("team@fraud", "3")),
        ("models:/team@fraud@production", ("team@fraud", "production")),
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


def _during_next_model_read(env, monkeypatch, change):
    """Run *change* in another process's store while a sync reads the model."""
    load = env.mlflow.load_model_projections
    other_process = FeatureStore(config=env.store.config)
    other_process._mlflow_client = env.mlflow

    def slow_load(*args, **kwargs):
        monkeypatch.setattr(env.mlflow, "load_model_projections", load)
        change(other_process)
        return load(*args, **kwargs)

    monkeypatch.setattr(env.mlflow, "load_model_projections", slow_load)


def test_sync_keeps_a_concurrent_apply(env, monkeypatch):
    _deploy(env)
    edited = _pointer()
    edited.description = "edited"
    entity = Entity(name="merchant", join_keys=["merchant_id"])
    _during_next_model_read(env, monkeypatch, lambda s: s.apply([edited, entity]))
    env.mlflow.production = "1"

    env.store.sync_model_feature_services()

    reader = FeatureStore(config=env.store.config)
    service = reader.get_feature_service("fraud")
    assert service.description == "edited"
    assert service.current_model_version == "1"
    assert reader.get_entity("merchant") == entity


def test_sync_does_not_undo_a_concurrent_change_of_model(env, monkeypatch):
    _deploy(env)
    moved = FeatureService(name="fraud", model="models:/fraud@staging")
    _during_next_model_read(env, monkeypatch, lambda s: s.apply([moved]))

    with pytest.raises(ModelFeatureSyncError, match="during the sync"):
        env.store.sync_model_feature_services()

    reader = FeatureStore(config=env.store.config)
    assert reader.get_feature_service("fraud").model == "models:/fraud@staging"


def test_sync_does_not_restore_a_deleted_service(env, monkeypatch):
    _deploy(env)
    _during_next_model_read(
        env, monkeypatch, lambda s: s.delete_feature_service("fraud")
    )

    with pytest.raises(ModelFeatureSyncError, match="does not exist"):
        env.store.sync_model_feature_services()

    assert FeatureStore(config=env.store.config).list_feature_services() == []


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


def test_versions_can_use_one_alias_for_different_views(env):
    _write_other(env)
    for version, view in (("1", env.cards), ("2", env.other)):
        features = [view[["spend"]].with_name("stats")]
        env.mlflow.push(version, FeatureService(name="x", features=features))
        env.store.apply([_pointer()])
    env.store.refresh_registry()

    def read(version):
        return _online(env.store, env.store.get_feature_service("fraud", True, version))

    assert [read("1"), read("2"), read("1")] == [
        {"spend": 10.0},
        {"spend": 999.0},
        {"spend": 10.0},
    ]


def test_selections_from_a_view_without_schema_do_not_share_cache(env):
    def view():
        return FeatureView(
            name="inferred",
            entities=[Entity(name="card", join_keys=["card_id"])],
            source=env.cards.batch_source,
            ttl=timedelta(days=1),
        )

    now = datetime.now(tz=timezone.utc)
    env.store.apply([view()])
    env.store.materialize(now - timedelta(days=1), now, ["inferred"])
    env.store.refresh_registry()
    for feature, value in (("spend", 10.0), ("count", 1)):
        service = FeatureService(name="s", features=[view()[[feature]]])
        assert _online(env.store, service) == {feature: value}


@pytest.mark.parametrize("held", [True, False])
def test_client_follows_a_sync_by_another_process(env, held):
    env.mlflow.push("1", FeatureService(name="x", features=[env.cards[["spend"]]]))
    env.store.apply([_pointer()])
    env.store.refresh_registry()
    service = env.store.get_feature_service("fraud") if held else _pointer()
    entity_df = pd.DataFrame(
        {"card_id": [1], "event_timestamp": [datetime.now(tz=timezone.utc)]}
    )

    def trained_on():
        df = env.store.get_historical_features(entity_df, service).to_df()
        return set(df.columns) - {"card_id", "event_timestamp"}

    assert _online(env.store, service) == {"spend": 10.0}
    assert trained_on() == {"spend"}

    other_process = FeatureStore(config=env.store.config)
    other_process._mlflow_client = env.mlflow
    for version, view in (("2", env.other), ("3", env.cards)):
        env.mlflow.push(version, FeatureService(name="x", features=[view[["count"]]]))
        other_process.sync_model_feature_services()
        # What an expired registry cache does. It leaves the other caches alone.
        env.store.registry.refresh("demo")
        assert _online(env.store, service) == {"count": 1}
        assert trained_on() == {"count"}


@pytest.mark.parametrize("was_pointer", [True, False])
def test_apply_does_not_drop_served_features(env, was_pointer):
    _deploy(env)
    if not was_pointer:
        plain = FeatureService(name="fraud", features=[env.other[["count"]]])
        env.store.apply([plain])
    env.mlflow.production = None
    moved = FeatureService(name="fraud", model="models:/fraud@champion")
    with pytest.raises(ModelFeatureSyncError, match="would lose them"):
        env.store.apply([moved])
    assert _online(env.store, env.store.get_feature_service("fraud")) == {"count": 1}

    env.mlflow.production = "1"
    env.store.apply([moved])
    assert _online(env.store, env.store.get_feature_service("fraud")) == {"spend": 10.0}


def test_empty_definitions_are_rejected(env):
    _deploy(env)
    with pytest.raises(ModelFeaturesError, match="no features"):
        to_model_metadata(FeatureService(name="empty", features=[]))
    with pytest.raises(ModelFeaturesError, match="only points to"):
        FeastMlflowClient.features_metadata(
            SimpleNamespace(_store=env.store), _pointer()
        )

    env.mlflow.models["3"] = {
        "feast_features": {"format_version": 1, "feature_views": []}
    }
    env.mlflow.production = "3"
    with pytest.raises(ModelFeatureSyncError, match="empty feature definition"):
        env.store.sync_model_feature_services()
    assert _online(env.store, env.store.get_feature_service("fraud")) == {"count": 1}


def test_outage_is_noticed_once_for_all_services(env):
    _deploy(env)
    env.mlflow.down, env.mlflow.reads = True, 0
    pointers = [FeatureService(name=n, model=URI) for n in ("fraud", "a", "b")]
    with pytest.warns(UserWarning, match="keeping version 2"):
        env.store.apply(pointers)
    with pytest.raises(ModelFeatureSyncError, match="mlflow is down"):
        env.store.sync_model_feature_services()
    assert env.mlflow.reads == 0


@pytest.mark.parametrize(
    "outcome,fails",
    [
        (200, False),
        (401, False),
        (404, False),
        (503, True),
        (requests.exceptions.SSLError(), False),
        (requests.exceptions.ConnectionError(), True),
        (requests.exceptions.ReadTimeout(), True),
    ],
)
def test_connection_check(monkeypatch, outcome, fails):
    def head(url, timeout):
        assert timeout <= 5
        if isinstance(outcome, Exception):
            raise outcome
        return SimpleNamespace(status_code=outcome)

    monkeypatch.setattr("feast.mlflow_integration.client.requests.head", head)
    client = SimpleNamespace(_client=SimpleNamespace(tracking_uri="http://mlflow"))
    with pytest.raises(ConnectionError) if fails else nullcontext():
        FeastMlflowClient.check_connection(client)


def test_connection_check_skips_local_stores(monkeypatch):
    monkeypatch.setattr("feast.mlflow_integration.client.requests.head", None)
    client = SimpleNamespace(_client=SimpleNamespace(tracking_uri="sqlite:///m.db"))
    FeastMlflowClient.check_connection(client)


def _resolver(env, tmp_path, logged):
    """A resolver over a registry whose version N was logged with ``logged[N]``."""

    def version(name, number):
        return SimpleNamespace(
            name=name,
            version=number,
            run_id=number,
            tags={"feast.feature_service": "fraud"},
        )

    def download(run_id, path):
        file = tmp_path / f"{run_id}.json"
        file.write_text(json.dumps(logged[run_id]))
        return str(file)

    client = SimpleNamespace(
        get_model_version=version,
        get_model_version_by_alias=lambda name, alias: version(name, "2"),
        list_artifacts=lambda run_id: [SimpleNamespace(path="feast_features.json")],
        download_artifacts=download,
    )
    return FeastMlflowModelResolver(env.store, None, client)


def test_resolver_checks_each_version_against_its_own_features(env, tmp_path):
    pytest.importorskip("mlflow")
    _deploy(env)
    logged = {"1": ["cards:spend"], "2": ["other:count"], "3": ["cards:spend"]}
    resolver = _resolver(env, tmp_path, logged)
    for uri in ("models:/fraud/1", "models:/fraud/2", URI):
        assert resolver.resolve(uri) == "fraud"
    with pytest.raises(FeastMlflowModelResolutionError, match="version 3"):
        resolver.resolve("models:/fraud/3")
    logged["1"] = ["cards:count"]
    with pytest.raises(FeastMlflowModelResolutionError, match="mismatch"):
        resolver.resolve("models:/fraud/1")


@pytest.fixture
def real_mlflow(env, tmp_path, monkeypatch):
    """The environment's store, connected to a real MLflow database."""
    mlflow = pytest.importorskip("mlflow")
    dummy = pytest.importorskip("sklearn.dummy")
    monkeypatch.chdir(tmp_path)
    uri = f"sqlite:///{tmp_path}/mlflow.db"
    store = FeatureStore(
        config=RepoConfig(
            project="demo",
            provider="local",
            registry=env.store.config.registry,
            online_store=env.store.config.online_store,
            entity_key_serialization_version=3,
            mlflow={"enabled": True, "tracking_uri": uri},
        )
    )
    model = dummy.DummyClassifier().fit([[0], [1]], [0, 1])
    previous = mlflow.get_tracking_uri()

    def log(retrieved=None, **services):
        """Log one model per service in one run. Returns the run's file, if any."""
        with store.mlflow.start_run() as run:
            mlflow.set_tag("feast.feature_service", "svc")
            if retrieved:
                mlflow.set_tag("feast.feature_refs", retrieved)
            for name, service in services.items():
                store.mlflow.log_model(
                    model,
                    name,
                    features=service,
                    registered_model_name=name,
                    pip_requirements=[],
                )
        client, run_id = store.mlflow.client, run.info.run_id
        if "feast_features.json" not in [a.path for a in client.list_artifacts(run_id)]:
            return None
        with open(client.download_artifacts(run_id, "feast_features.json")) as f:
            return json.load(f)

    yield SimpleNamespace(store=store, log=log)
    mlflow.set_tracking_uri(previous)


def test_models_are_checked_against_their_own_features(env, real_mlflow):
    spend = FeatureService(name="svc", features=[env.cards[["spend"]]])
    both = FeatureService(name="x", features=[env.cards[["spend", "count"]]])
    real_mlflow.store.apply([spend])
    resolve = real_mlflow.store.mlflow.resolve_features

    # What the run retrieved does not matter when the model has its own features.
    assert real_mlflow.log("cards:spend,cards:count", a=spend, b=both) is None
    assert resolve("models:/a/1") == "svc"
    with pytest.raises(FeastMlflowModelResolutionError, match="mismatch"):
        resolve("models:/b/1")


def test_models_without_features_use_what_the_run_retrieved(env, real_mlflow):
    spend = FeatureService(name="svc", features=[env.cards[["spend"]]])
    real_mlflow.store.apply([spend])
    resolve = real_mlflow.store.mlflow.resolve_features

    # A model with its own features in the same run does not use the file.
    assert real_mlflow.log("cards:count", a=None, b=spend) == ["cards:count"]
    with pytest.raises(FeastMlflowModelResolutionError, match="mismatch"):
        resolve("models:/a/1")
    assert resolve("models:/b/1") == "svc"
    assert real_mlflow.log("cards:spend", a=None) == ["cards:spend"]
    assert resolve("models:/a/2") == "svc"


def test_feature_refs_match_the_projections(env):
    service = FeatureService(
        name="x", features=[env.cards[["count", "spend"]].with_name("a"), env.other]
    )
    service.feature_view_projections[1].version_tag = 2
    assert feature_refs_from_model_metadata(to_model_metadata(service)) == [
        f"{projection.name_to_use()}:{feature.name}"
        for projection in service.feature_view_projections
        for feature in projection.features
    ]
    assert feature_refs_from_model_metadata(None) is None
    assert feature_refs_from_model_metadata({"other": 1}) is None


# --- offline server


@pytest.mark.parametrize("applied", [None, "spend", "count"])
def test_offline_server_knows_aliases_of_unapplied_services(env, applied):
    if applied:
        # Another service uses the same alias, maybe without the requested feature.
        features = [env.cards[[applied]].with_name("sender")]
        env.store.apply([FeatureService(name="other", features=features)])
    view = OfflineServer.get_feature_view_by_name(
        SimpleNamespace(store=env.store), "cards", "sender", "demo", {}
    )
    entity_df = pd.DataFrame(
        {"card_id": [1], "event_timestamp": [datetime.now(tz=timezone.utc)]}
    )
    job = env.store._get_provider().offline_store.get_historical_features(
        env.store.config,
        [view],
        ["sender:spend"],
        entity_df,
        env.store.registry,
        "demo",
        full_feature_names=True,
    )
    assert job.to_df()["sender__spend"].tolist() == [10.0]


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
    body = send(local)
    assert body["features"] == ["cards:spend"] and "feature_service" not in body

    # The deployed model has the same name, but not the features asked for.
    body = send(FeatureService(name="fraud", features=[env.cards[["spend"]]]))
    assert body["features"] == ["cards:spend"] and "feature_service" not in body

    assert send(_pointer())["feature_service"] == "fraud"
    env.store.apply([FeatureService(name="plain", features=[env.cards])])
    assert send(env.store.get_feature_service("plain"))["feature_service"] == "plain"

    renamed = FeatureService(name="local", features=[env.cards.with_name("c")])
    with pytest.raises(ValueError, match="cannot resolve"):
        send(renamed)
