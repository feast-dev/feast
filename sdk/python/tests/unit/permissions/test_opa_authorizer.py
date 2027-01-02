import asyncio
import json
import shutil
import socket
import subprocess
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
import requests
from fastapi import FastAPI
from fastapi.testclient import TestClient

from feast import Entity, FeatureService, FeatureView, Field, FileSource, Project
from feast import feature_server as server
from feast.api.registry.rest.saved_datasets import get_saved_dataset_router
from feast.errors import AuthorizationUnavailableError, FeastPermissionError
from feast.permissions.action import AuthzedAction
from feast.permissions.auth_model import (
    FeastAuthorizationConfig,
    OpaAuthorizationConfig,
)
from feast.permissions.authorizer import OpaAuthorizer, describe_resource
from feast.permissions.security_manager import (
    SecurityManager,
    assert_all_permissions,
    assert_permissions,
    assert_permissions_to_update,
    get_security_manager,
    no_security_manager,
    permitted_resources,
    set_security_manager,
)
from feast.permissions.server.utils import AuthManagerType, init_security_manager
from feast.permissions.user import User
from feast.repo_config import RepoConfig
from feast.types import Float64

READ = AuthzedAction.READ_ONLINE
EXAMPLE = Path(__file__).parents[5] / "examples" / "opa-authorization"


def _view(name, **tags):
    return FeatureView(
        name=name,
        entities=[],
        schema=[Field(name="f", dtype=Float64)],
        source=FileSource(name=f"{name}_source", path="x.parquet"),
        tags=tags,
    )


class FakeOpa:
    """Answers every query with ``respond(input)``; records the queries."""

    def __init__(self):
        self.queries, self.headers = [], []
        self.status = 200
        self.answer_headers = {}
        self.delay = 0.0
        self.respond = lambda query: {"result": list(range(len(query["resources"])))}
        fake = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                query = json.loads(body)["input"]
                fake.queries.append(query)
                fake.headers.append(dict(self.headers))
                time.sleep(fake.delay)
                answer = fake.respond(query)
                payload = answer if isinstance(answer, bytes) else json.dumps(answer)
                payload = payload if isinstance(payload, bytes) else payload.encode()
                self.send_response(fake.status)
                self.send_header("Content-Length", str(len(payload)))
                for name, value in fake.answer_headers.items():
                    self.send_header(name, value)
                self.end_headers()
                try:
                    self.wfile.write(payload)
                except BrokenPipeError:
                    pass

            def log_message(self, *args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}/v1/data/feast/allowed"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()


@pytest.fixture
def opa():
    fake = FakeOpa()
    yield fake
    fake.server.shutdown()
    fake.server.server_close()
    no_security_manager()


def _authorizer(opa, **config):
    return OpaAuthorizer(OpaAuthorizationConfig(type="opa", url=opa.url, **config))


def _login(authorizer, user, registry=None):
    # An unusable registry proves that Feast permissions are not consulted.
    registry = registry or MagicMock(
        list_permissions=MagicMock(side_effect=AssertionError)
    )
    manager = SecurityManager("demo", registry, authorizer)
    manager.set_current_user(user)
    set_security_manager(manager)
    return manager


DANA = User("dana", ["ds"], ["risk"], ["ns"], {"region": "eu", "email": "dana@x.org"})


def test_query_document(opa):
    authorizer = _authorizer(opa, forward_claims=["region", "absent"], token="secret")
    views = [_view("cards", pii="true"), FeatureService(name="fraud", features=[])]
    assert authorizer.permitted(DANA, "demo", views, [READ]) == [True, True]
    assert opa.queries == [
        {
            "user": {
                "name": "dana",
                "roles": ["ds"],
                "groups": ["risk"],
                "namespaces": ["ns"],
                "claims": {"region": "eu"},
            },
            "project": "demo",
            "actions": ["read_online"],
            "resources": [
                {
                    "type": "FeatureView",
                    "name": "cards",
                    "tags": {"pii": "true"},
                    "owner": "",
                },
                {"type": "FeatureService", "name": "fraud", "tags": {}, "owner": ""},
            ],
        }
    ]
    assert opa.headers[0]["Authorization"] == "Bearer secret"


def test_resource_types_are_the_ones_permissions_name():
    assert describe_resource(FileSource(name="s", path="p"))["type"] == "DataSource"
    assert describe_resource(Project(name="p"))["type"] == "Project"
    assert describe_resource(Entity(name="e"))["type"] == "Entity"


def test_assert_and_filter(opa):
    opa.respond = lambda query: {
        "result": [i for i, r in enumerate(query["resources"]) if r["name"] == "ok"]
    }
    _login(_authorizer(opa), DANA)
    ok, other = _view("ok"), _view("other")
    assert assert_permissions(ok, [READ]) is ok
    assert permitted_resources([other, ok], READ) == [ok]
    with pytest.raises(FeastPermissionError, match="FeatureView:other"):
        assert_permissions(other, [READ])

    opa.queries.clear()
    with pytest.raises(FeastPermissionError, match="FeatureView:other"):
        assert_all_permissions([ok, other], [READ])
    assert len(opa.queries) == 1


def test_update_asks_for_the_stored_and_the_new_definition(opa):
    opa.respond = lambda query: {
        "result": [
            i for i, r in enumerate(query["resources"]) if r["tags"] == {"team": "a"}
        ]
    }
    _login(_authorizer(opa), DANA)
    stored, taken_over = _view("v", team="b"), _view("v", team="a")
    with pytest.raises(FeastPermissionError):
        assert_permissions_to_update(
            taken_over, lambda name, project, allow_cache: stored, "demo"
        )


def test_user_is_required(opa):
    _login(_authorizer(opa), None)
    with pytest.raises(FeastPermissionError):
        assert_permissions(_view("v"), [READ])
    with pytest.raises(FeastPermissionError):
        permitted_resources([_view("v")], READ)
    assert opa.queries == []


def test_project_of_the_request(opa):
    manager = _login(_authorizer(opa), DANA)
    token = manager.set_current_project("other")
    assert_permissions(_view("v"), [READ])
    manager.reset_current_project(token)
    assert_permissions(_view("v"), [READ])
    assert [q["project"] for q in opa.queries] == ["other", "demo"]


@pytest.mark.parametrize(
    "answer",
    [
        {},  # the rule does not exist
        {"result": True},
        {"result": [True]},
        {"result": [1]},
        {"result": [-1]},
        {"result": ["0"]},
        {"result": {"0": True}},
        {"result": None},
        [0],
        b"not json",
    ],
)
def test_unusable_answers_deny(opa, answer):
    opa.respond = lambda query: answer
    _login(_authorizer(opa), DANA)
    with pytest.raises(AuthorizationUnavailableError):
        assert_permissions(_view("v"), [READ])


@pytest.mark.parametrize("status", [302, 401, 500])
def test_error_status_denies(opa, status):
    opa.status = status
    with pytest.raises(AuthorizationUnavailableError):
        _authorizer(opa).permitted(DANA, "demo", [_view("v")], [READ])


def test_retry_after_does_not_outlast_the_timeout(opa):
    opa.status = 503
    opa.answer_headers = {"Retry-After": "5"}
    start = time.monotonic()
    with pytest.raises(AuthorizationUnavailableError):
        _authorizer(opa).permitted(DANA, "demo", [_view("v")], [READ])
    assert time.monotonic() - start < 2


@pytest.mark.parametrize(
    "error,status",
    [(AuthorizationUnavailableError(), 503), (FeastPermissionError("no"), 403)],
)
def test_create_dataset_tells_an_outage_from_a_denial(error, status):
    handler = MagicMock()
    handler.CreateDatasetFromRetrieval.side_effect = error
    app = FastAPI()
    app.include_router(get_saved_dataset_router(handler))
    response = TestClient(app).post(
        "/saved_datasets/create",
        json={
            "name": "d",
            "project": "demo",
            "storage_type": "file",
            "storage_path": "d.parquet",
            "feature_service_name": "s",
            "entity_source_type": "inline",
            "entity_keys": ["k"],
            "entity_values": "1",
            "start_date": "2026-01-01",
            "end_date": "2026-01-02",
        },
    )
    assert response.status_code == status


def test_timeout_and_unreachable_deny_without_leaking_the_address(opa):
    opa.delay = 0.5
    slow = _authorizer(opa, timeout_seconds=0.05)
    with pytest.raises(AuthorizationUnavailableError) as e:
        slow.permitted(DANA, "demo", [_view("v")], [READ])
    assert "127.0.0.1" not in str(e.value)
    assert e.value.http_status_code() == 503

    down = OpaAuthorizer(OpaAuthorizationConfig(type="opa", url="http://127.0.0.1:1/x"))
    with pytest.raises(AuthorizationUnavailableError):
        down.permitted(DANA, "demo", [_view("v")], [READ])


def test_decisions_are_not_cached_by_default(opa):
    authorizer = _authorizer(opa)
    for _ in range(2):
        authorizer.permitted(DANA, "demo", [_view("v")], [READ])
    assert len(opa.queries) == 2


def test_cache_separates_everything_a_policy_can_see(opa):
    authorizer = _authorizer(opa, cache_ttl_seconds=60, forward_claims=["region"])
    view = _view("v")

    def ask(user=DANA, project="demo", resource=view, action=READ):
        before = len(opa.queries)
        authorizer.permitted(user, project, [resource], [action])
        return len(opa.queries) > before

    assert ask() and not ask()
    assert ask(user=User("dana", ["admin"], ["risk"], ["ns"], {"region": "eu"}))
    assert ask(user=User("dana", ["ds"], ["risk"], ["ns"], {"region": "us"}))
    assert ask(project="other")
    assert ask(resource=_view("v", pii="true"))
    assert ask(action=AuthzedAction.UPDATE)


def test_cache_asks_only_for_what_is_missing_and_expires(opa):
    opa.respond = lambda query: {
        "result": [i for i, r in enumerate(query["resources"]) if r["name"] != "b"]
    }
    authorizer = _authorizer(opa, cache_ttl_seconds=0.2)
    a, b, c = _view("a"), _view("b"), _view("c")
    assert authorizer.permitted(DANA, "demo", [b], [READ]) == [False]
    assert authorizer.permitted(DANA, "demo", [a, b, c], [READ]) == [True, False, True]
    assert [r["name"] for r in opa.queries[-1]["resources"]] == ["a", "c"]
    time.sleep(0.25)
    authorizer.permitted(DANA, "demo", [b], [READ])
    assert len(opa.queries) == 3


def test_failures_are_not_cached(opa):
    authorizer = _authorizer(opa, cache_ttl_seconds=60)
    opa.status = 500
    with pytest.raises(AuthorizationUnavailableError):
        authorizer.permitted(DANA, "demo", [_view("v")], [READ])
    opa.status = 200
    assert authorizer.permitted(DANA, "demo", [_view("v")], [READ]) == [True]


def test_slow_opa_does_not_block_the_event_loop(opa):
    opa.delay = 0.3
    _login(_authorizer(opa), DANA)
    store = MagicMock()
    store.get_feature_service = lambda *a, **k: FeatureService(name="s", features=[])
    request = server.GetOnlineFeaturesRequest(entities={}, feature_service="s")

    async def run():
        ticks = 0
        task = asyncio.ensure_future(server._get_features(request, store))
        while not task.done():
            await asyncio.sleep(0.01)
            ticks += 1
        await task
        return ticks

    assert asyncio.run(run()) > 10


# --- configuration


def _config(tmp_path, auth):
    return RepoConfig(
        project="demo",
        provider="local",
        registry=str(tmp_path / "r.db"),
        entity_key_serialization_version=3,
        auth=auth,
    )


OIDC = {"type": "oidc", "auth_discovery_url": "http://idp/.well-known"}


def test_default_is_feast(tmp_path):
    auth = _config(tmp_path, OIDC).auth_config
    assert isinstance(auth.authorization, FeastAuthorizationConfig)


@pytest.mark.parametrize("auth", [OIDC, {"type": "kubernetes"}])
def test_server_uses_opa_when_configured(tmp_path, auth):
    auth = {**auth, "authorization": {"type": "opa", "url": "http://opa/v1/data/x"}}
    store = SimpleNamespace(
        project="demo", registry=MagicMock(), config=_config(tmp_path, auth)
    )
    try:
        init_security_manager(AuthManagerType(auth["type"]), store)
        assert isinstance(get_security_manager().authorizer, OpaAuthorizer)
    finally:
        no_security_manager()


@pytest.mark.parametrize(
    "auth,message",
    [
        (
            {"type": "no_auth", "authorization": {"type": "opa", "url": "http://o"}},
            "needs to know",
        ),
        ({**OIDC, "authorization": {"type": "opa"}}, "url"),
        ({**OIDC, "authorization": {"type": "opa", "url": "localhost:8181"}}, "url"),
        ({**OIDC, "authorization": {"type": "cedar"}}, "cedar"),
        (
            {**OIDC, "authorization": {"type": "opa", "url": "http://o", "tll": 1}},
            "tll",
        ),
    ],
)
def test_invalid_configuration(tmp_path, auth, message):
    with pytest.raises(ValueError, match=message):
        _config(tmp_path, auth).auth_config


def test_opa_token_is_not_printed():
    config = OpaAuthorizationConfig(type="opa", url="http://o", token="secret")
    assert "secret" not in repr(config)


# --- the example policy on a real OPA server


@pytest.fixture(scope="module")
def real_opa():
    binary = shutil.which("opa")
    if binary is None:
        pytest.skip("the opa binary is not installed")
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        address = f"127.0.0.1:{s.getsockname()[1]}"
    process = subprocess.Popen(
        [binary, "run", "--server", "--addr", address]
        + [str(EXAMPLE / name) for name in ("feast.rego", "policy.rego")],
        stderr=subprocess.DEVNULL,
    )
    try:
        for _ in range(100):
            try:
                if requests.get(f"http://{address}/health", timeout=1).ok:
                    break
            except requests.ConnectionError:
                time.sleep(0.1)
        yield SimpleNamespace(url=f"http://{address}/v1/data/feast/allowed")
    finally:
        process.terminate()
        process.wait(timeout=10)


def test_example_policy(real_opa):
    authorizer = _authorizer(real_opa, forward_claims=["region"])
    resources = [
        _view("cards"),
        _view("people", pii="true"),
        FeatureService(name="fraud", features=[]),
    ]

    def ask(user, *actions):
        return authorizer.permitted(user, "demo", resources, list(actions))

    scientist = User("dana", ["data-scientist"])
    assert ask(scientist, READ) == [True, False, False]
    in_eu = User("dana", ["data-scientist"], claims={"region": "eu"})
    assert ask(in_eu, READ) == [True, True, False]
    describe, update = AuthzedAction.DESCRIBE, AuthzedAction.UPDATE
    assert ask(in_eu, describe, update) == [False, False, False]
    assert ask(User("fraud-app"), READ) == [False, False, True]
    assert ask(User("root", ["admin"]), describe, update) == [True, True, True]
    assert ask(User("nobody"), READ) == [False, False, False]


def test_example_policy_with_a_misspelled_rule_denies(real_opa):
    wrong = SimpleNamespace(url=real_opa.url.replace("allowed", "alowed"))
    with pytest.raises(AuthorizationUnavailableError):
        _authorizer(wrong).permitted(DANA, "demo", [_view("v")], [READ])
