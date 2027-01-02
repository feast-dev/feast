"""Tests for feature view versioning in the remote online store.

Most tests run a remote client against an in-process feature server backed by
SQLite, so they cover the request format and the server's handling of it.
"""

from datetime import datetime, timedelta
from unittest.mock import patch

import pandas as pd
import pytest
import requests
from fastapi.testclient import TestClient

from feast import Entity, FeatureStore, FeatureView, Field, FileSource, RepoConfig
from feast.errors import FeastPermissionError
from feast.feature_server import get_app
from feast.infra.online_stores.remote import RemoteOnlineStore, _build_feature_refs
from feast.infra.online_stores.sqlite import SqliteOnlineStore
from feast.labeling.label_view import LabelView
from feast.permissions.client.http_auth_requests_wrapper import HttpSessionManager
from feast.types import Array, Float32, Int64, String
from feast.value_type import ValueType

NOW = datetime.now()


def _config(tmp_path, online_store, versioning=True):
    return RepoConfig(
        project="test_project",
        provider="local",
        registry={
            "path": str(tmp_path / "registry.db"),
            "cache_ttl_seconds": 0,
            "enable_online_feature_view_versioning": versioning,
        },
        online_store=online_store,
        offline_store={"type": "file"},
        entity_key_serialization_version=3,
    )


def _feature_view(tmp_path, *extra_fields, tags=None):
    return FeatureView(
        name="docs",
        entities=[Entity(name="id", join_keys=["id"], value_type=ValueType.INT64)],
        ttl=timedelta(days=1),
        schema=[
            Field(name="id", dtype=Int64),
            Field(name="text", dtype=String),
            Field(
                name="embedding",
                dtype=Array(Float32),
                vector_index=True,
                vector_length=2,
            ),
            *extra_fields,
        ],
        source=FileSource(path=str(tmp_path / "docs.parquet"), timestamp_field="ts"),
        tags=tags or {},
    )


def _rows(text, **extra):
    return pd.DataFrame(
        {"id": [1], "text": [text], "embedding": [[1.0, 2.0]], "ts": [NOW], **extra}
    )


@pytest.fixture
def server(tmp_path):
    """A SQLite-backed store with v0 and an active v1, each holding its own row."""
    store = FeatureStore(
        config=_config(
            tmp_path,
            {
                "type": "sqlite",
                "path": str(tmp_path / "online.db"),
                "text_search_enabled": True,
            },
        )
    )
    entity = Entity(name="id", join_keys=["id"], value_type=ValueType.INT64)
    store.apply([entity, _feature_view(tmp_path, tags={"release": "old"})])
    store.write_to_online_store("docs", _rows("zero"))
    store.apply([_feature_view(tmp_path, Field(name="extra", dtype=Int64))])
    store.write_to_online_store("docs", _rows("one", extra=[1]))
    return store


@pytest.fixture
def http(server):
    """Route the remote client's requests to the feature server."""
    app_client = TestClient(get_app(server), raise_server_exceptions=False)

    def post(_session, url, json=None, **_kwargs):
        return app_client.post(url.removeprefix("http://server"), json=json)

    # The cached session binds the first ``post`` it sees, so start and end clean.
    HttpSessionManager.close_session()
    with patch.object(requests.Session, "post", post):
        yield app_client
    HttpSessionManager.close_session()


@pytest.fixture
def client(tmp_path, server, http):
    return FeatureStore(
        config=_config(tmp_path, {"type": "remote", "path": "http://server"})
    )


def _read(store, ref):
    return store.get_online_features([f"{ref}:text"], [{"id": 1}]).to_dict()["text"]


@pytest.mark.parametrize(
    "ref, expected", [("docs", "one"), ("docs@v0", "zero"), ("docs@v1", "one")]
)
class TestVersionedReads:
    def test_get_online_features(self, client, ref, expected):
        assert _read(client, ref) == [expected]

    def test_retrieve_online_documents_v2(self, client, ref, expected):
        response = client.retrieve_online_documents_v2(
            features=[f"{ref}:text"], query_string="zero OR one", top_k=1
        )
        assert response.to_dict()["text"] == [expected]


@pytest.mark.parametrize(
    "pinned, expected",
    [(None, ["docs:text"]), (0, ["docs@v0:text"]), (2, ["docs@v2:text"])],
)
def test_direct_read_requests_keep_pinned_version(tmp_path, pinned, expected):
    store = RemoteOnlineStore()
    table = _feature_view(tmp_path)
    # The active version alone must not pin reads.
    table.current_version_number = 5
    table.projection.version_tag = pinned

    requests_built = [
        store._construct_online_read_api_json_request([], table, ["text"]),
        store._construct_online_documents_api_json_request(table, ["text"]),
        store._construct_online_documents_v2_api_json_request(table, ["text"], None, 1),
    ]
    assert [r["features"] for r in requests_built] == [expected] * 3
    assert _build_feature_refs(table, None) == []


def test_versioned_read_check_accepts_remote_store(tmp_path):
    table = _feature_view(tmp_path)
    table.projection.version_tag = 2
    RemoteOnlineStore()._check_versioned_read_support([(table, ["text"])])


class TestVersionedWrites:
    @pytest.mark.parametrize(
        "version, v0, v1",
        [
            (None, "zero", "new"),
            ("latest", "zero", "new"),
            ("v1", "zero", "new"),
            ("v0", "new", "one"),
        ],
    )
    def test_write_reaches_only_the_requested_version(self, client, version, v0, v1):
        extra = {} if version == "v0" else {"extra": [2]}
        client.write_to_online_store("docs", _rows("new", **extra), version=version)

        assert _read(client, "docs@v0") == [v0]
        assert _read(client, "docs@v1") == [v1]

    def test_unknown_version_is_rejected(self, http, server):
        response = http.post(
            "/write-to-online-store",
            json={
                "feature_view_name": "docs",
                "df": _rows("new").astype({"ts": str}).to_dict("list"),
                "version": "v9",
            },
        )
        assert response.status_code == 404
        assert _read(server, "docs") == ["one"]

    @pytest.mark.parametrize("pinned, expected", [(None, None), (0, "v0"), (2, "v2")])
    def test_request_sends_only_a_pinned_version(self, tmp_path, pinned, expected):
        table = _feature_view(tmp_path)
        table.current_version_number = 5
        table.projection.version_tag = pinned
        config = _config(tmp_path, {"type": "remote", "path": "http://server"})
        with patch(
            "feast.infra.online_stores.remote.post_remote_online_write"
        ) as mock_post:
            mock_post.return_value.status_code = 200
            RemoteOnlineStore().online_write_batch(config, table, [], None)
        assert mock_post.call_args.kwargs["req_body"].get("version") == expected

    @pytest.mark.parametrize(
        "version, v1, v2",
        [(None, "one", "new"), ("latest", "one", "new"), ("v1", "new", "two")],
    )
    def test_client_with_outdated_registry(
        self, tmp_path, server, client, version, v1, v2
    ):
        """The server decides what is active, and an explicit version is kept."""
        outdated = client.get_feature_view("docs")
        assert outdated.current_version_number == 1
        server.apply([_feature_view(tmp_path)])
        assert server.get_feature_view("docs").current_version_number == 2
        server.write_to_online_store("docs", _rows("two"))

        with patch.object(client, "list_all_feature_views", lambda *_args: [outdated]):
            client.write_to_online_store(
                "docs", _rows("new", extra=[2]), version=version
            )

        assert _read(server, "docs@v0") == ["zero"]
        assert _read(server, "docs@v1") == [v1]
        assert _read(server, "docs@v2") == [v2]

    def test_versioning_disabled(self, client, server):
        server.config.registry.enable_online_feature_view_versioning = False

        for version in ("v0", "v1"):
            with pytest.raises(
                ValueError, match="enable_online_feature_view_versioning"
            ):
                server.write_to_online_store("docs", _rows("new"), version=version)
        # Ordinary writes from a client that has versioning on still work.
        client.write_to_online_store("docs", _rows("new", extra=[2]))

    @pytest.mark.parametrize("version", ["v0", "v1"])
    def test_store_without_versioning_is_rejected(self, client, server, version):
        """Such a store has one table per view, so the write would hit active rows."""
        rows = _rows("new", **({} if version == "v0" else {"extra": [2]}))
        with patch.object(
            SqliteOnlineStore, "_is_versioned_read_supported", return_value=False
        ):
            with pytest.raises(ValueError, match="SqliteOnlineStore does not support"):
                server.write_to_online_store("docs", rows, version=version)
            with pytest.raises(Exception, match="500"):
                client.write_to_online_store("docs", rows, version=version)

        assert _read(server, "docs@v0") == ["zero"]
        assert _read(server, "docs@v1") == ["one"]

    def test_label_view_is_rejected(self, server):
        labels = LabelView(
            name="labels",
            entities=[Entity(name="id", join_keys=["id"], value_type=ValueType.INT64)],
            schema=[Field(name="id", dtype=Int64), Field(name="label", dtype=String)],
        )
        with pytest.raises(ValueError, match="label views do not support"):
            server._get_feature_view_version_for_online_write(labels, "v0")

    def test_server_authorizes_the_requested_version(self, client, server):
        def deny_old_release(resource, actions):
            if resource.tags.get("release") == "old":
                raise FeastPermissionError("denied")

        with patch("feast.feature_server.assert_permissions", deny_old_release):
            with pytest.raises(Exception, match="403"):
                client.write_to_online_store("docs", _rows("new"), version="v0")
            client.write_to_online_store("docs", _rows("new", extra=[2]))

        assert _read(server, "docs@v0") == ["zero"]
        assert _read(server, "docs@v1") == ["new"]
