"""Registry tools run against a real REST registry server.

``test_tool_matrix.py`` pins the request each tool builds, but against a
fake backend. These tests send the tool's request to the actual
``RestRegistryServer`` app (in process, over ``httpx.ASGITransport``) so a
query param the server does not read shows up as a wrong result.
"""

from __future__ import annotations

import json
import os

import httpx
import pytest

pytest.importorskip("fastmcp", reason="feast[mcp-server] extra not installed")

from fastmcp import Client, FastMCP  # noqa: E402

from feast import Entity  # noqa: E402
from feast.api.registry.rest.rest_registry_server import (  # noqa: E402
    RestRegistryServer,
)
from feast.feature_store import FeatureStore  # noqa: E402
from feast.mcp.client import FeastClient  # noqa: E402
from feast.mcp.registry import create_registry_mcp  # noqa: E402
from feast.repo_config import RepoConfig  # noqa: E402


@pytest.fixture
def registry_mcp(tmp_path, monkeypatch):
    store = FeatureStore(
        config=RepoConfig(
            project="project_a",
            provider="local",
            registry=os.path.join(tmp_path, "registry.db"),
            online_store={
                "type": "sqlite",
                "path": os.path.join(tmp_path, "online.db"),
            },
            entity_key_serialization_version=3,
        )
    )
    for project in ("project_a", "project_b"):
        store.registry.apply_entity(
            Entity(name=f"driver_{project}", join_keys=["driver_id"]), project
        )
    store.registry.commit()
    app = RestRegistryServer(store).app

    class _ASGIClient(httpx.AsyncClient):
        def __init__(self, **kwargs):
            kwargs.pop("verify", None)
            super().__init__(transport=httpx.ASGITransport(app=app), **kwargs)

    monkeypatch.setattr("feast.mcp.client.httpx.AsyncClient", _ASGIClient)

    root = FastMCP("feast-test")
    root.mount(
        create_registry_mcp(FeastClient("http://registry.invalid")),
        namespace="registry",
    )
    return root


def _payload(result):
    if result.structured_content is not None:
        return result.structured_content
    return json.loads(result.content[0].text)


async def test_search_registry_project_scopes_the_search(registry_mcp):
    async with Client(registry_mcp) as client:
        result = await client.call_tool(
            "registry_search_registry",
            {"query": "driver", "project": "project_a"},
        )
    body = _payload(result)

    assert body["projects_searched"] == ["project_a"]
    assert {r["project"] for r in body["results"]} == {"project_a"}
    assert [r["name"] for r in body["results"]] == ["driver_project_a"]


async def test_search_registry_without_project_searches_all(registry_mcp):
    async with Client(registry_mcp) as client:
        result = await client.call_tool("registry_search_registry", {"query": "driver"})
    body = _payload(result)

    assert {r["project"] for r in body["results"]} == {"project_a", "project_b"}
