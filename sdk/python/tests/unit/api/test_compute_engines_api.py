from unittest.mock import MagicMock, patch

from fastapi import FastAPI
from fastapi.testclient import TestClient

from feast.api.registry.rest.compute_engines import get_compute_engine_router


def test_compute_engine_endpoint_returns_feature_view_state() -> None:
    grpc_handler = MagicMock()
    responses = {
        grpc_handler.ListFeatureViews: {
            "featureViews": [
                {"spec": {"name": "driver_stats"}, "meta": {"state": "MATERIALIZING"}},
                {"spec": {"name": "legacy_view"}, "meta": {}},
            ]
        },
        grpc_handler.ListStreamFeatureViews: {"streamFeatureViews": []},
    }
    app = FastAPI()
    app.include_router(get_compute_engine_router(grpc_handler))

    with patch(
        "feast.api.registry.rest.compute_engines.grpc_call",
        side_effect=lambda method, _req: responses[method],
    ):
        response = TestClient(app).get("/compute_engines?project=test")

    assert response.status_code == 200
    states = {fv["name"]: fv["state"] for fv in response.json()["featureViews"]}
    assert states == {"driver_stats": "MATERIALIZING", "legacy_view": None}


def _intervals(n: int) -> list:
    return [
        {
            "startTime": f"2025-01-{i + 1:02d}T00:00:00Z",
            "endTime": f"2025-01-{i + 2:02d}T00:00:00Z",
        }
        for i in range(n)
    ]


def _router_with(feature_views: list):
    grpc_handler = MagicMock()
    responses = {
        grpc_handler.ListFeatureViews: {"featureViews": feature_views},
        grpc_handler.ListStreamFeatureViews: {"streamFeatureViews": []},
    }
    app = FastAPI()
    app.include_router(get_compute_engine_router(grpc_handler))
    return app, responses


def _any_fv(name, intervals=0, state=None, kind="featureView"):
    """Build an AnyFeatureView dict as ListAllFeatureViews returns it."""
    meta: dict = {"materializationIntervals": _intervals(intervals)}
    if state:
        meta["state"] = state
    return {kind: {"spec": {"name": name}, "meta": meta}}


def _router_with_all(any_feature_views: list):
    """Router whose /materialization_jobs source (ListAllFeatureViews) returns
    the given AnyFeatureView entries."""
    grpc_handler = MagicMock()
    responses = {
        grpc_handler.ListAllFeatureViews: {"featureViews": any_feature_views},
    }
    app = FastAPI()
    app.include_router(get_compute_engine_router(grpc_handler))
    return app, responses


def test_compute_engines_returns_interval_count_not_full_list() -> None:
    app, responses = _router_with(
        [
            {
                "spec": {"name": "driver_stats"},
                "meta": {"materializationIntervals": _intervals(5)},
            }
        ]
    )
    with patch(
        "feast.api.registry.rest.compute_engines.grpc_call",
        side_effect=lambda method, _req: responses[method],
    ):
        response = TestClient(app).get("/compute_engines?project=test")

    assert response.status_code == 200
    fv = response.json()["featureViews"][0]
    # The large interval list is not shipped; only its count is.
    assert "materializationIntervals" not in fv
    assert fv["materializationIntervalCount"] == 5


def test_materialization_jobs_counts_and_running_first() -> None:
    app, responses = _router_with_all(
        [_any_fv("driver_stats", intervals=2, state="MATERIALIZING")]
    )
    with patch(
        "feast.api.registry.rest.compute_engines.grpc_call",
        side_effect=lambda method, _req: responses[method],
    ):
        response = TestClient(app).get(
            "/materialization_jobs?project=test&page=1&limit=50"
        )

    assert response.status_code == 200
    body = response.json()
    assert body["counts"] == {"SUCCEEDED": 2, "RUNNING": 1, "ERROR": 0, "WAITING": 0}
    assert body["pagination"]["total"] == 3
    # The in-progress run is listed first.
    assert body["jobs"][0]["id"] == "driver_stats-running"
    assert body["jobs"][0]["status"] == "RUNNING"


def test_materialization_jobs_pagination() -> None:
    app, responses = _router_with_all([_any_fv("driver_stats", intervals=5)])
    with patch(
        "feast.api.registry.rest.compute_engines.grpc_call",
        side_effect=lambda method, _req: responses[method],
    ):
        response = TestClient(app).get(
            "/materialization_jobs?project=test&page=2&limit=2"
        )

    assert response.status_code == 200
    body = response.json()
    assert len(body["jobs"]) == 2
    assert body["pagination"] == {"page": 2, "limit": 2, "total": 5}


def test_materialization_jobs_includes_stream_feature_views() -> None:
    # ListAllFeatureViews returns batch and stream views together, each wrapped
    # in its AnyFeatureView oneof field.
    app, responses = _router_with_all(
        [
            _any_fv("batch_fv", intervals=1),
            _any_fv(
                "stream_fv",
                intervals=2,
                state="MATERIALIZING",
                kind="streamFeatureView",
            ),
        ]
    )
    with patch(
        "feast.api.registry.rest.compute_engines.grpc_call",
        side_effect=lambda method, _req: responses[method],
    ):
        response = TestClient(app).get(
            "/materialization_jobs?project=test&page=1&limit=50"
        )

    assert response.status_code == 200
    body = response.json()
    feature_views = {job["featureView"] for job in body["jobs"]}
    assert "batch_fv" in feature_views
    assert "stream_fv" in feature_views
    # stream_fv: 2 saved + 1 running; batch_fv: 1 saved.
    assert body["counts"] == {"SUCCEEDED": 3, "RUNNING": 1, "ERROR": 0, "WAITING": 0}
    assert any(
        job["id"] == "stream_fv-running" and job["status"] == "RUNNING"
        for job in body["jobs"]
    )
