from datetime import date
from typing import Any, Dict
from unittest.mock import MagicMock

import pytest

from feast.monitoring.monitoring_service import MonitoringService


def _view_row(
    name: str,
    total_features: int,
    avg_null_rate: float,
    max_null_rate: float,
) -> Dict[str, Any]:
    return {
        "feature_view_name": name,
        "total_features": total_features,
        "avg_null_rate": avg_null_rate,
        "max_null_rate": max_null_rate,
    }


def test_feature_service_metrics_saves_null_rates_over_its_features() -> None:
    trips_projection = MagicMock()
    trips_projection.name = "trips"
    ratings_projection = MagicMock()
    ratings_projection.name = "ratings"
    fs = MagicMock()
    fs.name = "driver_service"
    fs.feature_view_projections = [trips_projection, ratings_projection]

    store = MagicMock()
    store.registry.list_feature_services.return_value = [fs]
    offline_store = store._get_provider.return_value.offline_store
    # trips holds one complete feature and one that is 90% null.
    # ratings holds three complete features: the service average is 0.9 / 5.
    offline_store.query_monitoring_metrics.return_value = [
        _view_row("trips", 2, 0.45, 0.9),
        _view_row("ratings", 3, 0.0, 0.0),
    ]

    MonitoringService(store)._compute_feature_service_metrics(
        project="test_project",
        granularity="daily",
        metric_dates=[date(2025, 3, 26)],
        set_baseline=False,
    )

    saved = offline_store.save_monitoring_metrics.call_args.args[2][0]
    assert saved["avg_null_rate"] == pytest.approx(0.18)
    assert saved["max_null_rate"] == 0.9
