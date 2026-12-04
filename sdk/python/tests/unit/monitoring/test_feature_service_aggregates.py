from __future__ import annotations

from datetime import date, datetime, timezone
from typing import Any, Dict, Optional
from unittest.mock import MagicMock

import pytest

from feast.monitoring.monitoring_service import MonitoringService
from feast.monitoring.monitoring_utils import build_service_aggregate
from feast.types import PrimitiveFeastType


def _view_row(
    name: str,
    total_features: int,
    avg_null_rate: Optional[float],
    max_null_rate: Optional[float],
) -> Dict[str, Any]:
    return {
        "feature_view_name": name,
        "total_features": total_features,
        "avg_null_rate": avg_null_rate,
        "max_null_rate": max_null_rate,
    }


def test_compute_metrics_saves_service_null_rates_over_its_features():
    field = MagicMock()
    field.name = "tip"
    field.dtype = PrimitiveFeastType.FLOAT64
    fv = MagicMock()
    fv.name = "trips"
    fv.features = [field]
    fv.entities = []
    fv.batch_source.timestamp_field = "event_timestamp"
    fv.batch_source.created_timestamp_column = ""

    trips_projection = MagicMock()
    trips_projection.name = "trips"
    ratings_projection = MagicMock()
    ratings_projection.name = "ratings"
    fs = MagicMock()
    fs.name = "driver_service"
    fs.feature_view_projections = [trips_projection, ratings_projection]

    store = MagicMock()
    store.config.project = "test_project"
    store.registry.list_feature_views.return_value = [fv]
    store.registry.list_feature_services.return_value = [fs]

    provider = store._get_provider.return_value
    provider.offline_store.get_monitoring_max_timestamp.return_value = datetime(
        2025, 3, 26, 12, tzinfo=timezone.utc
    )
    provider.offline_store.compute_monitoring_metrics.return_value = [
        {
            "feature_name": "tip",
            "feature_type": "numeric",
            "row_count": 10,
            "null_count": 9,
            "null_rate": 0.9,
            "mean": 2.0,
            "stddev": None,
            "min_val": 2.0,
            "max_val": 2.0,
            "p50": 2.0,
            "p75": 2.0,
            "p90": 2.0,
            "p95": 2.0,
            "p99": 2.0,
            "histogram": None,
        },
    ]
    # trips holds a feature without nulls and one that is 90% null, ratings
    # holds three features without nulls. The last view is not in the service.
    provider.offline_store.query_monitoring_metrics.return_value = [
        _view_row("trips", 2, 0.45, 0.9),
        _view_row("ratings", 3, 0.0, 0.0),
        _view_row("unrelated", 1, 1.0, 1.0),
    ]

    result = MonitoringService(store).compute_metrics(
        project="test_project",
        start_date=date(2025, 3, 26),
        end_date=date(2025, 3, 26),
    )
    assert result["computed_feature_services"] == 1

    (saved,) = [
        call.args[2][0]
        for call in provider.offline_store.save_monitoring_metrics.call_args_list
        if call.args[1] == "feature_service"
    ]
    assert saved["feature_service_name"] == "driver_service"
    assert saved["total_feature_views"] == 2
    assert saved["total_features"] == 5
    assert saved["avg_null_rate"] == pytest.approx(0.18)
    assert saved["max_null_rate"] == 0.9


def test_service_aggregate_without_null_rates_is_zero():
    aggregate = build_service_aggregate([_view_row("trips", 2, None, None)])

    assert aggregate == {
        "total_feature_views": 1,
        "total_features": 2,
        "avg_null_rate": 0.0,
        "max_null_rate": 0.0,
    }
