from datetime import date
from typing import Optional, Tuple
from unittest.mock import MagicMock

import pytest

from feast.monitoring.monitoring_service import MonitoringService
from feast.types import PrimitiveFeastType


def _store_with_view(dtype: PrimitiveFeastType) -> MagicMock:
    field = MagicMock()
    field.name = "conv_rate"
    field.dtype = dtype
    fv = MagicMock()
    fv.name = "driver_stats"
    fv.features = [field]
    fv.entities = []
    fv.batch_source.timestamp_field = "event_timestamp"

    store = MagicMock()
    store.config.project = "test_project"
    store.registry.get_feature_view.return_value = fv
    offline_store = store._get_provider.return_value.offline_store
    offline_store.compute_monitoring_metrics.return_value = [
        {"feature_name": "conv_rate", "feature_type": "numeric", "row_count": 5}
    ]
    return store


@pytest.mark.parametrize(
    "start_date, end_date, expected",
    [
        (date(2025, 1, 5), date(2025, 1, 20), ("2025-01-05", "2025-01-20")),
        (None, date(2025, 1, 20), ("2025-01-19", "2025-01-20")),
        (date(2025, 1, 5), None, None),
        (None, None, None),
    ],
    ids=["both", "end_only", "start_only", "neither"],
)
def test_compute_transient_reports_the_window_it_read(
    start_date: Optional[date],
    end_date: Optional[date],
    expected: Optional[Tuple[str, str]],
) -> None:
    store = _store_with_view(PrimitiveFeastType.FLOAT64)

    result = MonitoringService(store).compute_transient(
        project="test_project",
        feature_view_name="driver_stats",
        start_date=start_date,
        end_date=end_date,
    )

    offline_store = store._get_provider.return_value.offline_store
    read = offline_store.compute_monitoring_metrics.call_args.kwargs
    window = (
        read["start_date"].date().isoformat(),
        read["end_date"].date().isoformat(),
    )
    if expected is not None:
        assert window == expected
    assert (result["start_date"], result["end_date"]) == window
    assert [(m["start_date"], m["end_date"]) for m in result["metrics"]] == [window]


def test_compute_transient_without_features_reports_the_window_from_end_date() -> None:
    store = _store_with_view(PrimitiveFeastType.UNIX_TIMESTAMP)

    result = MonitoringService(store).compute_transient(
        project="test_project",
        feature_view_name="driver_stats",
        end_date=date(2025, 1, 20),
    )

    assert result["metrics"] == []
    assert (result["start_date"], result["end_date"]) == ("2025-01-19", "2025-01-20")
