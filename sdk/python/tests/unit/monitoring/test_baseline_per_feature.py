"""Baselines of a view whose features are computed at different times."""

from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from feast import FeatureView, Field, FileSource
from feast.infra.offline_stores.duckdb import (
    DuckDBOfflineStore,
    DuckDBOfflineStoreConfig,
)
from feast.monitoring.monitoring_service import MonitoringService
from feast.repo_config import RepoConfig
from feast.types import Float64

PROJECT = "test_project"
JANUARY = datetime(2025, 1, 1, tzinfo=timezone.utc)
FEBRUARY = datetime(2025, 2, 1, tzinfo=timezone.utc)


class _Repo:
    """A driver_stats view over a Parquet file, monitored with DuckDB."""

    def __init__(self, path):
        self.file = str(path / "driver_stats.parquet")
        self.store = MagicMock()
        self.store.config = RepoConfig(
            project=PROJECT,
            registry=str(path / "registry.db"),
            provider="local",
            offline_store=DuckDBOfflineStoreConfig(),
            repo_path=path,
            entity_key_serialization_version=3,
        )
        self.store._get_provider.return_value.offline_store = DuckDBOfflineStore
        self.store.registry.list_entities.return_value = []
        self.store.registry.list_feature_services.return_value = []
        self.service = MonitoringService(self.store)
        self.rows = pd.DataFrame()

    def add_month(self, start, **values):
        days = [start + timedelta(days=i) for i in range(28)]
        month = pd.DataFrame({"event_timestamp": days, **values})
        self.rows = pd.concat([self.rows, month], ignore_index=True)
        self.rows.to_parquet(self.file)

    def apply(self, *features):
        view = FeatureView(
            name="driver_stats",
            entities=[],
            schema=[Field(name=f, dtype=Float64) for f in features],
            source=FileSource(path=self.file, timestamp_field="event_timestamp"),
        )
        self.store.registry.list_feature_views.return_value = [view]
        self.store.registry.get_feature_view.return_value = view

    def baselines(self):
        found = self.service.get_baseline(PROJECT, feature_view_name="driver_stats")
        assert len({m["feature_name"] for m in found}) == len(found)
        return {m["feature_name"]: m["mean"] for m in found}


@pytest.fixture
def repo(tmp_path):
    """Two features have their baseline from January; trips is added in February."""
    repo = _Repo(tmp_path)
    repo.add_month(JANUARY, conv_rate=10.0, acc_rate=5.0, trips=1.0)
    repo.apply("conv_rate", "acc_rate")
    repo.service.compute_baseline(PROJECT)
    assert repo.baselines() == {"conv_rate": 10.0, "acc_rate": 5.0}

    repo.add_month(FEBRUARY, conv_rate=20.0, acc_rate=5.0, trips=3.0)
    repo.apply("conv_rate", "acc_rate", "trips")
    return repo


def test_adding_a_feature_keeps_the_baselines_of_the_others(repo):
    repo.service.compute_baseline(PROJECT)
    expected = {"conv_rate": 10.0, "acc_rate": 5.0, "trips": 2.0}
    assert repo.baselines() == expected

    for _ in range(2):
        repo.service.auto_compute(PROJECT)
        assert repo.baselines() == expected


def test_a_monitor_run_adds_only_the_missing_baseline(repo):
    result = repo.service.auto_compute(PROJECT)
    assert result["baseline_features"] == 1
    assert repo.baselines() == {"conv_rate": 10.0, "acc_rate": 5.0, "trips": 2.0}


def test_a_manual_baseline_replaces_only_the_features_it_names(repo):
    repo.service.compute_metrics(
        PROJECT,
        feature_view_name="driver_stats",
        feature_names=["conv_rate"],
        start_date=FEBRUARY.date(),
        end_date=FEBRUARY.date() + timedelta(days=27),
        set_baseline=True,
    )
    assert repo.baselines() == {"conv_rate": 20.0, "acc_rate": 5.0}


def test_a_baseline_for_every_feature_is_cleared_in_one_call(repo):
    clear = MagicMock(wraps=DuckDBOfflineStore.clear_monitoring_baseline)
    with patch.object(DuckDBOfflineStore, "clear_monitoring_baseline", clear):
        repo.service.compute_metrics(
            PROJECT,
            start_date=FEBRUARY.date(),
            end_date=FEBRUARY.date() + timedelta(days=27),
            set_baseline=True,
        )
    assert [c.kwargs["feature_name"] for c in clear.call_args_list] == [None]
    assert repo.baselines() == {"conv_rate": 20.0, "acc_rate": 5.0, "trips": 3.0}
