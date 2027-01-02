"""Helpers shared by the Ray Delta Lake unit and component tests."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import TYPE_CHECKING, List

import pyarrow as pa

from feast import FileSource
from feast.data_format import DeltaFormat
from feast.repo_config import RepoConfig

if TYPE_CHECKING:
    from feast.infra.offline_stores.contrib.ray_offline_store.ray import RayOfflineStore

BASE_TS = datetime(2024, 1, 1, tzinfo=timezone.utc)


def stats_table(values: List[int], hours: List[int]) -> pa.Table:
    """One row per driver (1, 2) with the given ``value`` and timestamps."""
    return pa.table(
        {
            "driver_id": pa.array([1, 2][: len(values)], type=pa.int64()),
            "value": pa.array(values, type=pa.int64()),
            "event_timestamp": pa.array(
                [BASE_TS + timedelta(hours=hour) for hour in hours],
                type=pa.timestamp("us", tz="UTC"),
            ),
        }
    )


def delta_source(path: Path, name: str = "driver_delta") -> FileSource:
    return FileSource(
        name=name,
        path=str(path),
        timestamp_field="event_timestamp",
        file_format=DeltaFormat(),
    )


def delta_repo_config(tmp: Path) -> RepoConfig:
    config = RepoConfig(
        registry=str(tmp / "registry.db"),
        project="ray_delta",
        provider="local",
        offline_store={
            "type": "ray",
            "storage_path": str(tmp / "storage"),
            # Reserve capacity for the proxy, shuffle and scan tasks.
            "ray_conf": {"num_cpus": 3, "num_gpus": 0, "include_dashboard": False},
        },
    )

    config.repo_path = tmp
    return config


def ray_store() -> RayOfflineStore:
    from feast.infra.offline_stores.contrib.ray_offline_store.ray import (
        RayOfflineStore,
    )

    return RayOfflineStore()
