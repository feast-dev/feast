"""End-to-end lambda-merge integration tests for tiling-enabled online views.

These exercise the full path that unit tests cannot: a real distributed compute
engine (Ray / Spark) seeds per-hop IR tiles into the ``batch`` namespace during
``feast materialize`` (collapsed IR + tail hops), a streaming push writes the
``streaming`` namespace, and ``get_online_features`` merges both at request time
with the batch watermark cutoff (the lambda architecture).

Ray runs in-process. Spark 4.x needs Java 17+, so the Spark case skips when a
suitable JVM is not on PATH (it runs in CI where one is provisioned).
"""

from __future__ import annotations

import importlib.util
import re
import subprocess
from datetime import datetime, timedelta, timezone
from typing import Any, Dict

import pandas as pd
import pytest

from feast import BatchFeatureView, Entity, FeatureStore, Field, FileSource
from feast.aggregation import Aggregation
from feast.infra.online_stores.sqlite import SqliteOnlineStoreConfig
from feast.repo_config import RepoConfig
from feast.types import Float64

WINDOW = timedelta(hours=1)
HOP = timedelta(minutes=5)
TS = "event_timestamp"


def _installed(module: str) -> bool:
    return importlib.util.find_spec(module) is not None


def _java_major() -> int:
    """Major version of the JVM on PATH, or 0 if none is usable."""
    try:
        out = subprocess.run(
            ["java", "-version"], capture_output=True, text=True, timeout=30
        ).stderr
    except (OSError, subprocess.SubprocessError):
        return 0
    match = re.search(r'version "(\d+)(?:\.(\d+))?', out)
    if not match:
        return 0
    major = int(match.group(1))
    # Legacy "1.8" scheme -> 8.
    return int(match.group(2)) if major == 1 and match.group(2) else major


_ray_available = _installed("ray")
_spark_available = _installed("pyspark") and _java_major() >= 17


def _build_store(tmp_path, engine_type: str, mode: str):
    now = datetime.now(timezone.utc).replace(microsecond=0)

    # Batch source: events that precede the materialize watermark.
    batch_path = str(tmp_path / "events.parquet")
    pd.DataFrame(
        {
            "driver_id": [1, 1, 2],
            "amount": [10.0, 20.0, 50.0],
            TS: [
                now - timedelta(minutes=40),
                now - timedelta(minutes=35),
                now - timedelta(minutes=30),
            ],
        }
    ).to_parquet(batch_path)

    config = RepoConfig(
        project="tiling_lambda_e2e",
        registry=str(tmp_path / "registry.db"),
        provider="local",
        entity_key_serialization_version=3,
        online_store=SqliteOnlineStoreConfig(path=str(tmp_path / "online.db")),
        batch_engine={"type": engine_type},
    )
    fs = FeatureStore(config=config)

    # Entity name matches the join key, as the compute engines' group-by assumes.
    driver = Entity(name="driver_id", join_keys=["driver_id"])
    source = FileSource(path=batch_path, timestamp_field=TS)
    bfv = BatchFeatureView(
        name="driver_tiled",
        entities=[driver],
        source=source,
        mode=mode,
        aggregations=[
            Aggregation(column="amount", function="sum", time_window=WINDOW),
            Aggregation(column="amount", function="count", time_window=WINDOW),
            Aggregation(column="amount", function="avg", time_window=WINDOW),
        ],
        schema=[
            Field(name="sum_amount_3600s", dtype=Float64),
            Field(name="count_amount_3600s", dtype=Float64),
            Field(name="avg_amount_3600s", dtype=Float64),
        ],
        online=True,
        enable_tiling=True,
        tiling_hop_size=HOP,
    )
    fs.apply([driver, bfv])
    return fs, now


def _lambda_merge_scenario(tmp_path, engine_type: str, mode: str) -> Dict[str, Any]:
    fs, now = _build_store(tmp_path, engine_type, mode)

    # Batch materialize seeds the `batch` namespace (watermark = end_time).
    fs.materialize(
        start_date=now - timedelta(hours=2),
        end_date=now - timedelta(minutes=20),
    )

    # Streaming push after the watermark lands in the `streaming` namespace.
    fs.write_to_online_store(
        "driver_tiled",
        pd.DataFrame(
            {"driver_id": [1], "amount": [7.0], TS: [now - timedelta(minutes=5)]}
        ),
    )

    return fs.get_online_features(
        features=[
            "driver_tiled:sum_amount_3600s",
            "driver_tiled:count_amount_3600s",
            "driver_tiled:avg_amount_3600s",
        ],
        entity_rows=[{"driver_id": 1}, {"driver_id": 2}],
    ).to_dict()


def _assert_lambda_merge(resp: Dict[str, Any]) -> None:
    order = {driver: i for i, driver in enumerate(resp["driver_id"])}
    d1, d2 = order[1], order[2]
    # Driver 1: batch 10 + 20, plus the streaming 7 on top of the watermark.
    assert resp["sum_amount_3600s"][d1] == pytest.approx(37.0)
    assert resp["count_amount_3600s"][d1] == pytest.approx(3.0)
    assert resp["avg_amount_3600s"][d1] == pytest.approx(37.0 / 3.0)
    # Driver 2: batch only (no streaming push).
    assert resp["sum_amount_3600s"][d2] == pytest.approx(50.0)
    assert resp["count_amount_3600s"][d2] == pytest.approx(1.0)
    assert resp["avg_amount_3600s"][d2] == pytest.approx(50.0)


@pytest.mark.integration
@pytest.mark.skipif(not _ray_available, reason="ray is not installed")
def test_ray_batch_stream_lambda_merge(tmp_path):
    _assert_lambda_merge(_lambda_merge_scenario(tmp_path, "ray.engine", "ray"))


def _build_incremental_store(tmp_path, engine_type: str):
    now = datetime.now(timezone.utc).replace(microsecond=0)

    # Two events in adjacent intervals, both inside the 1h serving window.
    batch_path = str(tmp_path / "events.parquet")
    pd.DataFrame(
        {
            "driver_id": [1, 1],
            "amount": [2.0, 3.0],
            TS: [now - timedelta(minutes=50), now - timedelta(minutes=30)],
        }
    ).to_parquet(batch_path)

    config = RepoConfig(
        project="tiling_incremental_e2e",
        registry=str(tmp_path / "registry.db"),
        provider="local",
        entity_key_serialization_version=3,
        online_store=SqliteOnlineStoreConfig(path=str(tmp_path / "online.db")),
        batch_engine={"type": engine_type},
    )
    fs = FeatureStore(config=config)

    driver = Entity(name="driver_id", join_keys=["driver_id"])
    source = FileSource(path=batch_path, timestamp_field=TS)
    bfv = BatchFeatureView(
        name="driver_tiled",
        entities=[driver],
        source=source,
        mode="ray",
        ttl=timedelta(days=7),
        aggregations=[
            Aggregation(column="amount", function="sum", time_window=WINDOW),
            Aggregation(column="amount", function="count", time_window=WINDOW),
        ],
        schema=[
            Field(name="sum_amount_3600s", dtype=Float64),
            Field(name="count_amount_3600s", dtype=Float64),
        ],
        online=True,
        enable_tiling=True,
        tiling_hop_size=HOP,
    )
    fs.apply([driver, bfv])
    return fs, now


@pytest.mark.integration
@pytest.mark.skipif(not _ray_available, reason="ray is not installed")
def test_ray_consecutive_incremental_keeps_earlier_interval(tmp_path):
    # Two consecutive incremental materializations land events in adjacent
    # intervals that both sit inside the 1h window. The second run reads only
    # the delta since the first end, so retiring prior generations would drop
    # the earlier interval and serve 3 instead of 5. Each tiled materialize
    # seeds the complete active window, so the latest generation carries both.
    fs, now = _build_incremental_store(tmp_path, "ray.engine")

    # First run covers the earlier event (2); second covers the later one (3).
    fs.materialize_incremental(end_date=now - timedelta(minutes=40))
    fs.materialize_incremental(end_date=now - timedelta(minutes=20))

    resp = fs.get_online_features(
        features=[
            "driver_tiled:sum_amount_3600s",
            "driver_tiled:count_amount_3600s",
        ],
        entity_rows=[{"driver_id": 1}],
    ).to_dict()

    assert resp["sum_amount_3600s"][0] == pytest.approx(5.0)
    assert resp["count_amount_3600s"][0] == pytest.approx(2.0)


@pytest.mark.integration
@pytest.mark.skipif(
    not _spark_available, reason="pyspark with Java 17+ is not available"
)
def test_spark_batch_stream_lambda_merge(tmp_path):
    _assert_lambda_merge(_lambda_merge_scenario(tmp_path, "spark.engine", "spark"))
