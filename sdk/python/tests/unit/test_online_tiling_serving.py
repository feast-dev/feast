"""End-to-end: get_online_features serves a tiling-enabled stream feature view
by merging stored tiles at request time.

Events are placed in completed hops fully inside the window, so the served
window value must equal a plain aggregation over every event -- an independent
oracle for the request-time tile merge wired into the online read path.
"""

from datetime import datetime, timedelta, timezone

import pandas as pd
import pytest

from feast import Entity, FeatureStore, Field, FileSource
from feast.aggregation import Aggregation
from feast.aggregation.tiling import FeastOnlineTileStore, write_online_tiles
from feast.data_format import AvroFormat
from feast.data_source import KafkaSource
from feast.infra.online_stores.sqlite import (
    SqliteOnlineStore,
    SqliteOnlineStoreConfig,
)
from feast.repo_config import RepoConfig
from feast.stream_feature_view import StreamFeatureView
from feast.types import Float64

WINDOW = timedelta(hours=1)
HOP = timedelta(minutes=15)
TS = "event_timestamp"


def _build_store(tmp_path):
    config = RepoConfig(
        project="tiling_serving",
        registry=str(tmp_path / "registry.db"),
        provider="local",
        entity_key_serialization_version=3,
        online_store=SqliteOnlineStoreConfig(path=str(tmp_path / "online.db")),
    )
    fs = FeatureStore(config=config)

    # apply() infers the batch source's columns from a real file.
    batch_path = str(tmp_path / "events.parquet")
    pd.DataFrame(
        {
            "driver_id": [1],
            "amount": [0.0],
            TS: [datetime.now(timezone.utc)],
        }
    ).to_parquet(batch_path)

    driver = Entity(name="driver", join_keys=["driver_id"])
    stream_source = KafkaSource(
        name="events",
        timestamp_field=TS,
        kafka_bootstrap_servers="",
        message_format=AvroFormat(""),
        topic="topic",
        batch_source=FileSource(path=batch_path, timestamp_field=TS),
    )
    sfv = StreamFeatureView(
        name="driver_tiled",
        entities=[driver],
        ttl=timedelta(days=3650),
        online=True,
        schema=[
            Field(name="sum_amount_3600s", dtype=Float64),
            Field(name="avg_amount_3600s", dtype=Float64),
        ],
        aggregations=[
            Aggregation(column="amount", function="sum", time_window=WINDOW),
            Aggregation(column="amount", function="avg", time_window=WINDOW),
        ],
        timestamp_field=TS,
        enable_tiling=True,
        tiling_hop_size=HOP,
        source=stream_source,
    )
    fs.apply([driver, sfv])
    return fs, sfv


def _events(now):
    # All events sit in completed hops fully inside the 1h window.
    by_driver = {
        1: [(50, 10.0), (40, 20.0), (30, 5.0), (20, 8.0)],
        2: [(45, 100.0), (25, 7.0), (22, 3.0)],
    }
    rows = [
        {"driver_id": driver, "amount": value, TS: now - timedelta(minutes=minute)}
        for driver, points in by_driver.items()
        for minute, value in points
    ]
    return pd.DataFrame(rows)


def test_get_online_features_serves_tiled_window(tmp_path):
    fs, sfv = _build_store(tmp_path)
    now = datetime.now(timezone.utc)
    events = _events(now)

    aggs = sfv.aggregations
    tile_store = FeastOnlineTileStore(SqliteOnlineStore(), fs.config, sfv, hop_size=HOP)
    write_online_tiles(
        tile_store, "unused", events, aggs, ["driver_id"], TS, WINDOW, HOP
    )

    response = fs.get_online_features(
        features=["driver_tiled:sum_amount_3600s", "driver_tiled:avg_amount_3600s"],
        entity_rows=[{"driver_id": 1}, {"driver_id": 2}],
    ).to_dict()

    assert response["driver_id"] == [1, 2]

    expected_sum = events.groupby("driver_id")["amount"].sum()
    expected_avg = events.groupby("driver_id")["amount"].mean()

    for i, driver in enumerate(response["driver_id"]):
        assert response["sum_amount_3600s"][i] == pytest.approx(
            float(expected_sum[driver])
        )
        assert response["avg_amount_3600s"][i] == pytest.approx(
            float(expected_avg[driver])
        )


def test_get_online_features_unknown_entity_is_null(tmp_path):
    fs, sfv = _build_store(tmp_path)
    now = datetime.now(timezone.utc)
    tile_store = FeastOnlineTileStore(SqliteOnlineStore(), fs.config, sfv, hop_size=HOP)
    write_online_tiles(
        tile_store,
        "unused",
        _events(now),
        sfv.aggregations,
        ["driver_id"],
        TS,
        WINDOW,
        HOP,
    )

    response = fs.get_online_features(
        features=["driver_tiled:sum_amount_3600s"],
        entity_rows=[{"driver_id": 999}],
    ).to_dict()

    assert response["sum_amount_3600s"] == [None]


def test_write_to_online_store_produces_tiles(tmp_path):
    # Full loop with no manual tile writing: write_to_online_store tiles the
    # raw events, and get_online_features serves the merged window.
    fs, sfv = _build_store(tmp_path)
    now = datetime.now(timezone.utc)
    events = _events(now)

    fs.write_to_online_store(sfv.name, events, transform_on_write=False)

    response = fs.get_online_features(
        features=["driver_tiled:sum_amount_3600s", "driver_tiled:avg_amount_3600s"],
        entity_rows=[{"driver_id": 1}, {"driver_id": 2}],
    ).to_dict()

    assert response["driver_id"] == [1, 2]
    expected_sum = events.groupby("driver_id")["amount"].sum()
    expected_avg = events.groupby("driver_id")["amount"].mean()
    for i, driver in enumerate(response["driver_id"]):
        assert response["sum_amount_3600s"][i] == pytest.approx(
            float(expected_sum[driver])
        )
        assert response["avg_amount_3600s"][i] == pytest.approx(
            float(expected_avg[driver])
        )
