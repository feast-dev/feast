"""End-to-end: get_online_features serves a tiling-enabled stream feature view
by merging stored tiles at request time.

Events are placed in completed hops fully inside the window, so the served
window value must equal a plain aggregation over every event -- an independent
oracle for the request-time tile merge wired into the online read path.
"""

import threading
import time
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


def test_separate_pushes_into_same_hop_accumulate(tmp_path):
    # Regression: two disjoint pushes that land events in the SAME hop must
    # accumulate (10 then 7 serves 17), not have the later push replace the
    # earlier one. The public push API does not require callers to retain the
    # full event set, so the tile write must merge with what is already stored.
    fs, sfv = _build_store(tmp_path)
    now = datetime.now(timezone.utc)
    ts = now - timedelta(minutes=30)  # a completed hop inside the 1h window

    fs.write_to_online_store(
        sfv.name,
        pd.DataFrame([{"driver_id": 1, "amount": 10.0, TS: ts}]),
        transform_on_write=False,
    )
    fs.write_to_online_store(
        sfv.name,
        pd.DataFrame([{"driver_id": 1, "amount": 7.0, TS: ts}]),
        transform_on_write=False,
    )

    response = fs.get_online_features(
        features=["driver_tiled:sum_amount_3600s", "driver_tiled:avg_amount_3600s"],
        entity_rows=[{"driver_id": 1}],
    ).to_dict()

    assert response["sum_amount_3600s"][0] == pytest.approx(17.0)
    assert response["avg_amount_3600s"][0] == pytest.approx(8.5)


def test_materialized_tiling_view_is_readable(tmp_path):
    # Regression: a tiling-enabled view populated by materialize() stores
    # finalized window values under the ordinary entity key (no hop tiles).
    # get_online_features must still return them, falling back to a normal read
    # when the tile path has nothing for the entity (not NOT_FOUND).
    from feast.protos.feast.types.EntityKey_pb2 import EntityKey as EntityKeyProto
    from feast.type_map import python_values_to_proto_values

    fs, sfv = _build_store(tmp_path)
    now = datetime.now(timezone.utc)

    entity_key = EntityKeyProto(
        join_keys=["driver_id"],
        entity_values=[python_values_to_proto_values([1])[0]],
    )
    values = {
        "sum_amount_3600s": python_values_to_proto_values([42.0])[0],
        "avg_amount_3600s": python_values_to_proto_values([21.0])[0],
    }
    SqliteOnlineStore().online_write_batch(
        fs.config, sfv, [(entity_key, values, now, None)], None
    )

    response = fs.get_online_features(
        features=["driver_tiled:sum_amount_3600s", "driver_tiled:avg_amount_3600s"],
        entity_rows=[{"driver_id": 1}],
    ).to_dict()

    assert response["sum_amount_3600s"][0] == pytest.approx(42.0)
    assert response["avg_amount_3600s"][0] == pytest.approx(21.0)


def test_concurrent_public_writes_into_same_hop_serialize(tmp_path, monkeypatch):
    # Regression for the per-adapter lock gap: two concurrent
    # write_to_online_store calls land disjoint events (10 and 7) in the SAME
    # hop. Each call builds its OWN FeastOnlineTileStore adapter, so the lock
    # must be shared across adapters (keyed on project+view) or the two
    # read-combine-writes run concurrently and one overwrites the other. The
    # instrumentation parks the first writer inside its critical section while
    # the second is in flight, then asserts at most one writer was ever inside
    # it and the hop accumulated to 17.
    from feast.aggregation.tiling.tile_store import FeastOnlineTileStore

    fs, sfv = _build_store(tmp_path)
    now = datetime.now(timezone.utc)
    ts = now - timedelta(minutes=30)  # a completed hop inside the 1h window

    real_read = FeastOnlineTileStore.read_existing_tiles
    real_write = FeastOnlineTileStore.write_tiles
    state_lock = threading.Lock()
    inside = {"n": 0, "max": 0}
    first_in = threading.Event()
    release_first = threading.Event()
    first_seen = {"v": False}

    def patched_read(self, table, group_by_keys, tiles):
        with state_lock:
            is_first = not first_seen["v"]
            first_seen["v"] = True
            inside["n"] += 1
            inside["max"] = max(inside["max"], inside["n"])
        if is_first:
            first_in.set()
            release_first.wait(timeout=5)
        return real_read(self, table, group_by_keys, tiles)

    def patched_write(self, table, group_by_keys, tiles):
        try:
            return real_write(self, table, group_by_keys, tiles)
        finally:
            with state_lock:
                inside["n"] -= 1

    monkeypatch.setattr(FeastOnlineTileStore, "read_existing_tiles", patched_read)
    monkeypatch.setattr(FeastOnlineTileStore, "write_tiles", patched_write)

    def push(amount):
        fs.write_to_online_store(
            sfv.name,
            pd.DataFrame([{"driver_id": 1, "amount": amount, TS: ts}]),
            transform_on_write=False,
        )

    thread_a = threading.Thread(target=push, args=(10.0,))
    thread_b = threading.Thread(target=push, args=(7.0,))
    thread_a.start()
    assert first_in.wait(timeout=5)  # A is inside its section (distinct adapter)
    thread_b.start()  # B builds its own adapter; shared lock must make it wait
    time.sleep(0.1)  # widen the window an unshared lock would let B overlap in
    release_first.set()
    thread_a.join(timeout=20)
    thread_b.join(timeout=20)
    assert not thread_a.is_alive() and not thread_b.is_alive()

    assert inside["max"] == 1
    response = fs.get_online_features(
        features=["driver_tiled:sum_amount_3600s"],
        entity_rows=[{"driver_id": 1}],
    ).to_dict()
    assert response["sum_amount_3600s"][0] == pytest.approx(17.0)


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
