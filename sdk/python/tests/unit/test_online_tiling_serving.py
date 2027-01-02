"""End-to-end: get_online_features serves a tiling-enabled stream feature view
by merging stored tiles at request time.

Events are placed in completed hops fully inside the window, so the served
window value must equal a plain aggregation over every event -- an independent
oracle for the request-time tile merge wired into the online read path.
"""

import asyncio
import threading
import time
from datetime import datetime, timedelta, timezone

import pandas as pd
import pytest

from feast import BatchFeatureView, Entity, FeatureStore, Field, FileSource
from feast.aggregation import Aggregation
from feast.aggregation.tiling import FeastOnlineTileStore, write_online_tiles
from feast.aggregation.tiling.metadata import BATCH_NAMESPACE, STREAMING_NAMESPACE
from feast.aggregation.tiling.producer import seed_batch_tiles_for_feature_view
from feast.aggregation.tiling.tile_store import read_online_window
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


class _AsyncSqlite(SqliteOnlineStore):
    """SqliteOnlineStore with an async read that delegates to the sync one.

    Sqlite is sync-only, so this stand-in lets the async serving path be
    exercised end-to-end on the local store.
    """

    async def online_read_async(
        self, config, table, entity_keys, requested_features=None
    ):
        return self.online_read(config, table, entity_keys, requested_features)


class _BatchingAsyncSqlite(_AsyncSqlite):
    """Stand-in for a store that overrides async batching (e.g. Redis HMGET).

    Backends like Redis override ``_read_features_per_fv_async`` to batch reads
    against ordinary entity keys. Such an override must never be handed a tiled
    view, whose values live under entity-and-hop tile keys -- otherwise it reads
    the ordinary key and returns missing/stale values. This records the views it
    is handed and refuses any tiled one, so the serving test fails loudly if a
    tiled view leaks past the central routing.
    """

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.batched_view_names: list = []

    async def _read_features_per_fv_async(
        self,
        config,
        grouped_refs,
        join_key_values,
        entity_name_to_join_key_map,
        online_features_response,
        full_feature_names,
        include_feature_view_version_metadata,
    ) -> None:
        from feast.aggregation.tiling.serving import is_tiled_feature_view

        for table, _ in grouped_refs:
            self.batched_view_names.append(table.name)
            if is_tiled_feature_view(table):
                raise AssertionError(
                    f"tiled view {table.name} reached backend-specific batching; "
                    "it should be routed to the base tile path"
                )
        return await super()._read_features_per_fv_async(
            config,
            grouped_refs,
            join_key_values,
            entity_name_to_join_key_map,
            online_features_response,
            full_feature_names,
            include_feature_view_version_metadata,
        )


class _RequestedFieldsAsyncSqlite(_AsyncSqlite):
    """Stand-in for a store that returns only the named fields (e.g. Redis).

    Redis fetches the hashed fields it is asked for and, when
    ``requested_features`` is ``None``, falls back to the view's *declared*
    features. Tiles are stored under intermediate IR fields (``_tail_*`` and
    holistic components), which are not declared features -- so a tile read that
    fails to name those IR fields comes back empty here, exactly as it would on
    Redis. This records what each read asked for so the regression is visible.
    """

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.requested_per_read: list = []

    def _filter(self, table, requested_features, rows):
        effective = set(
            requested_features
            if requested_features
            else [f.name for f in table.features]
        )
        filtered = []
        for ts, values in rows:
            if not values:
                filtered.append((ts, values))
                continue
            kept = {name: v for name, v in values.items() if name in effective}
            filtered.append((ts, kept) if kept else (None, None))
        return filtered

    def online_read(self, config, table, entity_keys, requested_features=None):
        self.requested_per_read.append(requested_features)
        rows = super().online_read(config, table, entity_keys, requested_features)
        return self._filter(table, requested_features, rows)

    async def online_read_async(
        self, config, table, entity_keys, requested_features=None
    ):
        self.requested_per_read.append(requested_features)
        rows = await super().online_read_async(
            config, table, entity_keys, requested_features
        )
        return self._filter(table, requested_features, rows)


class _RowReplacingStore(SqliteOnlineStore):
    """Stand-in for a store whose write replaces the whole row (e.g. DynamoDB)."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.rows: dict = {}

    def online_write_batch(self, config, table, data, progress):
        for entity_key, values, event_ts, _ in data:
            self.rows[entity_key.SerializeToString()] = (event_ts, dict(values))

    def online_read(self, config, table, entity_keys, requested_features=None):
        return [
            self.rows.get(entity_key.SerializeToString(), (None, None))
            for entity_key in entity_keys
        ]


def _build_store(tmp_path, windows=(WINDOW,)):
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
    aggregations = [
        (window, Aggregation(column="amount", function=function, time_window=window))
        for window in windows
        for function in ("sum", "avg")
    ]
    sfv = StreamFeatureView(
        name="driver_tiled",
        entities=[driver],
        ttl=timedelta(days=3650),
        online=True,
        schema=[
            Field(name=aggregation.resolved_name(window), dtype=Float64)
            for window, aggregation in aggregations
        ],
        aggregations=[aggregation for _, aggregation in aggregations],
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
    tile_store = FeastOnlineTileStore(
        SqliteOnlineStore(), fs.config, sfv, hop_size=HOP, namespace=STREAMING_NAMESPACE
    )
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
    tile_store = FeastOnlineTileStore(
        SqliteOnlineStore(), fs.config, sfv, hop_size=HOP, namespace=STREAMING_NAMESPACE
    )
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


def test_late_push_into_older_hop_still_serves_in_window(tmp_path):
    # A late push carrying an event for an OLDER hop (still inside the window)
    # must add to the window, not be lost: each hop is its own key, so the store
    # keeps both and the read-time merge sums them. Both events are at least one
    # hop (HOP=15m) in the past so they land in closed hops regardless of where
    # "now" falls within the current hop -- the current open hop is not served.
    fs, sfv = _build_store(tmp_path)
    now = datetime.now(timezone.utc)

    fs.write_to_online_store(
        sfv.name,
        pd.DataFrame(
            [{"driver_id": 1, "amount": 5.0, TS: now - timedelta(minutes=20)}]
        ),
        transform_on_write=False,
    )
    # Arrives later (wall-clock) but for an earlier hop, still within the 1h window.
    fs.write_to_online_store(
        sfv.name,
        pd.DataFrame(
            [{"driver_id": 1, "amount": 7.0, TS: now - timedelta(minutes=40)}]
        ),
        transform_on_write=False,
    )

    response = fs.get_online_features(
        features=["driver_tiled:sum_amount_3600s"],
        entity_rows=[{"driver_id": 1}],
    ).to_dict()

    assert response["sum_amount_3600s"][0] == pytest.approx(12.0)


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


def _build_batch_store(tmp_path):
    config = RepoConfig(
        project="tiling_batch_serving",
        registry=str(tmp_path / "registry.db"),
        provider="local",
        entity_key_serialization_version=3,
        online_store=SqliteOnlineStoreConfig(path=str(tmp_path / "online.db")),
    )
    fs = FeatureStore(config=config)

    batch_path = str(tmp_path / "events.parquet")
    pd.DataFrame(
        {"driver_id": [1], "amount": [0.0], TS: [datetime.now(timezone.utc)]}
    ).to_parquet(batch_path)

    driver = Entity(name="driver", join_keys=["driver_id"])
    bfv = BatchFeatureView(
        name="driver_tiled_batch",
        entities=[driver],
        ttl=timedelta(days=3650),
        online=True,
        mode="spark",
        schema=[
            Field(name="sum_amount_3600s", dtype=Float64),
            Field(name="avg_amount_3600s", dtype=Float64),
        ],
        aggregations=[
            Aggregation(column="amount", function="sum", time_window=WINDOW),
            Aggregation(column="amount", function="avg", time_window=WINDOW),
        ],
        enable_tiling=True,
        tiling_hop_size=HOP,
        source=FileSource(path=batch_path, timestamp_field=TS),
    )
    fs.apply([driver, bfv])
    return fs, bfv


def test_tiling_enabled_batch_view_is_tiled_and_serves_raw_events(tmp_path):
    # Step 3: a tiling-enabled BatchFeatureView is now a tiled view. The
    # timestamp field resolves from its source, so raw-event writes via
    # write_to_online_store tile into the streaming namespace and
    # get_online_features serves the merged window. (Distributed batch tile
    # seeding at materialize is covered by the engine tests; the lambda merge of
    # batch + streaming namespaces is covered in test_online_tiling_lambda.py.)
    from feast.aggregation.tiling.serving import is_tiled_feature_view

    fs, bfv = _build_batch_store(tmp_path)
    assert is_tiled_feature_view(bfv) is True

    now = datetime.now(timezone.utc)
    fs.write_to_online_store(
        bfv.name,
        pd.DataFrame(
            [
                {"driver_id": 1, "amount": 10.0, TS: now - timedelta(minutes=30)},
                {"driver_id": 1, "amount": 7.0, TS: now - timedelta(minutes=20)},
            ]
        ),
        transform_on_write=False,
    )

    response = fs.get_online_features(
        features=[
            "driver_tiled_batch:sum_amount_3600s",
            "driver_tiled_batch:avg_amount_3600s",
        ],
        entity_rows=[{"driver_id": 1}],
    ).to_dict()

    assert response["sum_amount_3600s"][0] == pytest.approx(17.0)
    assert response["avg_amount_3600s"][0] == pytest.approx(8.5)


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


def test_windows_share_a_tile_in_a_row_replacing_store(tmp_path):
    # One write per window would leave only the last window's fields in the row.
    fs, sfv = _build_store(tmp_path, windows=(WINDOW, 2 * WINDOW))
    fs._get_provider()._online_store = _RowReplacingStore()

    events = _events(datetime.now(timezone.utc))
    for part in (events.iloc[::2], events.iloc[1::2]):
        fs.write_to_online_store(sfv.name, part, transform_on_write=False)

    response = fs.get_online_features(
        features=[f"driver_tiled:{feature.name}" for feature in sfv.features],
        entity_rows=[{"driver_id": 1}, {"driver_id": 2}],
    ).to_dict()

    # Every event is inside both windows.
    amounts = events.groupby("driver_id")["amount"]
    total = pytest.approx(amounts.sum().tolist())
    mean = pytest.approx(amounts.mean().tolist())
    assert response == {
        "driver_id": [1, 2],
        "sum_amount_3600s": total,
        "avg_amount_3600s": mean,
        "sum_amount_7200s": total,
        "avg_amount_7200s": mean,
    }


def test_batch_seed_preserves_every_window_in_a_row_replacing_store(tmp_path):
    # Batch seeding collapses each window separately, and different windows' tiles
    # share the same (entity, hop) key. Seeding one window after another would
    # leave only the last window's columns on a row-replacing store; the union
    # before the write must keep every window's value.
    fs, sfv = _build_store(tmp_path, windows=(WINDOW, 2 * WINDOW))
    store = _RowReplacingStore()
    now = datetime.now(timezone.utc)
    events = _events(now)
    batch_end_ms = int(now.timestamp() * 1000)

    # A tail buffer smaller than the window forces a collapsed region, so each
    # window writes a collapsed row at the same key (not only per-hop tail tiles).
    seed_batch_tiles_for_feature_view(
        store, fs.config, sfv, events, batch_end_ms=batch_end_ms, tail_buffer=HOP
    )

    batch_store = FeastOnlineTileStore(
        store, fs.config, sfv, hop_size=HOP, namespace=BATCH_NAMESPACE
    )
    amounts = events.groupby("driver_id")["amount"]
    expected_sum = amounts.sum()
    expected_avg = amounts.mean()

    for window in (WINDOW, 2 * WINDOW):
        aggs = [agg for agg in sfv.aggregations if agg.time_window == window]
        result = read_online_window(
            batch_store,
            "",
            aggs,
            ["driver_id"],
            TS,
            window,
            [{"driver_id": 1}, {"driver_id": 2}],
            batch_end_ms,
        ).set_index("driver_id")
        seconds = int(window.total_seconds())
        for driver in (1, 2):
            assert result.loc[driver, f"sum_amount_{seconds}s"] == pytest.approx(
                float(expected_sum[driver])
            )
            assert result.loc[driver, f"avg_amount_{seconds}s"] == pytest.approx(
                float(expected_avg[driver])
            )


def test_read_tiled_feature_view_async_matches_sync(tmp_path):
    # The async tiled read must return exactly what the sync path returns:
    # same rows, same per-entity proto values.
    from feast.aggregation.tiling.serving import (
        read_tiled_feature_view,
        read_tiled_feature_view_async,
    )
    from feast.protos.feast.types.EntityKey_pb2 import EntityKey as EntityKeyProto
    from feast.type_map import python_values_to_proto_values

    fs, sfv = _build_store(tmp_path)
    now = datetime.now(timezone.utc)
    fs.write_to_online_store(sfv.name, _events(now), transform_on_write=False)

    entity_keys = [
        EntityKeyProto(
            join_keys=["driver_id"],
            entity_values=[python_values_to_proto_values([driver])[0]],
        )
        for driver in (1, 2)
    ]
    requested = ["sum_amount_3600s", "avg_amount_3600s"]

    sync_rows = read_tiled_feature_view(
        SqliteOnlineStore(), fs.config, sfv, requested, entity_keys, now
    )
    async_rows = asyncio.run(
        read_tiled_feature_view_async(
            _AsyncSqlite(), fs.config, sfv, requested, entity_keys, now
        )
    )

    assert len(async_rows) == len(sync_rows) == 2
    for (sync_ts, sync_values), (async_ts, async_values) in zip(sync_rows, async_rows):
        assert async_ts == sync_ts
        assert async_values == sync_values
        assert async_values is not None  # both drivers have tiles in-window


def test_get_online_features_async_serves_tiles_and_falls_back(tmp_path):
    # End-to-end async path: a tiled entity is served by merging tiles, and a
    # tiling-enabled entity populated by materialize() (finalized window under
    # the plain entity key, no hop tiles) is served by the fallback read.
    from feast.protos.feast.types.EntityKey_pb2 import EntityKey as EntityKeyProto
    from feast.type_map import python_values_to_proto_values

    fs, sfv = _build_store(tmp_path)
    # Make the async read path usable on the local sqlite store.
    fs._get_provider()._online_store = _AsyncSqlite()

    now = datetime.now(timezone.utc)
    ts = now - timedelta(minutes=30)  # completed hop inside the 1h window

    # Driver 1: real events -> hop tiles (served by the tile merge).
    fs.write_to_online_store(
        sfv.name,
        pd.DataFrame([{"driver_id": 1, "amount": 10.0, TS: ts}]),
        transform_on_write=False,
    )
    # Driver 2: a finalized window written under the ordinary entity key.
    entity_key = EntityKeyProto(
        join_keys=["driver_id"],
        entity_values=[python_values_to_proto_values([2])[0]],
    )
    values = {
        "sum_amount_3600s": python_values_to_proto_values([42.0])[0],
        "avg_amount_3600s": python_values_to_proto_values([21.0])[0],
    }
    fs._get_provider()._online_store.online_write_batch(
        fs.config, sfv, [(entity_key, values, now, None)], None
    )

    response = asyncio.run(
        fs.get_online_features_async(
            features=[
                "driver_tiled:sum_amount_3600s",
                "driver_tiled:avg_amount_3600s",
            ],
            entity_rows=[{"driver_id": 1}, {"driver_id": 2}],
        )
    ).to_dict()

    assert response["driver_id"] == [1, 2]
    # Driver 1 from merged tiles, driver 2 from the materialized fallback.
    assert response["sum_amount_3600s"][0] == pytest.approx(10.0)
    assert response["sum_amount_3600s"][1] == pytest.approx(42.0)
    assert response["avg_amount_3600s"][1] == pytest.approx(21.0)


def test_write_to_online_store_async_produces_tiles(tmp_path):
    # The feature server's /push endpoint takes this path when the online store
    # supports async writes. Concurrent writes into the same hops must accumulate.
    fs, sfv = _build_store(tmp_path)
    events = _events(datetime.now(timezone.utc))

    async def write():
        await asyncio.gather(
            *[
                fs.write_to_online_store_async(sfv.name, part.reset_index(drop=True))
                for part in (events.iloc[::2], events.iloc[1::2])
            ]
        )

    asyncio.run(write())

    response = fs.get_online_features(
        features=["driver_tiled:sum_amount_3600s", "driver_tiled:avg_amount_3600s"],
        entity_rows=[{"driver_id": 1}, {"driver_id": 2}],
    ).to_dict()

    amounts = events.groupby("driver_id")["amount"]
    assert response == {
        "driver_id": [1, 2],
        "sum_amount_3600s": pytest.approx(amounts.sum().tolist()),
        "avg_amount_3600s": pytest.approx(amounts.mean().tolist()),
    }


def test_get_online_features_async_with_batching_backend_serves_tiles(tmp_path):
    # Regression: a store whose async read overrides _read_features_per_fv_async
    # to batch ordinary entity keys (e.g. Redis) must not be handed tiled views.
    # Central routing serves the tiled view from the base tile path, so the
    # window is merged correctly and the backend batching only ever sees plain
    # views.
    fs, sfv = _build_store(tmp_path)
    store = _BatchingAsyncSqlite()
    fs._get_provider()._online_store = store

    now = datetime.now(timezone.utc)
    # Two events in different completed hops inside the 1h window -> sum 17.
    fs.write_to_online_store(
        sfv.name,
        pd.DataFrame(
            [
                {"driver_id": 1, "amount": 10.0, TS: now - timedelta(minutes=30)},
                {"driver_id": 1, "amount": 7.0, TS: now - timedelta(minutes=20)},
            ]
        ),
        transform_on_write=False,
    )

    response = asyncio.run(
        fs.get_online_features_async(
            features=["driver_tiled:sum_amount_3600s", "driver_tiled:avg_amount_3600s"],
            entity_rows=[{"driver_id": 1}],
        )
    ).to_dict()

    # Served from merged tiles despite the store's own async batching.
    assert response["sum_amount_3600s"][0] == pytest.approx(17.0)
    assert response["avg_amount_3600s"][0] == pytest.approx(8.5)
    # The tiled view was routed to the base tile path, never handed to the
    # backend's ordinary-key batching.
    assert "driver_tiled" not in store.batched_view_names


def test_async_tile_read_requests_stored_ir_fields(tmp_path):
    # Regression: tiles are stored under intermediate IR fields (_tail_*), not
    # the view's declared features. A store that returns only the fields it is
    # asked for (e.g. Redis) -- rather than every stored field, as sqlite does --
    # reads nothing unless the tile read names those IR fields. The native async
    # read must request them, or every entity comes back empty/stale.
    fs, sfv = _build_store(tmp_path)
    store = _RequestedFieldsAsyncSqlite()
    fs._get_provider()._online_store = store

    now = datetime.now(timezone.utc)
    events = _events(now)
    fs.write_to_online_store(sfv.name, events, transform_on_write=False)

    response = asyncio.run(
        fs.get_online_features_async(
            features=[
                "driver_tiled:sum_amount_3600s",
                "driver_tiled:avg_amount_3600s",
            ],
            entity_rows=[{"driver_id": 1}, {"driver_id": 2}],
        )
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

    # Every tile read named the stored IR fields -- never None (which this
    # store, like Redis, would resolve to the declared features and miss).
    declared = {f.name for f in sfv.features}
    tile_reads = [req for req in store.requested_per_read if req]
    assert tile_reads, "tile read never named the stored IR fields"
    for requested in tile_reads:
        assert set(requested).isdisjoint(declared)
