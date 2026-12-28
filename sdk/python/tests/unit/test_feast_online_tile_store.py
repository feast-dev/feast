"""The generic FeastOnlineTileStore must serve offline-consistent windows
through the real Feast online-store interface.

It is exercised against SqliteOnlineStore, but it only ever calls
``online_write_batch`` / ``online_read`` -- the methods every online store
implements -- so passing here is evidence the adapter works for any backend
without per-store code.
"""

import asyncio
import threading
import time
from datetime import datetime, timedelta, timezone
from tempfile import mkstemp
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

import numpy as np
import pandas as pd
import pytest

from feast import FeatureView, FileSource
from feast.aggregation import Aggregation
from feast.aggregation.tiling import (
    FeastOnlineTileStore,
    OnlineTileStore,
    apply_sawtooth_window_tiling,
    convert_cumulative_to_windowed,
    read_online_window,
    read_online_window_async,
    write_online_tiles,
)
from feast.aggregation.tiling.metadata import BATCH_NAMESPACE
from feast.data_format import ParquetFormat
from feast.field import Field
from feast.infra.key_encoding_utils import serialize_entity_key
from feast.infra.online_stores.sqlite import (
    SqliteOnlineStore,
    SqliteOnlineStoreConfig,
)
from feast.protos.feast.types.EntityKey_pb2 import EntityKey as EntityKeyProto
from feast.protos.feast.types.Value_pb2 import Value as ValueProto
from feast.repo_config import RepoConfig
from feast.types import Float32

WINDOW = timedelta(hours=1)
HOP = timedelta(minutes=15)
TS = "event_timestamp"
KEYS = ["driver_id"]


def _events() -> pd.DataFrame:
    base = datetime(2025, 3, 1, 0, 0, tzinfo=timezone.utc)
    by_driver = {
        1: [
            (0, 10.0),
            (5, 20.0),
            (20, 5.0),
            (40, 8.0),
            (70, 30.0),
            (95, 2.0),
            (130, 50.0),
        ],
        2: [(3, 1.0), (10, 100.0), (50, 7.0), (65, 9.0), (120, 4.0)],
    }
    rows = [
        {"driver_id": driver, "amount": value, TS: base + timedelta(minutes=minute)}
        for driver, points in by_driver.items()
        for minute, value in points
    ]
    return pd.DataFrame(rows)


def _epoch_ms(ts) -> int:
    ts = pd.Timestamp(ts)
    epoch = pd.Timestamp(0, tz=ts.tz) if ts.tz is not None else pd.Timestamp(0)
    return int((ts - epoch) // pd.Timedelta(milliseconds=1))


def _equal(a: float, b: float) -> bool:
    if np.isnan(a) and np.isnan(b):
        return True
    return a == pytest.approx(b, rel=1e-9, abs=1e-9)


def _offline(df, aggs):
    cumulative = apply_sawtooth_window_tiling(df, aggs, KEYS, TS, WINDOW, HOP)
    return convert_cumulative_to_windowed(cumulative, KEYS, TS, WINDOW, aggs)


@pytest.fixture
def tile_store():
    _, registry_path = mkstemp()
    _, online_path = mkstemp()
    config = RepoConfig(
        registry=registry_path,
        project="default",
        provider="local",
        online_store=SqliteOnlineStoreConfig(path=online_path),
        entity_key_serialization_version=3,
    )
    feature_view = FeatureView(
        name="driver_hourly_tiles",
        entities=[],
        schema=[Field(name="placeholder", dtype=Float32)],
        source=FileSource(
            file_format=ParquetFormat(),
            path="file://feast/*",
            timestamp_field="event_timestamp",
        ),
        ttl=timedelta(days=2),
    )
    online_store = SqliteOnlineStore()
    online_store.update(config, [], [feature_view], [], [], partial=False)
    return FeastOnlineTileStore(online_store, config, feature_view, hop_size=HOP)


@pytest.fixture
def batch_tile_store():
    # A store bound to the batch namespace, so write_online_tiles(replace=True)
    # exercises the batch seeding path (collapse + generation stamp).
    _, registry_path = mkstemp()
    _, online_path = mkstemp()
    config = RepoConfig(
        registry=registry_path,
        project="default",
        provider="local",
        online_store=SqliteOnlineStoreConfig(path=online_path),
        entity_key_serialization_version=3,
    )
    feature_view = FeatureView(
        name="driver_hourly_tiles",
        entities=[],
        schema=[Field(name="placeholder", dtype=Float32)],
        source=FileSource(
            file_format=ParquetFormat(),
            path="file://feast/*",
            timestamp_field="event_timestamp",
        ),
        ttl=timedelta(days=2),
    )
    online_store = SqliteOnlineStore()
    online_store.update(config, [], [feature_view], [], [], partial=False)
    return FeastOnlineTileStore(
        online_store, config, feature_view, hop_size=HOP, namespace=BATCH_NAMESPACE
    )


@pytest.mark.parametrize("function", ["sum", "count", "max", "min", "avg"])
def test_generic_store_matches_offline_tiling(tile_store, function: str) -> None:
    aggs = [Aggregation(column="amount", function=function, time_window=WINDOW)]
    feature = aggs[0].resolved_name(WINDOW)
    df = _events()
    offline = _offline(df, aggs)

    write_online_tiles(tile_store, "unused", df, aggs, KEYS, TS, WINDOW, HOP)

    served = 0
    for _, offline_row in offline.iterrows():
        as_of_ms = _epoch_ms(offline_row[TS])
        entity = {"driver_id": int(offline_row["driver_id"])}
        result = read_online_window(
            tile_store, "unused", aggs, KEYS, TS, WINDOW, [entity], as_of_ms
        )
        if result.empty:
            continue
        assert len(result) == 1
        assert _equal(float(result.iloc[0][feature]), float(offline_row[feature]))
        served += 1
    assert served > 0


def test_generic_store_serves_multiple_entities(tile_store) -> None:
    aggs = [
        Aggregation(column="amount", function="sum", time_window=WINDOW),
        Aggregation(column="amount", function="avg", time_window=WINDOW),
    ]
    df = _events()
    offline = _offline(df, aggs)

    write_online_tiles(tile_store, "unused", df, aggs, KEYS, TS, WINDOW, HOP)
    as_of_ms = int(max(_epoch_ms(ts) for ts in offline[TS]))

    result = read_online_window(
        tile_store,
        "unused",
        aggs,
        KEYS,
        TS,
        WINDOW,
        [{"driver_id": 1}, {"driver_id": 2}],
        as_of_ms,
    )
    assert set(result["driver_id"]) == {1, 2}

    for feature in ("sum_amount_3600s", "avg_amount_3600s"):
        for driver in (1, 2):
            expected = offline[
                (offline["driver_id"] == driver)
                & (offline[TS] == pd.to_datetime(as_of_ms, unit="ms"))
            ][feature].iloc[0]
            got = result[result["driver_id"] == driver][feature].iloc[0]
            assert _equal(float(got), float(expected))


def test_generic_store_repeated_identical_write_is_at_least_once(tile_store) -> None:
    # Tiles accumulate across writes, and there is no event key, so delivery is
    # at-least-once: the same batch written twice is counted twice. This pins
    # the known semantics -- exactly-once would require upstream de-duplication.
    aggs = [Aggregation(column="amount", function="sum", time_window=WINDOW)]
    df = _events()
    as_of_ms = _epoch_ms(datetime(2025, 3, 1, 2, 15, tzinfo=timezone.utc))

    write_online_tiles(tile_store, "unused", df, aggs, KEYS, TS, WINDOW, HOP)
    first = read_online_window(
        tile_store, "unused", aggs, KEYS, TS, WINDOW, [{"driver_id": 1}], as_of_ms
    )
    write_online_tiles(tile_store, "unused", df, aggs, KEYS, TS, WINDOW, HOP)
    second = read_online_window(
        tile_store, "unused", aggs, KEYS, TS, WINDOW, [{"driver_id": 1}], as_of_ms
    )

    assert _equal(
        float(second.iloc[0]["sum_amount_3600s"]),
        2 * float(first.iloc[0]["sum_amount_3600s"]),
    )


def test_batch_reseed_retires_superseded_snapshot(batch_tile_store) -> None:
    # Two overlapping batch materializations. Collapse keys the snapshot's tiles
    # by content, so the second run's collapsed row lands at a different
    # _tile_end than the first and does NOT overwrite it: both rows sit in the
    # window at serving. Each run stamps its tiles with its batch_end generation,
    # and the batch read keeps only the latest, so the refreshed snapshot (2 + 3)
    # replaces the prior one (2). Without generation retirement the stale row
    # would be summed in and the window would read 7 instead of 5.
    aggs = [Aggregation(column="amount", function="sum", time_window=WINDOW)]
    feature = aggs[0].resolved_name(WINDOW)
    base = datetime(2025, 3, 1, 0, 0, tzinfo=timezone.utc)
    tail_buffer_ms = int(timedelta(minutes=15).total_seconds() * 1000)

    run1 = pd.DataFrame(
        [{"driver_id": 1, "amount": 2.0, TS: base + timedelta(minutes=30)}]
    )
    write_online_tiles(
        batch_tile_store,
        "unused",
        run1,
        aggs,
        KEYS,
        TS,
        WINDOW,
        HOP,
        replace=True,
        batch_end_ms=_epoch_ms(base + timedelta(minutes=45)),
        tail_buffer_ms=tail_buffer_ms,
    )

    run2 = pd.DataFrame(
        [
            {"driver_id": 1, "amount": 2.0, TS: base + timedelta(minutes=30)},
            {"driver_id": 1, "amount": 3.0, TS: base + timedelta(minutes=50)},
        ]
    )
    write_online_tiles(
        batch_tile_store,
        "unused",
        run2,
        aggs,
        KEYS,
        TS,
        WINDOW,
        HOP,
        replace=True,
        batch_end_ms=_epoch_ms(base + timedelta(minutes=60)),
        tail_buffer_ms=tail_buffer_ms,
    )

    as_of_ms = _epoch_ms(base + timedelta(minutes=60))
    result = read_online_window(
        batch_tile_store, "unused", aggs, KEYS, TS, WINDOW, [{"driver_id": 1}], as_of_ms
    )
    assert len(result) == 1
    assert _equal(float(result.iloc[0][feature]), 5.0)


def test_generic_store_unknown_entity_returns_empty(tile_store) -> None:
    aggs = [Aggregation(column="amount", function="sum", time_window=WINDOW)]
    df = _events()
    write_online_tiles(tile_store, "unused", df, aggs, KEYS, TS, WINDOW, HOP)
    as_of_ms = _epoch_ms(datetime(2025, 3, 1, 2, 15, tzinfo=timezone.utc))

    assert read_online_window(
        tile_store, "unused", aggs, KEYS, TS, WINDOW, [{"driver_id": 999}], as_of_ms
    ).empty


def test_generic_store_incremental_write_preserves_earlier_events(tile_store) -> None:
    # A late event lands in a hop that was already written. The caller pushes
    # only the new event (the push API does not require resending the earlier
    # one); the tile write merges it with the stored tile, so earlier events are
    # preserved rather than overwritten.
    aggs = [Aggregation(column="amount", function="sum", time_window=WINDOW)]
    base = datetime(2025, 3, 1, 0, 0, tzinfo=timezone.utc)
    as_of_ms = _epoch_ms(base + timedelta(minutes=15))

    early = pd.DataFrame([{"driver_id": 1, "amount": 10.0, TS: base}])
    write_online_tiles(tile_store, "unused", early, aggs, KEYS, TS, WINDOW, HOP)
    before = read_online_window(
        tile_store, "unused", aggs, KEYS, TS, WINDOW, [{"driver_id": 1}], as_of_ms
    )
    assert _equal(float(before.iloc[0]["sum_amount_3600s"]), 10.0)

    # Same hop (minute 0-15); push ONLY the new event, not the full set.
    late = pd.DataFrame(
        [{"driver_id": 1, "amount": 7.0, TS: base + timedelta(minutes=3)}]
    )
    write_online_tiles(tile_store, "unused", late, aggs, KEYS, TS, WINDOW, HOP)
    after = read_online_window(
        tile_store, "unused", aggs, KEYS, TS, WINDOW, [{"driver_id": 1}], as_of_ms
    )
    assert _equal(float(after.iloc[0]["sum_amount_3600s"]), 17.0)


def test_concurrent_same_hop_writes_serialize(tile_store) -> None:
    # Two writers land disjoint events (10 and 7) in the SAME hop and are forced
    # to overlap. combine_and_write_tiles holds a lock across the whole
    # read-combine-write, so the second writer cannot enter the critical section
    # until the first has written: at most one writer is ever inside it, and the
    # events accumulate to 17. Without the lock both would read the empty hop
    # concurrently -- the interleaving this test forces -- and one write would
    # overwrite the other.
    aggs = [Aggregation(column="amount", function="sum", time_window=WINDOW)]
    base = datetime(2025, 3, 1, 0, 0, tzinfo=timezone.utc)
    as_of_ms = _epoch_ms(base + timedelta(minutes=15))
    a = pd.DataFrame([{"driver_id": 1, "amount": 10.0, TS: base}])
    b = pd.DataFrame([{"driver_id": 1, "amount": 7.0, TS: base + timedelta(minutes=3)}])

    original_read = tile_store.read_existing_tiles
    original_write = tile_store.write_tiles
    state_lock = threading.Lock()
    inside = {"n": 0, "max": 0}
    first_in_section = threading.Event()
    release_first = threading.Event()
    first_seen = {"v": False}

    def instrumented_read(table, group_by_keys, tiles):
        with state_lock:
            is_first = not first_seen["v"]
            first_seen["v"] = True
            inside["n"] += 1
            inside["max"] = max(inside["max"], inside["n"])
        if is_first:
            # Hold the critical section open until the second writer is in
            # flight, so the two operations are forced to overlap.
            first_in_section.set()
            release_first.wait(timeout=5)
        return original_read(table, group_by_keys, tiles)

    def instrumented_write(table, group_by_keys, tiles):
        try:
            return original_write(table, group_by_keys, tiles)
        finally:
            with state_lock:
                inside["n"] -= 1

    tile_store.read_existing_tiles = instrumented_read  # type: ignore[method-assign]
    tile_store.write_tiles = instrumented_write  # type: ignore[method-assign]

    def write(df):
        write_online_tiles(tile_store, "unused", df, aggs, KEYS, TS, WINDOW, HOP)

    thread_a = threading.Thread(target=write, args=(a,))
    thread_b = threading.Thread(target=write, args=(b,))
    thread_a.start()
    assert first_in_section.wait(timeout=5)  # A is inside its section
    thread_b.start()  # B contends: blocks on the lock, or (if unlocked) reads too
    time.sleep(0.1)  # widen the window in which an unlocked B would overlap A
    release_first.set()
    thread_a.join(timeout=10)
    thread_b.join(timeout=10)
    assert not thread_a.is_alive() and not thread_b.is_alive()

    # At most one writer was ever inside the read-combine-write section.
    assert inside["max"] == 1
    result = read_online_window(
        tile_store, "unused", aggs, KEYS, TS, WINDOW, [{"driver_id": 1}], as_of_ms
    )
    assert _equal(float(result.iloc[0]["sum_amount_3600s"]), 17.0)


class _RedisLikeOnlineStore:
    """In-memory store that mirrors Redis's read semantics, not SQLite's.

    The two diverge on a requested-but-missing field. SQLite returns only the
    fields physically stored, so an unwritten column is absent from the result.
    Redis iterates ``requested_features`` and returns every one, with an unset
    ``ValueProto`` for the missing field (``_get_features_for_entity``). That
    turns the generation stamp into an all-null column for streaming and legacy
    tiles -- the case :func:`keep_latest_generation` must preserve. This store
    reproduces that behavior so the tiling adapter is exercised against it.
    """

    def __init__(self, version: int) -> None:
        self._version = version
        self._rows: Dict[bytes, Tuple[Dict[str, ValueProto], datetime]] = {}

    def _key(self, entity_key: EntityKeyProto) -> bytes:
        return serialize_entity_key(
            entity_key, entity_key_serialization_version=self._version
        )

    def online_write_batch(
        self,
        config: RepoConfig,
        table: FeatureView,
        data: Sequence[
            Tuple[EntityKeyProto, Dict[str, ValueProto], datetime, Optional[datetime]]
        ],
        progress: Optional[Callable[[int], Any]],
    ) -> None:
        for entity_key, values, event_ts, _ in data:
            self._rows[self._key(entity_key)] = (dict(values), event_ts)
            if progress:
                progress(1)

    def online_read(
        self,
        config: RepoConfig,
        table: FeatureView,
        entity_keys: Sequence[EntityKeyProto],
        requested_features: Optional[Sequence[str]] = None,
    ) -> List[Tuple[Optional[datetime], Optional[Dict[str, ValueProto]]]]:
        results: List[Tuple[Optional[datetime], Optional[Dict[str, ValueProto]]]] = []
        for entity_key in entity_keys:
            stored = self._rows.get(self._key(entity_key))
            if stored is None:
                results.append((None, None))
                continue
            values, event_ts = stored
            names = list(requested_features) if requested_features else list(values)
            # Redis-like: every requested field is returned, unset when missing.
            res = {name: values.get(name, ValueProto()) for name in names}
            results.append((event_ts, res))
        return results

    async def online_read_async(
        self,
        config: RepoConfig,
        table: FeatureView,
        entity_keys: Sequence[EntityKeyProto],
        requested_features: Optional[Sequence[str]] = None,
    ) -> List[Tuple[Optional[datetime], Optional[Dict[str, ValueProto]]]]:
        return self.online_read(config, table, entity_keys, requested_features)


@pytest.fixture
def redis_like_tile_store():
    config = RepoConfig(
        registry=mkstemp()[1],
        project="default",
        provider="local",
        online_store=SqliteOnlineStoreConfig(path=mkstemp()[1]),
        entity_key_serialization_version=3,
    )
    feature_view = FeatureView(
        name="driver_hourly_tiles",
        entities=[],
        schema=[Field(name="placeholder", dtype=Float32)],
        source=FileSource(
            file_format=ParquetFormat(),
            path="file://feast/*",
            timestamp_field="event_timestamp",
        ),
        ttl=timedelta(days=2),
    )
    online_store = _RedisLikeOnlineStore(version=3)
    return FeastOnlineTileStore(online_store, config, feature_view, hop_size=HOP)


def test_streaming_tiles_survive_null_generation_column(redis_like_tile_store) -> None:
    # The read requests __batch_gen, which streaming tiles never store. On a
    # Redis-like store that column comes back all-null rather than absent, so
    # keep_latest_generation must keep those rows instead of comparing them to a
    # null group maximum (which equals nothing and would drop every row, making
    # pushed features vanish from serving). Same mechanism retires nothing for
    # legacy pre-stamp batch tiles.
    aggs = [Aggregation(column="amount", function="sum", time_window=WINDOW)]
    base = datetime(2025, 3, 1, 0, 0, tzinfo=timezone.utc)
    as_of_ms = _epoch_ms(base + timedelta(minutes=15))
    push = pd.DataFrame([{"driver_id": 1, "amount": 10.0, TS: base}])

    write_online_tiles(
        redis_like_tile_store, "unused", push, aggs, KEYS, TS, WINDOW, HOP
    )
    result = read_online_window(
        redis_like_tile_store,
        "unused",
        aggs,
        KEYS,
        TS,
        WINDOW,
        [{"driver_id": 1}],
        as_of_ms,
    )
    assert len(result) == 1
    assert _equal(float(result.iloc[0]["sum_amount_3600s"]), 10.0)


def test_streaming_tiles_survive_null_generation_column_async(
    redis_like_tile_store,
) -> None:
    # Async read path, same guarantee as the sync test above.
    aggs = [Aggregation(column="amount", function="sum", time_window=WINDOW)]
    base = datetime(2025, 3, 1, 0, 0, tzinfo=timezone.utc)
    as_of_ms = _epoch_ms(base + timedelta(minutes=15))
    push = pd.DataFrame([{"driver_id": 1, "amount": 10.0, TS: base}])

    write_online_tiles(
        redis_like_tile_store, "unused", push, aggs, KEYS, TS, WINDOW, HOP
    )
    result = asyncio.run(
        read_online_window_async(
            redis_like_tile_store,
            "unused",
            aggs,
            KEYS,
            TS,
            WINDOW,
            [{"driver_id": 1}],
            as_of_ms,
        )
    )
    assert len(result) == 1
    assert _equal(float(result.iloc[0]["sum_amount_3600s"]), 10.0)


def test_read_tiles_async_default_delegates_to_sync() -> None:
    # A custom tile store that implements only the sync read gets a working
    # async read for free: the base OnlineTileStore.read_tiles_async offloads
    # the sync read to a thread and returns the same frame.
    frame = pd.DataFrame(
        [
            {
                "driver_id": 1,
                "_tile_start": 0,
                "_tile_end": 900000,
                "_tail_sum_amount_3600s": 5.0,
            }
        ]
    )
    calls = {"n": 0}

    class _SyncOnlyStore(OnlineTileStore):
        def write_tiles(self, table, group_by_keys, tiles) -> None:
            return None

        def read_existing_tiles(self, table, group_by_keys, tiles) -> pd.DataFrame:
            return pd.DataFrame()

        def read_tiles(
            self,
            table: str,
            group_by_keys: Sequence[str],
            entity_rows: Sequence[Dict[str, Any]],
            window_start_ms: int,
            as_of_ms: int,
            tile_columns: Optional[Sequence[str]] = None,
        ) -> pd.DataFrame:
            calls["n"] += 1
            return frame

    store = _SyncOnlyStore()
    out = asyncio.run(
        store.read_tiles_async("unused", KEYS, [{"driver_id": 1}], 0, 900000)
    )

    assert calls["n"] == 1
    pd.testing.assert_frame_equal(out, frame)
