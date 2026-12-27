import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from typing import Optional

import pytest

from feast import Entity, FeatureView, Field, FileSource, RepoConfig
from feast.infra.online_stores.sqlite import SqliteOnlineStore, SqliteOnlineStoreConfig
from feast.protos.feast.types.EntityKey_pb2 import EntityKey as EntityKeyProto
from feast.protos.feast.types.Value_pb2 import Value as ValueProto
from feast.types import Int64
from feast.value_type import ValueType


def _entity_key(driver_id: int) -> EntityKeyProto:
    return EntityKeyProto(
        join_keys=["driver_id"], entity_values=[ValueProto(int64_val=driver_id)]
    )


@pytest.fixture
def store_and_view(tmp_path):
    config = RepoConfig(
        project="write_order",
        registry=str(tmp_path / "registry.db"),
        provider="local",
        online_store=SqliteOnlineStoreConfig(path=str(tmp_path / "online.db")),
        offline_store={"type": "dask"},
        entity_key_serialization_version=3,
    )
    driver = Entity(
        name="driver_id", join_keys=["driver_id"], value_type=ValueType.INT64
    )
    view = FeatureView(
        name="driver_stats",
        entities=[driver],
        ttl=timedelta(days=1),
        schema=[Field(name="trips", dtype=Int64)],
        source=FileSource(path=str(tmp_path / "unused.parquet"), timestamp_field="ts"),
    )
    store = SqliteOnlineStore()
    store.update(config, [], [view], [], [driver], partial=False)
    return store, config, view


def _write(store, config, view, trips: int, ts: datetime, driver_id: int = 1):
    store.online_write_batch(
        config,
        view,
        [(_entity_key(driver_id), {"trips": ValueProto(int64_val=trips)}, ts, None)],
        None,
    )


def _read(store, config, view, driver_id: int = 1) -> Optional[int]:
    _, features = store.online_read(config, view, [_entity_key(driver_id)])[0]
    return None if features is None else features["trips"].int64_val


def test_older_write_does_not_overwrite_newer_value(store_and_view):
    store, config, view = store_and_view
    now = datetime.now(tz=timezone.utc)

    _write(store, config, view, trips=20, ts=now)
    _write(store, config, view, trips=10, ts=now - timedelta(hours=4))

    assert _read(store, config, view) == 20


def test_newer_and_equal_event_time_writes_overwrite(store_and_view):
    store, config, view = store_and_view
    now = datetime.now(tz=timezone.utc)

    _write(store, config, view, trips=10, ts=now - timedelta(hours=4))
    _write(store, config, view, trips=20, ts=now)
    assert _read(store, config, view) == 20

    # Re-materializing the same window rewrites rows with the same event time.
    _write(store, config, view, trips=30, ts=now)
    assert _read(store, config, view) == 30


def test_out_of_order_rows_in_one_batch_keep_latest(store_and_view):
    store, config, view = store_and_view
    now = datetime.now(tz=timezone.utc)

    store.online_write_batch(
        config,
        view,
        [
            (
                _entity_key(1),
                {"trips": ValueProto(int64_val=trips)},
                now - timedelta(hours=age),
                None,
            )
            for trips, age in [(3, 1), (2, 2), (1, 3)]
        ],
        None,
    )

    assert _read(store, config, view) == 3


def test_stale_write_for_one_entity_does_not_block_others(store_and_view):
    store, config, view = store_and_view
    now = datetime.now(tz=timezone.utc)

    _write(store, config, view, trips=20, ts=now, driver_id=1)
    store.online_write_batch(
        config,
        view,
        [
            (
                _entity_key(1),
                {"trips": ValueProto(int64_val=5)},
                now - timedelta(hours=1),
                None,
            ),
            (_entity_key(2), {"trips": ValueProto(int64_val=7)}, now, None),
        ],
        None,
    )

    assert _read(store, config, view, driver_id=1) == 20
    assert _read(store, config, view, driver_id=2) == 7


def _set_text_event_ts(store, config, event_ts: str):
    # Releases before the epoch adapter stored event_ts as ISO text.
    conn = store._get_conn(config)
    with conn:
        conn.execute("UPDATE write_order_driver_stats SET event_ts = ?", (event_ts,))


@pytest.mark.parametrize("sep", [" ", "T"])
def test_legacy_text_event_ts_is_compared_with_incoming_write(store_and_view, sep):
    store, config, view = store_and_view
    stored = datetime(2024, 1, 1, 12, 0, 0, 500000, tzinfo=timezone.utc)

    _write(store, config, view, trips=20, ts=stored)
    _set_text_event_ts(store, config, stored.replace(tzinfo=None).isoformat(sep))

    # The first late write after an upgrade must not replace the newer value, and the
    # row that was kept must still be readable.
    _write(store, config, view, trips=10, ts=stored - timedelta(minutes=1))
    event_ts, features = store.online_read(config, view, [_entity_key(1)])[0]
    assert features["trips"].int64_val == 20
    assert event_ts == stored

    _write(store, config, view, trips=30, ts=stored)
    assert _read(store, config, view) == 30


def test_newer_write_replaces_legacy_text_event_ts(store_and_view):
    store, config, view = store_and_view
    stored = datetime(2024, 1, 1, 12, tzinfo=timezone.utc)

    _write(store, config, view, trips=1, ts=stored)
    _set_text_event_ts(store, config, "2024-01-01 12:00:00")
    _write(store, config, view, trips=2, ts=stored + timedelta(minutes=1))

    assert _read(store, config, view) == 2


@pytest.mark.skipif(not hasattr(time, "tzset"), reason="needs time.tzset")
@pytest.mark.parametrize("hour", ["2024-10-27 01", "2024-03-31 01"])
def test_legacy_text_event_ts_when_host_clocks_change(
    store_and_view, monkeypatch, hour
):
    store, config, view = store_and_view
    # London rules as a POSIX string, so this does not need the tz database.
    monkeypatch.setenv("TZ", "GMT0BST,M3.5.0/1,M10.5.0")
    time.tzset()
    try:
        stored = datetime.fromisoformat(f"{hour}:30:00+00:00")
        _write(store, config, view, trips=20, ts=stored)
        _set_text_event_ts(store, config, f"{hour}:30:00")

        _write(store, config, view, trips=10, ts=stored - timedelta(minutes=10))
        assert _read(store, config, view) == 20
        _write(store, config, view, trips=30, ts=stored + timedelta(minutes=10))
        assert _read(store, config, view) == 30
    finally:
        monkeypatch.undo()
        time.tzset()


def test_unparseable_text_event_ts_is_replaced(store_and_view):
    store, config, view = store_and_view
    now = datetime.now(tz=timezone.utc)

    _write(store, config, view, trips=1, ts=now)
    _set_text_event_ts(store, config, "not a timestamp")
    _write(store, config, view, trips=2, ts=now - timedelta(hours=1))

    assert _read(store, config, view) == 2


def test_concurrent_reads_and_writes_use_the_right_rows(store_and_view):
    store, config, view = store_and_view
    now = datetime.now(tz=timezone.utc)

    def write_and_read(i: int) -> Optional[int]:
        driver_id = i % 50
        if i % 5 == 0:
            _write(store, config, view, driver_id, now, driver_id)
        return _read(store, config, view, driver_id)

    for driver_id in range(50):
        _write(store, config, view, driver_id, now, driver_id)
    with ThreadPoolExecutor(max_workers=16) as pool:
        trips = list(pool.map(write_and_read, range(4000)))

    assert trips == [i % 50 for i in range(4000)]


def test_reads_and_writes_wait_for_the_connection(store_and_view):
    store, config, view = store_and_view
    conn = store._get_conn(config)
    now = datetime.now(tz=timezone.utc)

    with ThreadPoolExecutor(max_workers=3) as pool:
        with store._transaction_lock:
            calls = [
                pool.submit(_read, store, config, view),
                pool.submit(_write, store, config, view, 10, now),
                pool.submit(store._check_table_has_value_num, conn, "table"),
            ]
            time.sleep(0.5)
            assert [call.done() for call in calls] == [False, False, False]
        for call in calls:
            call.result(timeout=5)


def test_progress_callback_can_read_the_store(store_and_view):
    store, config, view = store_and_view
    now = datetime.now(tz=timezone.utc)
    row = (_entity_key(1), {"trips": ValueProto(int64_val=10)}, now, None)
    seen = []

    store.online_write_batch(
        config, view, [row], lambda _: seen.append(_read(store, config, view))
    )

    assert seen == [10]
