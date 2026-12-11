from datetime import datetime, timedelta, timezone

import pytest

from feast import Entity, FeatureView, Field, FileSource, RepoConfig
from feast.infra.online_stores.sqlite import (
    SqliteOnlineStore,
    SqliteOnlineStoreConfig,
    _table_id,
)
from feast.protos.feast.types.EntityKey_pb2 import EntityKey as EntityKeyProto
from feast.protos.feast.types.Value_pb2 import Value as ValueProto
from feast.types import Int64

NOW = datetime(2026, 12, 1, 12, 0, 0, tzinfo=timezone.utc)
HOUR = timedelta(hours=1)


def _entity_key() -> EntityKeyProto:
    return EntityKeyProto(
        join_keys=["driver_id"], entity_values=[ValueProto(int64_val=1001)]
    )


def _row(event_ts, trips):
    return (_entity_key(), {"trips": ValueProto(int64_val=trips)}, event_ts, event_ts)


@pytest.fixture
def setup(tmp_path):
    config = RepoConfig(
        project="stale_writes",
        registry=str(tmp_path / "registry.db"),
        provider="local",
        online_store=SqliteOnlineStoreConfig(path=str(tmp_path / "online.db")),
        offline_store={"type": "dask"},
        entity_key_serialization_version=3,
    )
    driver = Entity(name="driver_id", join_keys=["driver_id"])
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


def _write(setup, *rows):
    store, config, view = setup
    store.online_write_batch(config, view, list(rows), None)


def _read(setup):
    store, config, view = setup
    [(event_ts, values)] = store.online_read(config, view, [_entity_key()])
    return event_ts, values["trips"].int64_val


def test_older_write_does_not_overwrite_newer_value(setup):
    _write(setup, _row(NOW, 10))
    _write(setup, _row(NOW - HOUR, 5))

    assert _read(setup)[1] == 10


def test_newer_write_replaces_older_value(setup):
    _write(setup, _row(NOW - HOUR, 5))
    _write(setup, _row(NOW, 10))

    assert _read(setup)[1] == 10


def test_write_with_same_event_ts_replaces_value(setup):
    # A rewrite of the same event (for example a corrected value) still goes through.
    _write(setup, _row(NOW, 10))
    _write(setup, _row(NOW, 12))

    assert _read(setup)[1] == 12


def test_older_row_later_in_the_same_batch_is_skipped(setup):
    _write(setup, _row(NOW, 10), _row(NOW - HOUR, 5))

    assert _read(setup)[1] == 10


def test_row_without_event_ts_can_be_replaced(setup):
    store, config, view = setup
    _write(setup, _row(NOW, 10))
    conn = store._get_conn(config)
    with conn:
        conn.execute(f'UPDATE "{_table_id(config.project, view)}" SET event_ts = NULL')

    _write(setup, _row(NOW - HOUR, 5))

    assert _read(setup)[1] == 5
