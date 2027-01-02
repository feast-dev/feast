import sqlite3
import sys
from datetime import datetime, timedelta, timezone

import pytest

from feast import Entity, FeatureView, Field, FileSource, RepoConfig, ValueType
from feast.infra.online_stores.sqlite import (
    SqliteOnlineStore,
    SqliteOnlineStoreConfig,
    _initialize_conn,
)
from feast.protos.feast.types.EntityKey_pb2 import EntityKey as EntityKeyProto
from feast.protos.feast.types.Value_pb2 import FloatList
from feast.protos.feast.types.Value_pb2 import Value as ValueProto
from feast.types import Array, Float32, Int64, String


def _entity_key(driver_id: int) -> EntityKeyProto:
    return EntityKeyProto(
        join_keys=["driver_id"], entity_values=[ValueProto(int64_val=driver_id)]
    )


def test_online_read_with_more_keys_than_sqlite_variable_limit(tmp_path):
    config = RepoConfig(
        project="read_limit",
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

    now = datetime.now(tz=timezone.utc)
    num_keys = 120
    store.online_write_batch(
        config,
        view,
        [
            (_entity_key(i), {"trips": ValueProto(int64_val=i * 10)}, now, None)
            for i in range(num_keys)
        ],
        None,
    )

    # Lower the per-statement variable limit so that one IN (...) list over all
    # keys no longer fits, whatever limit this SQLite build was compiled with.
    store._get_conn(config).setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 50)
    # An id that was never written, and a repeated id, ride along.
    keys = [_entity_key(i) for i in range(num_keys)] + [
        _entity_key(10_000),
        _entity_key(3),
    ]
    result = store.online_read(config, view, keys)

    assert len(result) == num_keys + 2
    for i in range(num_keys):
        ts, features = result[i]
        assert ts is not None and features is not None
        assert features["trips"].int64_val == i * 10
    assert result[num_keys] == (None, None)
    assert result[num_keys + 1][1]["trips"].int64_val == 30
    assert store.online_read(config, view, []) == []


def test_keyword_search_matches_first_word_without_protobuf_length_prefix() -> None:
    config = RepoConfig(
        project="search",
        registry="registry.db",
        provider="local",
        online_store=SqliteOnlineStoreConfig(path=":memory:", text_search_enabled=True),
        offline_store={"type": "dask"},
        entity_key_serialization_version=3,
    )
    driver = Entity(
        name="driver_id", join_keys=["driver_id"], value_type=ValueType.INT64
    )
    view = FeatureView(
        name="driver_reports",
        entities=[driver],
        schema=[
            Field(name="report", dtype=String),
            Field(name="embedding", dtype=Array(Float32), vector_index=True),
        ],
        source=FileSource(path="unused.parquet", timestamp_field="ts"),
    )
    store = SqliteOnlineStore()
    store.update(config, [], [view], [], [driver], partial=False)

    # The protobuf length bytes are ASCII 'A' and 'T'. Indexing them turns
    # "Train" into "ATrain" and "Rain" into "TRain".
    reports = ["Train delays downtown".ljust(65), "Rain expected tonight".ljust(84)]
    now = datetime.now(tz=timezone.utc)
    store.online_write_batch(
        config,
        view,
        [
            (
                _entity_key(i),
                {
                    "report": ValueProto(string_val=report),
                    "embedding": ValueProto(float_list_val=FloatList(val=[0.5])),
                },
                now,
                None,
            )
            for i, report in enumerate(reports)
        ],
        progress=None,
    )

    results = store.retrieve_online_documents_v2(
        config, view, ["report"], embedding=None, top_k=2, query_string="train"
    )

    assert [key for _, key, _ in results] == [_entity_key(0)]


@pytest.mark.parametrize("requested", [None, ["a"], ["a", "missing"], ["missing"], []])
def test_online_read_respects_requested_features(tmp_path, requested) -> None:
    config = RepoConfig(
        project="read_projection",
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
        schema=[Field(name="a", dtype=Int64), Field(name="b", dtype=Int64)],
        source=FileSource(path=str(tmp_path / "unused.parquet"), timestamp_field="ts"),
    )
    store = SqliteOnlineStore()
    store.update(config, [], [view], [], [driver], partial=False)

    # "a" and "b" of the same entity are written at different times, so the
    # returned timestamp shows which rows the read used.
    a_ts = datetime(2026, 1, 2, tzinfo=timezone.utc)
    b_ts = datetime(2026, 1, 1, tzinfo=timezone.utc)
    store.online_write_batch(
        config,
        view,
        [
            (_entity_key(7), {"a": ValueProto(int64_val=42)}, a_ts, None),
            (_entity_key(7), {"b": ValueProto(int64_val=99)}, b_ts, None),
        ],
        None,
    )

    rows = store.online_read(
        config, view, [_entity_key(7), _entity_key(8), _entity_key(7)], requested
    )

    if requested is None:
        expected = {"a": 42, "b": 99}
    elif "a" in requested:
        expected = {"a": 42}
    else:
        expected = None
    assert rows[1] == (None, None)
    for ts, features in (rows[0], rows[2]):
        if expected is None:
            assert (ts, features) == (None, None)
        else:
            assert features is not None
            assert {k: v.int64_val for k, v in features.items()} == expected
            if requested is not None:
                assert ts == a_ts


def test_store_opens_without_sqlite_vec(monkeypatch) -> None:
    monkeypatch.setitem(sys.modules, "sqlite_vec", None)

    conn = _initialize_conn(":memory:", enable_sqlite_vec=True)

    assert conn.execute("SELECT 1").fetchone() == (1,)
