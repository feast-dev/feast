from datetime import datetime, timezone
from typing import Dict, List, Optional, Tuple
from unittest.mock import MagicMock, patch

import pytest

pytest.importorskip("hazelcast", reason="hazelcast-python-client not installed")

from feast.infra.online_stores.hazelcast_online_store.hazelcast_online_store import (  # noqa: E402
    HazelcastOnlineStore,
    HazelcastOnlineStoreConfig,
)
from feast.protos.feast.types.EntityKey_pb2 import (  # noqa: E402
    EntityKey as EntityKeyProto,
)
from feast.protos.feast.types.Value_pb2 import Value as ValueProto  # noqa: E402
from feast.repo_config import RepoConfig  # noqa: E402


class _Done:
    def __init__(self, value):
        self._value = value

    def result(self):
        return self._value


class _FakeMap:
    """In-memory stand-in for a Hazelcast map proxy.

    Like the real ``Map.get_all``, the result only contains the keys that
    exist in the map.
    """

    def __init__(self) -> None:
        self.entries: Dict[str, object] = {}
        self.ttls: Dict[str, Optional[float]] = {}
        self.on_before_write: Optional[object] = None

    def _run_hook(self) -> None:
        if callable(self.on_before_write):
            hook = self.on_before_write
            self.on_before_write = None
            hook()

    def get(self, key):
        return _Done(self.entries.get(key))

    def get_all(self, keys):
        return _Done({k: self.entries[k] for k in keys if k in self.entries})

    def put_if_absent(self, key, value, ttl=None):
        self._run_hook()
        if key in self.entries:
            return _Done(self.entries[key])
        self.entries[key] = value
        self.ttls[key] = ttl
        return _Done(None)

    def replace_if_same(self, key, old_value, new_value):
        self._run_hook()
        if key in self.entries and self.entries[key] == old_value:
            self.entries[key] = new_value
            return _Done(True)
        return _Done(False)

    def set_ttl(self, key, ttl):
        if key in self.entries:
            self.ttls[key] = ttl
        return _Done(None)


@pytest.fixture
def config() -> RepoConfig:
    return RepoConfig(
        registry="dummy_registry.db",
        project="test_project",
        provider="local",
        entity_key_serialization_version=3,
        online_store=HazelcastOnlineStoreConfig(),
    )


@pytest.fixture
def table() -> MagicMock:
    table = MagicMock()
    table.name = "driver_stats"
    return table


@pytest.fixture
def store():
    fake_map = _FakeMap()
    client = MagicMock()
    client.get_map.return_value = fake_map
    store = HazelcastOnlineStore()
    with patch.object(store, "_get_client", return_value=client):
        yield store


def _entity_key(driver_id: int) -> EntityKeyProto:
    return EntityKeyProto(
        join_keys=["driver_id"], entity_values=[ValueProto(int64_val=driver_id)]
    )


def _write(
    store: HazelcastOnlineStore,
    config: RepoConfig,
    table: MagicMock,
    rows: List[Tuple[int, Dict[str, int], datetime]],
) -> None:
    data: List[
        Tuple[EntityKeyProto, Dict[str, ValueProto], datetime, Optional[datetime]]
    ] = [
        (
            _entity_key(driver_id),
            {name: ValueProto(int64_val=v) for name, v in values.items()},
            ts,
            None,
        )
        for driver_id, values, ts in rows
    ]
    store.online_write_batch(config, table, data, None)


TS = datetime(2024, 1, 1, 12, 30, tzinfo=timezone.utc)


def test_online_read_returns_values_and_event_timestamp(
    store: HazelcastOnlineStore, config: RepoConfig, table: MagicMock
) -> None:
    _write(store, config, table, [(1, {"trips": 10, "rating": 4}, TS)])

    [(read_ts, values)] = store.online_read(
        config, table, [_entity_key(1)], requested_features=["trips", "rating"]
    )

    assert values == {
        "trips": ValueProto(int64_val=10),
        "rating": ValueProto(int64_val=4),
    }
    assert read_ts == TS


def test_online_read_skips_a_feature_missing_for_an_existing_entity(
    store: HazelcastOnlineStore, config: RepoConfig, table: MagicMock
) -> None:
    # The entity was written before "rating" was added to the feature view.
    _write(store, config, table, [(1, {"trips": 10}, TS)])

    [(read_ts, values)] = store.online_read(
        config, table, [_entity_key(1)], requested_features=["trips", "rating"]
    )

    # The stored feature is returned; the missing one is left out so Feast
    # reports it as not found, instead of the whole read raising KeyError.
    assert values == {"trips": ValueProto(int64_val=10)}
    assert read_ts == TS


def test_online_read_stays_aligned_with_missing_and_repeated_entities(
    store: HazelcastOnlineStore, config: RepoConfig, table: MagicMock
) -> None:
    _write(store, config, table, [(1, {"trips": 10}, TS), (3, {"trips": 30}, TS)])

    result = store.online_read(
        config,
        table,
        [_entity_key(1), _entity_key(2), _entity_key(3), _entity_key(1)],
        requested_features=["trips"],
    )

    # One result per requested key, in request order.
    assert len(result) == 4
    assert result[0][1] == {"trips": ValueProto(int64_val=10)}
    assert result[1] == (None, None)
    assert result[2][1] == {"trips": ValueProto(int64_val=30)}
    assert result[3][1] == {"trips": ValueProto(int64_val=10)}


def test_online_read_reports_the_latest_feature_timestamp(
    store: HazelcastOnlineStore, config: RepoConfig, table: MagicMock
) -> None:
    # "rating" was materialized first, "trips" later.
    later = datetime(2024, 1, 2, 8, 0, tzinfo=timezone.utc)
    _write(store, config, table, [(1, {"rating": 4}, TS)])
    _write(store, config, table, [(1, {"trips": 10}, later)])

    [(read_ts, values)] = store.online_read(
        config, table, [_entity_key(1)], requested_features=["trips", "rating"]
    )

    assert values == {
        "trips": ValueProto(int64_val=10),
        "rating": ValueProto(int64_val=4),
    }
    assert read_ts == later


def test_online_read_with_no_entities_skips_the_lookup(
    store: HazelcastOnlineStore, config: RepoConfig, table: MagicMock
) -> None:
    fake_map = store._get_client(config.online_store).get_map("unused")
    fake_map.get_all = MagicMock(wraps=fake_map.get_all)

    assert store.online_read(config, table, [], requested_features=["trips"]) == []
    fake_map.get_all.assert_not_called()


def test_online_write_batch_does_not_overwrite_newer_value(
    store: HazelcastOnlineStore, config: RepoConfig, table: MagicMock
) -> None:
    newer = datetime(2024, 1, 1, 12, 0, tzinfo=timezone.utc)
    older = datetime(2024, 1, 1, 11, 0, tzinfo=timezone.utc)

    _write(store, config, table, [(1, {"trips": 10}, newer)])
    _write(store, config, table, [(1, {"trips": 5}, older)])

    [(read_ts, values)] = store.online_read(
        config, table, [_entity_key(1)], requested_features=["trips"]
    )
    assert values == {"trips": ValueProto(int64_val=10)}
    assert read_ts == newer


def test_online_write_batch_keeps_latest_row_within_same_batch(
    store: HazelcastOnlineStore, config: RepoConfig, table: MagicMock
) -> None:
    newer = datetime(2024, 1, 1, 12, 0, tzinfo=timezone.utc)
    older = datetime(2024, 1, 1, 7, 0, tzinfo=timezone.utc)

    _write(
        store,
        config,
        table,
        [(1, {"trips": 20}, newer), (1, {"trips": 1}, older)],
    )

    [(read_ts, values)] = store.online_read(
        config, table, [_entity_key(1)], requested_features=["trips"]
    )
    assert values == {"trips": ValueProto(int64_val=20)}
    assert read_ts == newer


def test_online_write_batch_overwrites_equal_timestamp(
    store: HazelcastOnlineStore, config: RepoConfig, table: MagicMock
) -> None:
    _write(store, config, table, [(1, {"trips": 10}, TS)])
    _write(store, config, table, [(1, {"trips": 42}, TS)])

    [(read_ts, values)] = store.online_read(
        config, table, [_entity_key(1)], requested_features=["trips"]
    )
    assert values == {"trips": ValueProto(int64_val=42)}
    assert read_ts == TS


def test_online_write_batch_checks_features_independently(
    store: HazelcastOnlineStore, config: RepoConfig, table: MagicMock
) -> None:
    t1 = datetime(2024, 1, 1, 10, 0, tzinfo=timezone.utc)
    t2 = datetime(2024, 1, 1, 11, 0, tzinfo=timezone.utc)
    t3 = datetime(2024, 1, 1, 12, 0, tzinfo=timezone.utc)

    _write(store, config, table, [(1, {"trips": 10}, t3), (1, {"rating": 3}, t1)])
    _write(store, config, table, [(1, {"trips": 1, "rating": 5}, t2)])

    [(read_ts, values)] = store.online_read(
        config, table, [_entity_key(1)], requested_features=["trips", "rating"]
    )
    assert values == {
        "trips": ValueProto(int64_val=10),
        "rating": ValueProto(int64_val=5),
    }
    assert read_ts == t3


def test_online_write_batch_interleaved_stale_writer_does_not_overwrite(
    store: HazelcastOnlineStore, config: RepoConfig, table: MagicMock
) -> None:
    t10 = datetime(2024, 1, 1, 10, 0, tzinfo=timezone.utc)
    t15 = datetime(2024, 1, 1, 15, 0, tzinfo=timezone.utc)
    t20 = datetime(2024, 1, 1, 20, 0, tzinfo=timezone.utc)

    _write(store, config, table, [(1, {"trips": 10}, t10)])

    fake_map = store._get_client(config.online_store).get_map("unused")
    # Simulate a second worker committing t20 after this worker read t10
    # in get_all, right before this worker attempts replace_if_same for t15.
    fake_map.on_before_write = lambda: _write(
        store, config, table, [(1, {"trips": 20}, t20)]
    )
    _write(store, config, table, [(1, {"trips": 15}, t15)])

    [(read_ts, values)] = store.online_read(
        config, table, [_entity_key(1)], requested_features=["trips"]
    )
    assert values == {"trips": ValueProto(int64_val=20)}
    assert read_ts == t20


def test_online_write_batch_interleaved_newer_writer_retries_and_commits(
    store: HazelcastOnlineStore, config: RepoConfig, table: MagicMock
) -> None:
    t10 = datetime(2024, 1, 1, 10, 0, tzinfo=timezone.utc)
    t15 = datetime(2024, 1, 1, 15, 0, tzinfo=timezone.utc)
    t20 = datetime(2024, 1, 1, 20, 0, tzinfo=timezone.utc)

    _write(store, config, table, [(1, {"trips": 10}, t10)])

    fake_map = store._get_client(config.online_store).get_map("unused")
    # Another worker commits t15 first; this worker's t20 CAS fails once,
    # re-reads t15, and retries to commit t20.
    fake_map.on_before_write = lambda: _write(
        store, config, table, [(1, {"trips": 15}, t15)]
    )
    _write(store, config, table, [(1, {"trips": 20}, t20)])

    [(read_ts, values)] = store.online_read(
        config, table, [_entity_key(1)], requested_features=["trips"]
    )
    assert values == {"trips": ValueProto(int64_val=20)}
    assert read_ts == t20


def test_online_write_batch_interleaved_insert_race_keeps_newer_entry(
    store: HazelcastOnlineStore, config: RepoConfig, table: MagicMock
) -> None:
    t15 = datetime(2024, 1, 1, 15, 0, tzinfo=timezone.utc)
    t20 = datetime(2024, 1, 1, 20, 0, tzinfo=timezone.utc)

    fake_map = store._get_client(config.online_store).get_map("unused")
    # Map is empty when this worker calls get_all, then another worker inserts
    # t20 before this worker's put_if_absent for t15 runs.
    fake_map.on_before_write = lambda: _write(
        store, config, table, [(1, {"trips": 20}, t20)]
    )
    _write(store, config, table, [(1, {"trips": 15}, t15)])

    [(read_ts, values)] = store.online_read(
        config, table, [_entity_key(1)], requested_features=["trips"]
    )
    assert values == {"trips": ValueProto(int64_val=20)}
    assert read_ts == t20


def test_online_write_batch_preserves_ttl_on_conditional_replace(
    store: HazelcastOnlineStore, table: MagicMock
) -> None:
    ttl_config = RepoConfig(
        registry="dummy_registry.db",
        project="test_project",
        provider="local",
        entity_key_serialization_version=3,
        online_store=HazelcastOnlineStoreConfig(key_ttl_seconds=60),
    )
    t10 = datetime(2024, 1, 1, 10, 0, tzinfo=timezone.utc)
    t20 = datetime(2024, 1, 1, 20, 0, tzinfo=timezone.utc)

    _write(store, ttl_config, table, [(1, {"trips": 10}, t10)])
    _write(store, ttl_config, table, [(1, {"trips": 20}, t20)])

    fake_map = store._get_client(ttl_config.online_store).get_map("unused")
    assert list(fake_map.ttls.values()) == [60]
