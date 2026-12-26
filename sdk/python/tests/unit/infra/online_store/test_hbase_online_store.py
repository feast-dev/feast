from datetime import datetime, timezone
from typing import Dict, List, Optional, Tuple
from unittest.mock import MagicMock, patch

import pytest

pytest.importorskip("happybase", reason="happybase not installed")

from feast.infra.online_stores.hbase_online_store.hbase import (  # noqa: E402
    HbaseOnlineStore,
    HbaseOnlineStoreConfig,
)
from feast.protos.feast.types.EntityKey_pb2 import (  # noqa: E402
    EntityKey as EntityKeyProto,
)
from feast.protos.feast.types.Value_pb2 import Value as ValueProto  # noqa: E402
from feast.repo_config import RepoConfig  # noqa: E402


class _FakeBatch:
    def __init__(self, table: Dict[bytes, Dict[bytes, bytes]]):
        self._table = table

    def put(self, row_key: bytes, data: Dict[str, bytes]) -> None:
        row = self._table.setdefault(row_key, {})
        for column, value in data.items():
            row[column.encode("utf-8")] = value

    def send(self) -> None:
        pass


class _FakeHBaseConnector:
    """Mimics HBaseConnector on top of an in-memory dict.

    Like the HBase Thrift server, ``rows`` only returns the rows that exist,
    so a lookup for a missing key produces no entry at all.
    """

    tables: Dict[str, Dict[bytes, Dict[bytes, bytes]]] = {}

    def __init__(self, pool=None):
        pass

    def batch(self, table_name: str) -> _FakeBatch:
        return _FakeBatch(self.tables.setdefault(table_name, {}))

    def rows(
        self, table_name: str, row_keys: List[bytes]
    ) -> List[Tuple[bytes, Dict[bytes, bytes]]]:
        table = self.tables.get(table_name, {})
        return [(key, dict(table[key])) for key in row_keys if key in table]


@pytest.fixture
def config() -> RepoConfig:
    return RepoConfig(
        registry="dummy_registry.db",
        project="test_project",
        provider="local",
        entity_key_serialization_version=3,
        online_store=HbaseOnlineStoreConfig(host="localhost", port="9090"),
    )


@pytest.fixture
def table() -> MagicMock:
    table = MagicMock()
    table.name = "driver_stats"
    return table


@pytest.fixture
def store():
    _FakeHBaseConnector.tables = {}
    store = HbaseOnlineStore()
    with (
        patch.object(store, "_get_conn", return_value=MagicMock()),
        patch(
            "feast.infra.online_stores.hbase_online_store.hbase.HBaseConnector",
            _FakeHBaseConnector,
        ),
    ):
        yield store


def _entity_key(driver_id: int) -> EntityKeyProto:
    return EntityKeyProto(
        join_keys=["driver_id"], entity_values=[ValueProto(int64_val=driver_id)]
    )


def _write(
    store: HbaseOnlineStore,
    config: RepoConfig,
    table: MagicMock,
    rows: List[Tuple[int, int, datetime]],
) -> None:
    data: List[
        Tuple[EntityKeyProto, Dict[str, ValueProto], datetime, Optional[datetime]]
    ] = [
        (_entity_key(driver_id), {"trips": ValueProto(int64_val=trips)}, ts, None)
        for driver_id, trips, ts in rows
    ]
    store.online_write_batch(config, table, data, None)


def test_online_read_keeps_results_aligned_with_missing_entities(
    store: HbaseOnlineStore, config: RepoConfig, table: MagicMock
) -> None:
    ts = datetime(2024, 1, 1, tzinfo=timezone.utc)
    _write(store, config, table, [(1, 10, ts), (3, 30, ts)])

    result = store.online_read(
        config,
        table,
        [_entity_key(1), _entity_key(2), _entity_key(3)],
        requested_features=["trips"],
    )

    # One result per requested entity key, in request order, with
    # (None, None) for the key that has no row.
    assert len(result) == 3
    assert result[0][1] == {"trips": ValueProto(int64_val=10)}
    assert result[1] == (None, None)
    assert result[2][1] == {"trips": ValueProto(int64_val=30)}


def test_online_read_returns_event_timestamp(
    store: HbaseOnlineStore, config: RepoConfig, table: MagicMock
) -> None:
    ts = datetime(2024, 1, 1, 12, 30, tzinfo=timezone.utc)
    _write(store, config, table, [(1, 10, ts)])

    [(read_ts, values)] = store.online_read(
        config, table, [_entity_key(1)], requested_features=["trips"]
    )

    assert values == {"trips": ValueProto(int64_val=10)}
    assert read_ts == ts


def _write_features(
    store: HbaseOnlineStore,
    config: RepoConfig,
    table: MagicMock,
    driver_id: int,
    features: Dict[str, ValueProto],
    ts: datetime,
    created_ts: Optional[datetime] = None,
) -> None:
    store.online_write_batch(
        config, table, [(_entity_key(driver_id), features, ts, created_ts)], None
    )


def test_online_read_without_requested_features_returns_all_features(
    store: HbaseOnlineStore, config: RepoConfig, table: MagicMock
) -> None:
    # Online tiling reads its tiles with requested_features=None.
    ts = datetime(2024, 1, 1, tzinfo=timezone.utc)
    created_ts = datetime(2024, 1, 2, tzinfo=timezone.utc)
    features = {
        "trips": ValueProto(int64_val=10),
        "rating": ValueProto(double_val=4.5),
    }
    _write_features(store, config, table, 1, features, ts, created_ts)

    result = store.online_read(
        config, table, [_entity_key(1), _entity_key(2)], requested_features=None
    )

    # The timestamp columns are not features.
    assert result == [(ts, features), (None, None)]


def test_online_read_returns_only_requested_features(
    store: HbaseOnlineStore, config: RepoConfig, table: MagicMock
) -> None:
    ts = datetime(2024, 1, 1, tzinfo=timezone.utc)
    _write_features(
        store,
        config,
        table,
        1,
        {"trips": ValueProto(int64_val=10), "rating": ValueProto(double_val=4.5)},
        ts,
        datetime(2024, 1, 2, tzinfo=timezone.utc),
    )

    [(read_ts, values)] = store.online_read(
        config, table, [_entity_key(1)], requested_features=["rating", "missing"]
    )

    assert values == {"rating": ValueProto(double_val=4.5)}
    assert read_ts == ts


def test_online_write_batch_does_not_overwrite_newer_value(
    store: HbaseOnlineStore, config: RepoConfig, table: MagicMock
) -> None:
    newer = datetime(2024, 1, 1, 12, 0, tzinfo=timezone.utc)
    older = datetime(2024, 1, 1, 11, 0, tzinfo=timezone.utc)

    _write(store, config, table, [(1, 10, newer)])
    _write(store, config, table, [(1, 5, older)])

    [(read_ts, values)] = store.online_read(
        config, table, [_entity_key(1)], requested_features=["trips"]
    )
    assert values == {"trips": ValueProto(int64_val=10)}
    assert read_ts == newer


def test_online_write_batch_keeps_latest_row_within_same_batch(
    store: HbaseOnlineStore, config: RepoConfig, table: MagicMock
) -> None:
    newer = datetime(2024, 1, 1, 12, 0, tzinfo=timezone.utc)
    older = datetime(2024, 1, 1, 7, 0, tzinfo=timezone.utc)

    _write(store, config, table, [(1, 20, newer), (1, 1, older)])

    [(read_ts, values)] = store.online_read(
        config, table, [_entity_key(1)], requested_features=["trips"]
    )
    assert values == {"trips": ValueProto(int64_val=20)}
    assert read_ts == newer


def test_online_write_batch_overwrites_equal_timestamp(
    store: HbaseOnlineStore, config: RepoConfig, table: MagicMock
) -> None:
    ts = datetime(2024, 1, 1, 12, 0, tzinfo=timezone.utc)

    _write(store, config, table, [(1, 10, ts)])
    _write(store, config, table, [(1, 42, ts)])

    [(read_ts, values)] = store.online_read(
        config, table, [_entity_key(1)], requested_features=["trips"]
    )
    assert values == {"trips": ValueProto(int64_val=42)}
    assert read_ts == ts
