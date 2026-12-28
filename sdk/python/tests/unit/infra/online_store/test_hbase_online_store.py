import struct
from datetime import datetime, timezone
from typing import Callable, Dict, List, Optional, Tuple
from unittest.mock import MagicMock, patch

import pytest

pytest.importorskip("happybase", reason="happybase not installed")

from happybase.batch import Mutation  # noqa: E402

from feast.infra.online_stores.hbase_online_store.hbase import (  # noqa: E402
    HbaseOnlineStore,
    HbaseOnlineStoreConfig,
)
from feast.infra.utils.hbase_utils import (  # noqa: E402
    HBaseConnector,
    HbaseConstants,
)
from feast.protos.feast.types.EntityKey_pb2 import (  # noqa: E402
    EntityKey as EntityKeyProto,
)
from feast.protos.feast.types.Value_pb2 import Value as ValueProto  # noqa: E402
from feast.repo_config import RepoConfig  # noqa: E402


class _FakeHBaseConnector:
    """Mimics HBaseConnector on top of an in-memory dict with atomic check_and_put.

    Like the HBase Thrift server, ``rows`` only returns the rows that exist,
    so a lookup for a missing key produces no entry at all, and ``check_and_put``
    atomically verifies the expected column bytes (or absence when ``None``).
    """

    tables: Dict[str, Dict[bytes, Dict[bytes, bytes]]] = {}
    on_before_check_and_put: Optional[Callable[[], None]] = None

    def __init__(self, pool=None):
        pass

    def check_and_put(
        self,
        table_name: str,
        row_key: bytes,
        column: bytes,
        expected_value: Optional[bytes],
        value: bytes,
    ) -> bool:
        if _FakeHBaseConnector.on_before_check_and_put is not None:
            hook = _FakeHBaseConnector.on_before_check_and_put
            _FakeHBaseConnector.on_before_check_and_put = None
            hook()
        table = self.tables.setdefault(table_name, {})
        row = table.get(row_key)
        current = row.get(column) if row is not None else None
        if current != expected_value:
            return False
        table.setdefault(row_key, {})[column] = value
        return True

    def row(self, table_name: str, row_key: bytes) -> Dict[bytes, bytes]:
        table = self.tables.get(table_name, {})
        return dict(table.get(row_key, {}))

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
    _FakeHBaseConnector.on_before_check_and_put = None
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


def test_online_write_batch_interleaved_stale_writer_does_not_overwrite(
    store: HbaseOnlineStore, config: RepoConfig, table: MagicMock
) -> None:
    t10 = datetime(2024, 1, 1, 10, 0, tzinfo=timezone.utc)
    t15 = datetime(2024, 1, 1, 15, 0, tzinfo=timezone.utc)
    t20 = datetime(2024, 1, 1, 20, 0, tzinfo=timezone.utc)

    _write(store, config, table, [(1, 10, t10)])

    # Simulate a second worker committing t20 after this worker read t10,
    # right before this worker attempts check_and_put for t15.
    _FakeHBaseConnector.on_before_check_and_put = lambda: _write(
        store, config, table, [(1, 20, t20)]
    )
    _write(store, config, table, [(1, 15, t15)])

    [(read_ts, values)] = store.online_read(
        config, table, [_entity_key(1)], requested_features=["trips"]
    )
    assert values == {"trips": ValueProto(int64_val=20)}
    assert read_ts == t20


def test_online_write_batch_interleaved_newer_writer_retries_and_commits(
    store: HbaseOnlineStore, config: RepoConfig, table: MagicMock
) -> None:
    t10 = datetime(2024, 1, 1, 10, 0, tzinfo=timezone.utc)
    t15 = datetime(2024, 1, 1, 15, 0, tzinfo=timezone.utc)
    t20 = datetime(2024, 1, 1, 20, 0, tzinfo=timezone.utc)

    _write(store, config, table, [(1, 10, t10)])

    _FakeHBaseConnector.on_before_check_and_put = lambda: _write(
        store, config, table, [(1, 15, t15)]
    )
    _write(store, config, table, [(1, 20, t20)])

    [(read_ts, values)] = store.online_read(
        config, table, [_entity_key(1)], requested_features=["trips"]
    )
    assert values == {"trips": ValueProto(int64_val=20)}
    assert read_ts == t20


def test_legacy_server_timestamped_row_reads_and_updates_safely(
    store: HbaseOnlineStore, config: RepoConfig, table: MagicMock
) -> None:
    jan = datetime(2024, 1, 15, 12, 0, tzinfo=timezone.utc)
    dec_prev = datetime(2023, 12, 15, 12, 0, tzinfo=timezone.utc)
    feb = datetime(2024, 2, 15, 12, 0, tzinfo=timezone.utc)

    # Seed a legacy row written before this change (individual feature columns
    # and default:event_ts, no default:_feast_row column, server ingestion time).
    table_name = store._table_id(config.project, table)
    row_key = store._hbase_row_key(
        _entity_key(1), feature_view_name=table.name, config=config
    )
    _FakeHBaseConnector.tables[table_name] = {
        row_key: {
            HbaseConstants.get_col_from_feature("trips").encode("utf-8"): ValueProto(
                int64_val=10
            ).SerializeToString(),
            HbaseConstants.get_col_from_feature("rating").encode("utf-8"): ValueProto(
                double_val=4.5
            ).SerializeToString(),
            HbaseConstants.DEFAULT_EVENT_TS.encode("utf-8"): struct.pack(
                ">L", int(jan.timestamp())
            ),
        }
    }

    # Unmodified legacy row still reads normally.
    [(read_ts, values)] = store.online_read(
        config, table, [_entity_key(1)], requested_features=["trips", "rating"]
    )
    assert read_ts == jan
    assert values == {
        "trips": ValueProto(int64_val=10),
        "rating": ValueProto(double_val=4.5),
    }

    # Older write does not overwrite the legacy row.
    _write(store, config, table, [(1, 1, dec_prev)])
    [(read_ts, values)] = store.online_read(
        config, table, [_entity_key(1)], requested_features=["trips", "rating"]
    )
    assert read_ts == jan
    assert values == {
        "trips": ValueProto(int64_val=10),
        "rating": ValueProto(double_val=4.5),
    }

    # Newer write upgrades the row atomically and preserves untouched legacy features.
    _write(store, config, table, [(1, 25, feb)])
    [(read_ts, values)] = store.online_read(
        config, table, [_entity_key(1)], requested_features=["trips", "rating"]
    )
    assert read_ts == feb
    assert values == {
        "trips": ValueProto(int64_val=25),
        "rating": ValueProto(double_val=4.5),
    }


def test_legacy_row_interleaved_writers_keep_newer_event(
    store: HbaseOnlineStore, config: RepoConfig, table: MagicMock
) -> None:
    jan = datetime(2024, 1, 15, 12, 0, tzinfo=timezone.utc)
    feb = datetime(2024, 2, 15, 12, 0, tzinfo=timezone.utc)
    mar = datetime(2024, 3, 15, 12, 0, tzinfo=timezone.utc)

    table_name = store._table_id(config.project, table)
    row_key = store._hbase_row_key(
        _entity_key(1), feature_view_name=table.name, config=config
    )
    _FakeHBaseConnector.tables[table_name] = {
        row_key: {
            HbaseConstants.get_col_from_feature("trips").encode("utf-8"): ValueProto(
                int64_val=10
            ).SerializeToString(),
            HbaseConstants.DEFAULT_EVENT_TS.encode("utf-8"): struct.pack(
                ">L", int(jan.timestamp())
            ),
        }
    }

    # Both workers read the legacy row; the March writer wins check_and_put
    # first, so the February writer retries, sees March, and backs off.
    _FakeHBaseConnector.on_before_check_and_put = lambda: _write(
        store, config, table, [(1, 30, mar)]
    )
    _write(store, config, table, [(1, 20, feb)])

    [(read_ts, values)] = store.online_read(
        config, table, [_entity_key(1)], requested_features=["trips"]
    )
    assert read_ts == mar
    assert values == {"trips": ValueProto(int64_val=30)}


def test_online_write_batch_merges_disjoint_partial_updates_for_same_entity(
    store: HbaseOnlineStore, config: RepoConfig, table: MagicMock
) -> None:
    t1 = datetime(2024, 1, 1, 10, 0, tzinfo=timezone.utc)
    t2 = datetime(2024, 1, 1, 12, 0, tzinfo=timezone.utc)

    store.online_write_batch(
        config,
        table,
        [
            (_entity_key(1), {"trips": ValueProto(int64_val=10)}, t1, None),
            (_entity_key(1), {"rating": ValueProto(double_val=4.5)}, t2, None),
        ],
        None,
    )

    [(read_ts, values)] = store.online_read(
        config, table, [_entity_key(1)], requested_features=["trips", "rating"]
    )
    assert read_ts == t2
    assert values == {
        "trips": ValueProto(int64_val=10),
        "rating": ValueProto(double_val=4.5),
    }


def test_online_write_batch_partial_updates_skip_entries_older_than_stored_row(
    store: HbaseOnlineStore, config: RepoConfig, table: MagicMock
) -> None:
    t1 = datetime(2024, 1, 1, 10, 0, tzinfo=timezone.utc)
    t15 = datetime(2024, 1, 1, 15, 0, tzinfo=timezone.utc)
    t20 = datetime(2024, 1, 1, 20, 0, tzinfo=timezone.utc)

    # Row already has trips=99 at t15.
    _write(store, config, table, [(1, 99, t15)])

    # A single batch carries a stale t1 update for trips and a newer t20 update
    # for rating. The stale t1 entry must not overwrite trips=99 while rating
    # at t20 is still applied.
    store.online_write_batch(
        config,
        table,
        [
            (_entity_key(1), {"trips": ValueProto(int64_val=10)}, t1, None),
            (_entity_key(1), {"rating": ValueProto(double_val=4.5)}, t20, None),
        ],
        None,
    )

    [(read_ts, values)] = store.online_read(
        config, table, [_entity_key(1)], requested_features=["trips", "rating"]
    )
    assert read_ts == t20
    assert values == {
        "trips": ValueProto(int64_val=99),
        "rating": ValueProto(double_val=4.5),
    }


def test_online_write_batch_interleaved_partial_batch_drops_stale_entry_on_retry(
    store: HbaseOnlineStore, config: RepoConfig, table: MagicMock
) -> None:
    t10 = datetime(2024, 1, 1, 10, 0, tzinfo=timezone.utc)
    t15 = datetime(2024, 1, 1, 15, 0, tzinfo=timezone.utc)
    t20 = datetime(2024, 1, 1, 20, 0, tzinfo=timezone.utc)
    t25 = datetime(2024, 1, 1, 22, 0, tzinfo=timezone.utc)

    _write(store, config, table, [(1, 10, t10)])

    # Worker B commits trips=20 at t20 right before Worker A's check_and_put.
    # Worker A retries, drops its t15 trips update, and merges rating=4.5 at t25.
    _FakeHBaseConnector.on_before_check_and_put = lambda: _write(
        store, config, table, [(1, 20, t20)]
    )
    store.online_write_batch(
        config,
        table,
        [
            (_entity_key(1), {"trips": ValueProto(int64_val=15)}, t15, None),
            (_entity_key(1), {"rating": ValueProto(double_val=4.5)}, t25, None),
        ],
        None,
    )

    [(read_ts, values)] = store.online_read(
        config, table, [_entity_key(1)], requested_features=["trips", "rating"]
    )
    assert read_ts == t25
    assert values == {
        "trips": ValueProto(int64_val=20),
        "rating": ValueProto(double_val=4.5),
    }


def test_hbase_connector_check_and_put_calls_thrift_client() -> None:
    mock_conn = MagicMock()
    mock_conn.table.return_value.name = b"test_project:driver_stats"
    mock_conn.client.checkAndPut.return_value = True
    mock_pool = MagicMock()
    mock_pool.connection.return_value.__enter__.return_value = mock_conn

    connector = HBaseConnector(pool=mock_pool)
    ok = connector.check_and_put(
        "test_project:driver_stats",
        b"row1",
        b"default:_feast_row",
        None,
        b'{"event_ts":10,"features":{}}',
    )

    assert ok is True
    mock_conn.table.assert_called_once_with("test_project:driver_stats")
    mock_conn.client.checkAndPut.assert_called_once_with(
        b"test_project:driver_stats",
        b"row1",
        b"default:_feast_row",
        None,
        Mutation(
            isDelete=False,
            column=b"default:_feast_row",
            value=b'{"event_ts":10,"features":{}}',
        ),
        {},
    )
