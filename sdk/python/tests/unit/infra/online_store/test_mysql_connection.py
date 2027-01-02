"""Unit tests for how the MySQL online store hands out connections."""

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from unittest.mock import MagicMock

import pytest

from feast.repo_config import RegistryConfig, RepoConfig

pymysql = pytest.importorskip("pymysql")

from feast.infra.online_stores.mysql_online_store.mysql import (  # noqa: E402
    MySQLOnlineStore,
)


def _config(batch_write: bool = False, **online_store: int) -> RepoConfig:
    return RepoConfig(
        project="proj",
        provider="local",
        registry=RegistryConfig(path="registry.db"),
        online_store={"type": "mysql", "batch_write": batch_write, **online_store},
        entity_key_serialization_version=3,
    )


@pytest.fixture
def connect(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    connect = MagicMock(side_effect=lambda **_: MagicMock())
    monkeypatch.setattr(pymysql, "connect", connect)
    return connect


def test_threads_do_not_share_a_connection(connect: MagicMock) -> None:
    store = MySQLOnlineStore()
    config = _config()
    both_running = Barrier(2, timeout=10)

    def get_twice(_):
        first = store._get_conn(config)
        both_running.wait()
        return first, store._get_conn(config)

    with ThreadPoolExecutor(2) as pool:
        (a, a_again), (b, b_again) = pool.map(get_twice, range(2))

    assert a is a_again
    assert b is b_again
    assert a is not b
    assert connect.call_count == 2


def test_stores_do_not_share_a_connection(connect: MagicMock) -> None:
    config = _config()

    assert MySQLOnlineStore()._get_conn(config) is not MySQLOnlineStore()._get_conn(
        config
    )


@pytest.mark.parametrize("batch_write", [False, True])
def test_reuse_ends_the_open_transaction_without_autocommit(
    connect: MagicMock, batch_write: bool
) -> None:
    store = MySQLOnlineStore()
    config = _config(batch_write)

    conn = store._get_conn(config)
    assert connect.call_args.kwargs["autocommit"] is not batch_write
    conn.rollback.assert_not_called()

    assert store._get_conn(config) is conn
    assert conn.rollback.call_count == int(batch_write)


def test_timeouts_have_no_limit_by_default(connect: MagicMock) -> None:
    MySQLOnlineStore()._get_conn(_config())

    assert connect.call_args.kwargs["read_timeout"] is None
    assert connect.call_args.kwargs["write_timeout"] is None


def test_timeouts_are_passed_on(connect: MagicMock) -> None:
    MySQLOnlineStore()._get_conn(_config(read_timeout=5, write_timeout=7))

    assert connect.call_args.kwargs["read_timeout"] == 5
    assert connect.call_args.kwargs["write_timeout"] == 7
