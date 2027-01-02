"""Unit tests for single-view PostgreSQL online reads."""

import contextlib
from datetime import datetime, timedelta
from typing import List, Optional, Tuple
from unittest.mock import patch

import psycopg
import pytest

from feast import Entity, FeatureView
from feast.field import Field
from feast.infra.online_stores.postgres_online_store.postgres import (
    PostgreSQLOnlineStore,
)
from feast.protos.feast.types.EntityKey_pb2 import EntityKey as EntityKeyProto
from feast.protos.feast.types.Value_pb2 import Value as ValueProto
from feast.repo_config import RegistryConfig, RepoConfig
from feast.types import Int64
from feast.value_type import ValueType

DRIVER = Entity(name="driver", join_keys=["driver_id"], value_type=ValueType.INT64)
TS_A = datetime(2026, 1, 1, 12, 0, 0)
TS_B = datetime(2026, 1, 2, 12, 0, 0)


def _feature_view() -> FeatureView:
    return FeatureView(
        name="driver_stats",
        entities=[DRIVER],
        ttl=timedelta(days=1),
        schema=[
            Field(name="feat_a", dtype=Int64),
            Field(name="feat_b", dtype=Int64),
        ],
    )


def _config() -> RepoConfig:
    return RepoConfig(
        project="proj",
        provider="local",
        registry=RegistryConfig(path="registry.db"),
        online_store={
            "type": "postgres",
            "host": "localhost",
            "port": 5432,
            "database": "test",
            "db_schema": "public",
            "user": "root",
            "password": "test",  # pragma: allowlist secret
        },
        entity_key_serialization_version=3,
    )


def _key(driver_id: int) -> EntityKeyProto:
    return EntityKeyProto(
        join_keys=["driver_id"],
        entity_values=[ValueProto(int64_val=driver_id)],
    )


def _check_placeholders(query, params) -> str:
    statement = query.as_string(None)
    expected = statement.count("%s")
    actual = 0 if params is None else len(params)
    if expected != actual:
        raise psycopg.ProgrammingError(
            f"the query has {expected} placeholder(s) but {actual} parameter(s) were passed"
        )
    return statement


class _StrictCursor:
    def __init__(self, rows: List[Tuple], executed: List[Tuple[str, Tuple]]):
        self._rows = rows
        self._executed = executed

    def execute(self, query, params=None):
        statement = _check_placeholders(query, params)
        self._executed.append((statement, params))

    def fetchall(self):
        return list(self._rows)

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


class _StrictAsyncCursor:
    def __init__(self, rows: List[Tuple], executed: List[Tuple[str, Tuple]]):
        self._rows = rows
        self._executed = executed

    async def execute(self, query, params=None):
        statement = _check_placeholders(query, params)
        self._executed.append((statement, params))

    async def fetchall(self):
        return list(self._rows)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False


class _FakeConn:
    def __init__(self, cursor):
        self._cursor = cursor

    def cursor(self):
        return self._cursor


@contextlib.contextmanager
def _fake_conn(rows: List[Tuple], executed: List[Tuple[str, Tuple]]):
    yield _FakeConn(_StrictCursor(rows, executed))


@contextlib.asynccontextmanager
async def _fake_conn_async(rows: List[Tuple], executed: List[Tuple[str, Tuple]]):
    yield _FakeConn(_StrictAsyncCursor(rows, executed))


@pytest.mark.parametrize(
    ("requested", "exp_feature_filter", "exp_params"),
    [
        (["feat_a"], True, 2),
        (None, False, 1),
        ([], False, 1),
    ],
    ids=[
        "with_requested_features",
        "none_requested_features",
        "empty_requested_features",
    ],
)
def test_single_view_query_params_match_placeholders(
    requested: Optional[List[str]], exp_feature_filter: bool, exp_params: int
) -> None:
    store = PostgreSQLOnlineStore()
    config = _config()
    fv = _feature_view()
    keys = store._prepare_keys([_key(1)], config.entity_key_serialization_version)

    query, params = store._construct_query_and_params(config, fv, keys, requested)
    statement = _check_placeholders(query, params)
    where_clause = statement.split("WHERE")[1]

    assert ("feature_name" in where_clause) is exp_feature_filter
    assert len(params) == exp_params
    assert params[0] == keys


@pytest.mark.parametrize("requested", [None, [], ["feat_a"]])
def test_online_read_sync_and_async_execute_valid_parameter_tuple(
    requested: Optional[List[str]],
) -> None:
    import asyncio

    store = PostgreSQLOnlineStore()
    config = _config()
    fv = _feature_view()
    present = _key(7)
    missing = _key(8)
    present_bin = store._prepare_keys(
        [present], config.entity_key_serialization_version
    )[0]

    val_a = ValueProto(int64_val=42)
    val_b = ValueProto(int64_val=99)
    all_rows = [
        (present_bin, "feat_a", val_a.SerializeToString(), TS_A),
        (present_bin, "feat_b", val_b.SerializeToString(), TS_B),
    ]
    canned = [r for r in all_rows if not requested or r[1] in requested]
    expected_present = (
        (TS_A, {"feat_a": val_a})
        if requested
        else (TS_B, {"feat_a": val_a, "feat_b": val_b})
    )
    expected = [expected_present, (None, None), expected_present]

    sync_executed: List[Tuple[str, Tuple]] = []
    with patch.object(
        PostgreSQLOnlineStore,
        "_get_conn",
        lambda self, cfg, autocommit=False: _fake_conn(canned, sync_executed),
    ):
        sync_result = store.online_read(
            config, fv, [present, missing, present], requested
        )

    assert sync_result == expected
    assert len(sync_executed) == 1

    async_executed: List[Tuple[str, Tuple]] = []
    with patch.object(
        PostgreSQLOnlineStore,
        "_get_conn_async",
        lambda self, cfg, autocommit=False: _fake_conn_async(canned, async_executed),
    ):
        async_result = asyncio.run(
            store.online_read_async(config, fv, [present, missing, present], requested)
        )

    assert async_result == expected
    assert len(async_executed) == 1
