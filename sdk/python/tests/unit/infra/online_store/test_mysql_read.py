from __future__ import annotations

from datetime import datetime
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from feast.protos.feast.types.EntityKey_pb2 import EntityKey
from feast.protos.feast.types.Value_pb2 import Value

pytest.importorskip("pymysql")

from feast.infra.online_stores.mysql_online_store.mysql import (  # noqa: E402
    MySQLOnlineStore,
)


@pytest.mark.parametrize("requested", [None, ["a"], ["a", "missing"], ["missing"], []])
def test_read_projection(
    monkeypatch: pytest.MonkeyPatch, requested: list[str] | None
) -> None:
    store = MySQLOnlineStore()
    config = MagicMock(
        project="demo",
        registry=SimpleNamespace(enable_online_feature_view_versioning=False),
    )
    table = MagicMock()
    table.name = "stats"
    key = EntityKey(join_keys=["id"], entity_values=[Value(int64_val=7)])
    missing = EntityKey(join_keys=["id"], entity_values=[Value(int64_val=8)])
    ts = datetime(2026, 1, 1)
    value = Value(int64_val=42)
    conn = MagicMock()
    other_ts = datetime(2026, 1, 2)
    other = Value(int64_val=99)
    records = [
        ("a", value.SerializeToString(), ts),
        ("b", other.SerializeToString(), other_ts),
    ]
    conn.cursor.return_value.fetchall.side_effect = [records, [], records]
    monkeypatch.setattr(store, "_get_conn", lambda *_: conn)
    expected: tuple[datetime | None, dict[str, Value] | None]
    if requested is None:
        expected = (other_ts, {"a": value, "b": other})
    elif "a" in requested:
        expected = (ts, {"a": value})
    else:
        expected = (None, None)
    rows = store.online_read(config, table, [key, missing, key], requested)
    assert rows == [expected, (None, None), expected]
