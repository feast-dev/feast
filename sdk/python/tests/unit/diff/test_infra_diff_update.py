import sqlite3
from contextlib import closing
from pathlib import Path
from unittest.mock import Mock, call, patch

import pytest

from feast.diff.infra_diff import diff_infra_protos
from feast.diff.property_diff import TransitionType
from feast.infra.infra_object import Infra
from feast.infra.online_stores.sqlite import SqliteTable


@patch("feast.infra.online_stores.sqlite._initialize_conn")
def test_infra_diff_update_applies_transitions_in_order(_: Mock) -> None:
    unchanged = SqliteTable(path="old.db", name="unchanged")
    current = Infra(
        [
            SqliteTable(path="old.db", name="to_delete"),
            SqliteTable(path="old.db", name="to_update"),
            unchanged,
        ]
    )
    desired = Infra(
        [
            SqliteTable(path="new.db", name="to_create"),
            SqliteTable(path="new.db", name="to_update"),
            unchanged,
        ]
    )
    infra_diff = diff_infra_protos(current.to_proto(), desired.to_proto())
    operations = Mock()
    with (
        patch.object(
            SqliteTable,
            "teardown",
            autospec=True,
            side_effect=lambda table: operations.teardown(table.name, table.path),
        ),
        patch.object(
            SqliteTable,
            "update",
            autospec=True,
            side_effect=lambda table: operations.update(table.name, table.path),
        ),
    ):
        infra_diff.update()

    assert operations.mock_calls == [
        call.update("to_create", "new.db"),
        call.teardown("to_delete", "old.db"),
        call.teardown("to_update", "old.db"),
        call.update("to_update", "new.db"),
    ]


def test_infra_diff_update_recreates_sqlite_table(tmp_path: Path) -> None:
    current = SqliteTable(path=str(tmp_path / "old.db"), name="test_table")
    desired = SqliteTable(path=str(tmp_path / "new.db"), name="test_table")
    with closing(current.conn), closing(desired.conn):
        current.update()
        infra_diff = diff_infra_protos(
            Infra([current]).to_proto(), Infra([desired]).to_proto()
        )
        assert [diff.transition_type for diff in infra_diff.infra_object_diffs] == [
            TransitionType.UPDATE
        ]

        infra_diff.update()

        with pytest.raises(sqlite3.OperationalError, match="no such table: test_table"):
            current.conn.execute("SELECT COUNT(*) FROM test_table")
        row_count = desired.conn.execute("SELECT COUNT(*) FROM test_table").fetchone()
        assert row_count == (0,)
