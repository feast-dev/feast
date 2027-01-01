"""Local engine adapter for the shared incremental join contract."""

from unittest.mock import MagicMock

import pyarrow as pa
import pytest

from feast.infra.compute_engines.backends.pandas_backend import PandasBackend
from feast.infra.compute_engines.dag.context import ColumnInfo, ExecutionContext
from feast.infra.compute_engines.dag.node import DAGNode
from feast.infra.compute_engines.dag.plan import ExecutionPlan
from feast.infra.compute_engines.local.arrow_table_value import ArrowTableValue
from feast.infra.compute_engines.local.nodes import LocalJoinNode
from tests.unit.infra.compute_engines.contract.join_contract import (
    IncrementalJoinContract,
)


class Source(DAGNode):
    def __init__(self, name, rows):
        super().__init__(name)
        self.rows = rows

    def execute(self, context):
        return ArrowTableValue(pa.Table.from_pylist(self.rows))


class LocalAdapter:
    def __init__(self, initial):
        left, right, extra = (
            Source(name, initial[name]) for name in ("left", "right", "extra")
        )
        backend = PandasBackend()
        first = LocalJoinNode(
            "first", ColumnInfo(["key"], [], "ts", None), backend, inputs=[left, right]
        )
        second = LocalJoinNode(
            "second",
            ColumnInfo(["right_id"], [], "ts", None),
            backend,
            inputs=[first, extra],
        )
        self.plan = ExecutionPlan([left, right, extra, first, second])
        self.context = ExecutionContext(
            project="test",
            repo_config=MagicMock(),
            offline_store=MagicMock(),
            online_store=MagicMock(),
            entity_defs=[],
        )
        self.plan.initialize_incremental(
            self.context,
            {
                "left": ("left_id",),
                "right": ("right_id",),
                "extra": ("extra_id",),
                "first": ("left_id", "right_id"),
                "second": ("left_id", "right_id", "extra_id"),
            },
        )

    def apply(self, changes):
        return self.plan.execute_incremental(self.context, {changes.source: changes})

    def rows(self):
        return sorted(
            self.plan.incremental_result(self.context).rows.values(),
            key=lambda row: (row["left_id"], row["right_id"], row["extra_id"]),
        )


class TestLocalIncrementalJoinContract(IncrementalJoinContract):
    @pytest.fixture
    def join_adapter(self):
        return LocalAdapter
