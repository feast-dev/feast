"""Unit tests for batching MySQL online reads across feature views."""

from __future__ import annotations

import re
from datetime import datetime, timedelta
from typing import Any
from unittest.mock import patch

import pytest
from pydantic import ValidationError

pytest.importorskip("pymysql")

from feast import Entity, FeatureStore, FeatureView  # noqa: E402
from feast.field import Field  # noqa: E402
from feast.infra.key_encoding_utils import serialize_entity_key  # noqa: E402
from feast.infra.online_stores.mysql_online_store.mysql import (  # noqa: E402
    MySQLOnlineStore,
)
from feast.infra.online_stores.online_store import OnlineStore  # noqa: E402
from feast.protos.feast.serving.ServingService_pb2 import (  # noqa: E402
    FieldStatus,
    GetOnlineFeaturesResponse,
)
from feast.protos.feast.types.EntityKey_pb2 import (  # noqa: E402
    EntityKey as EntityKeyProto,
)
from feast.protos.feast.types.Value_pb2 import Value as ValueProto  # noqa: E402
from feast.repo_config import RegistryConfig, RepoConfig  # noqa: E402
from feast.types import Int64  # noqa: E402
from feast.value_type import ValueType  # noqa: E402

DRIVER = Entity(name="driver", join_keys=["driver_id"], value_type=ValueType.INT64)
CUSTOMER = Entity(
    name="customer", join_keys=["customer_id"], value_type=ValueType.INT64
)
JOIN_KEY_MAP = {"driver": "driver_id", "customer": "customer_id"}
TS = datetime(2026, 1, 1)
LATER = datetime(2026, 1, 2)


def _feature_view(name: str, *features: str, entity: Entity = DRIVER) -> FeatureView:
    return FeatureView(
        name=name,
        entities=[entity],
        ttl=timedelta(0),
        schema=[Field(name=feature, dtype=Int64) for feature in features],
    )


def _config(versioning: bool = False, registry: str = "registry.db", **online_store):
    return RepoConfig(
        project="proj",
        provider="local",
        registry=RegistryConfig(
            path=registry, enable_online_feature_view_versioning=versioning
        ),
        online_store={"type": "mysql", **online_store},
        entity_key_serialization_version=3,
    )


class _FakeMySQL:
    """Connection, cursor and server in one: answers the store's SELECTs.

    Tables map (entity key, feature name) to (value, event_ts), and come back in
    primary key order. Names compare case-insensitively, like MySQL's default
    collations.
    """

    def __init__(self) -> None:
        self.tables: dict[str, dict[tuple[str, str], tuple[bytes, datetime]]] = {}
        self.executed: list[str] = []
        self._rows: list[tuple] = []

    def put(self, table, join_key, entity_id, feature, value, ts=TS) -> None:
        key = serialize_entity_key(
            EntityKeyProto(
                join_keys=[join_key], entity_values=[ValueProto(int64_val=entity_id)]
            ),
            entity_key_serialization_version=3,
        ).hex()
        self.tables.setdefault(table, {})[(key, feature)] = (
            ValueProto(int64_val=value).SerializeToString(),
            ts,
        )

    def cursor(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def execute(self, query: str, params=()) -> None:
        self.executed.append(query)
        assert query.count("%s") == len(params)
        remaining = list(params)
        self._rows = []
        for branch in query.split(" UNION ALL "):
            table = re.search(r"FROM (\S+) WHERE", branch)
            assert table, branch
            tag = re.match(r"SELECT (\d+) AS fv_tag", branch)
            wanted: list[set[str]] = []
            for condition in branch.split(" WHERE ")[1].split(" AND "):
                n = condition.count("%s")
                assert n, "MySQL rejects an empty IN ()"
                wanted.append({p.lower() for p in remaining[:n]})
                del remaining[:n]
            for (key, name), (value, ts) in sorted(self.tables[table[1]].items()):
                if key not in wanted[0]:
                    continue
                if len(wanted) > 1 and name.lower() not in wanted[1]:
                    continue
                row: tuple[Any, ...] = (name, value, ts)
                self._rows.append((int(tag[1]), key, *row) if tag else row)

    def fetchall(self):
        return self._rows

    def __iter__(self):
        return iter(self._rows)


def _ids(join_key: str, *ids: int) -> dict:
    return {join_key: [ValueProto(int64_val=i) for i in ids]}


def _read(db, grouped_refs, join_key_values, config=None, generic=False):
    """Run the store's own read, or the base class's per-view one."""
    db.executed.clear()
    response = GetOnlineFeaturesResponse()
    reader = OnlineStore if generic else MySQLOnlineStore
    with patch.object(MySQLOnlineStore, "_get_conn", lambda *_: db):
        reader._read_features_per_fv(
            MySQLOnlineStore(),
            config or _config(),
            grouped_refs,
            join_key_values,
            JOIN_KEY_MAP,
            response,
            True,
            True,
        )
    return response, len(db.executed)


def _assert_batched_like_generic(db, grouped_refs, join_key_values, config=None):
    batched, statements = _read(db, grouped_refs, join_key_values, config)
    generic, _ = _read(db, grouped_refs, join_key_values, config, generic=True)
    assert statements == 1
    assert batched == generic
    return batched


def _values(response, index: int) -> list[int]:
    return [v.int64_val for v in response.results[index].values]


def test_get_online_features_reads_all_views_in_one_statement(tmp_path):
    """The public API issues one statement and returns each view's own values.

    The views share entity keys and the feature name, so only the tag separates them.
    """
    db = _FakeMySQL()
    for table, base in (("proj_fv_a", 10), ("proj_fv_b", 20), ("proj_fv_c", 30)):
        for driver in (1, 2):
            db.put(table, "driver_id", driver, "feat", base + driver)
    store = FeatureStore(config=_config(registry=str(tmp_path / "registry.db")))
    with (
        patch.object(MySQLOnlineStore, "_get_conn", lambda *_: db),
        patch.object(MySQLOnlineStore, "update"),
    ):
        store.apply(
            [DRIVER, *(_feature_view(n, "feat") for n in ("fv_a", "fv_b", "fv_c"))]
        )
        result = store.get_online_features(
            features=["fv_a:feat", "fv_b:feat", "fv_c:feat"],
            entity_rows=[{"driver_id": 2}, {"driver_id": 1}],
            full_feature_names=True,
        ).to_dict()

    assert result == {
        "driver_id": [2, 1],
        "fv_a__feat": [12, 11],
        "fv_b__feat": [22, 21],
        "fv_c__feat": [32, 31],
    }
    assert len(db.executed) == 1


def test_views_on_different_entities():
    """Each view uses its own keys, and repeated entities fan back out."""
    db = _FakeMySQL()
    for i in (1, 2, 3):
        db.put("proj_fv_driver", "driver_id", i, "feat", 10 + i)
    for i in (7, 8):
        db.put("proj_fv_customer", "customer_id", i, "feat", 70 + i)
    refs = [
        (_feature_view("fv_driver", "feat"), ["feat"]),
        (_feature_view("fv_customer", "feat", entity=CUSTOMER), ["feat"]),
    ]

    response = _assert_batched_like_generic(
        db, refs, {**_ids("driver_id", 3, 1, 2), **_ids("customer_id", 7, 8, 7)}
    )

    assert _values(response, 0) == [13, 11, 12]
    assert _values(response, 1) == [77, 78, 77]


def test_missing_entities_and_timestamps():
    """Rows without a requested feature are not found; timestamps ignore the others."""
    db = _FakeMySQL()
    # Driver 1's unrequested feature is newer, and sorts after the requested one.
    db.put("proj_fv_a", "driver_id", 1, "feat", 11)
    db.put("proj_fv_a", "driver_id", 1, "other", 99, LATER)
    db.put("proj_fv_a", "driver_id", 2, "other", 99, LATER)
    db.put("proj_fv_b", "driver_id", 2, "feat", 22, LATER)
    refs = [
        (_feature_view("fv_a", "feat", "other"), ["feat"]),
        (_feature_view("fv_b", "feat"), ["feat"]),
    ]

    response = _assert_batched_like_generic(db, refs, _ids("driver_id", 1, 2, 3))

    present, not_found = FieldStatus.PRESENT, FieldStatus.NOT_FOUND
    assert list(response.results[0].statuses) == [present, not_found, not_found]
    assert list(response.results[1].statuses) == [not_found, present, not_found]
    stamps = response.results[0].event_timestamps
    assert stamps[0].ToDatetime() == TS
    assert stamps[1].seconds == 0


def test_feature_names_match_exactly():
    """A name that only a collation considers equal was not requested."""
    db = _FakeMySQL()
    db.put("proj_fv_a", "driver_id", 1, "FEAT", 99)
    db.put("proj_fv_b", "driver_id", 1, "feat", 22)
    refs = [(_feature_view(name, "feat"), ["feat"]) for name in ("fv_a", "fv_b")]

    response = _assert_batched_like_generic(db, refs, _ids("driver_id", 1))

    assert list(response.results[0].statuses) == [FieldStatus.NOT_FOUND]
    assert response.results[0].event_timestamps[0].seconds == 0


def test_versioned_views_read_their_own_tables():
    db = _FakeMySQL()
    db.put("proj_fv_a_v1", "driver_id", 1, "feat", 101)
    db.put("proj_fv_a_v2", "driver_id", 1, "feat", 102)
    refs = []
    for version in (1, 2):
        view = _feature_view("fv_a", "feat")
        view.projection.version_tag = version
        refs.append((view, ["feat"]))

    response = _assert_batched_like_generic(
        db, refs, _ids("driver_id", 1), _config(versioning=True)
    )

    assert _values(response, 0) == [101]
    assert _values(response, 1) == [102]


def test_view_without_requested_features():
    """It has nothing to look up, so it must not put an empty IN () in the SQL."""
    db = _FakeMySQL()
    db.put("proj_fv_a", "driver_id", 1, "feat", 11)
    db.put("proj_fv_b", "driver_id", 1, "feat", 22)
    refs = [
        (_feature_view("fv_a", "feat"), []),
        (_feature_view("fv_b", "feat"), ["feat"]),
    ]

    response = _assert_batched_like_generic(db, refs, _ids("driver_id", 1))

    assert _values(response, 0) == [22]


def test_only_entity_keys_form_index_ranges():
    """A second bare IN () would multiply the ranges and risk a full table scan.

    MySQL plans entity_key IN (M keys) AND feature_name IN (N names) as M x N ranges,
    and gives up on the index above range_optimizer_max_mem_size.
    """
    db = _FakeMySQL()
    refs = []
    for name in ("fv_a", "fv_b"):
        db.put(f"proj_{name}", "driver_id", 1, "feat", 1)
        refs.append((_feature_view(name, "feat"), ["feat"]))

    _read(db, refs, _ids("driver_id", 1))

    assert re.findall(r"(?:WHERE|AND) (\w+) IN", db.executed[0]) == ["entity_key"] * 2


@pytest.mark.parametrize(
    ("views", "entity_rows", "online_store", "exp_batched"),
    [
        (2, 2, {}, True),
        (2, 1024, {}, True),
        (2, 1025, {}, False),
        (1, 2, {}, False),
        (2, 2, {"max_batched_result_rows": 4}, True),
        (2, 2, {"max_batched_result_rows": 3}, False),
        (2, 2, {"max_batched_result_rows": 0}, False),
    ],
    ids=[
        "under_default_limit",
        "at_default_limit",
        "over_default_limit",
        "single_view",
        "at_configured_limit",
        "over_configured_limit",
        "zero_disables_batching",
    ],
)
def test_when_batching_applies(views, entity_rows, online_store, exp_batched):
    """Unbatched requests run one statement per entity key and view."""
    db = _FakeMySQL()
    refs = []
    for i in range(views):
        db.put(f"proj_fv_{i}", "driver_id", 1, "feat", i + 1)
        refs.append((_feature_view(f"fv_{i}", "feat"), ["feat"]))

    response, statements = _read(
        db, refs, _ids("driver_id", *range(entity_rows)), _config(**online_store)
    )

    assert statements == (1 if exp_batched else views * entity_rows)
    assert [_values(response, i)[1] for i in range(views)] == list(range(1, views + 1))


def test_max_batched_result_rows_config():
    """Defaults to 2048, and rejects negatives rather than silently never batching."""
    assert _config().online_store.max_batched_result_rows == 2048
    with pytest.raises(ValidationError, match="greater than or equal to 0"):
        _config(max_batched_result_rows=-1)
