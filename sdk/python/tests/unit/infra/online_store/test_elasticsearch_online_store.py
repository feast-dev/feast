import json
from collections import defaultdict
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple
from unittest.mock import MagicMock, patch

import pytest

pytest.importorskip("elasticsearch", reason="elasticsearch not installed")

from elastic_transport import JsonSerializer  # noqa: E402

from feast import Entity, FeatureView, Field, FileSource  # noqa: E402
from feast.infra.online_stores.elasticsearch_online_store import (  # noqa: E402
    elasticsearch as es_module,
)
from feast.infra.online_stores.elasticsearch_online_store.elasticsearch import (  # noqa: E402
    ElasticSearchOnlineStore,
    ElasticSearchOnlineStoreConfig,
)
from feast.protos.feast.types.EntityKey_pb2 import (  # noqa: E402
    EntityKey as EntityKeyProto,
)
from feast.protos.feast.types.Value_pb2 import Value as ValueProto  # noqa: E402
from feast.repo_config import RepoConfig  # noqa: E402
from feast.types import Float32  # noqa: E402


class _FakeElasticsearch:
    """In-memory stand-in for Elasticsearch indices.

    Documents are stored as the JSON the real client sends. Like the real
    search API, hits come back in index order unless the query sorts them,
    ``collapse`` keeps the first hit per field value, and at most ``size``
    (default 10) hits are returned.
    """

    def __init__(self) -> None:
        self.docs: Dict[str, Dict[str, Dict[str, Any]]] = defaultdict(dict)
        self.indices = MagicMock()
        self.indices.get_mapping.return_value = {}

    def bulk(self, client, actions, refresh=None):
        serializer = JsonSerializer()
        for action in actions:
            self.docs[action["_index"]][action["_id"]] = json.loads(
                serializer.dumps(action["_source"])
            )

    def search(self, index, body):
        keys = body["query"]["bool"]["filter"][0]["terms"]["entity_key"]
        hits = [doc for doc in self.docs[index].values() if doc["entity_key"] in keys]
        for sort in reversed(body.get("sort", [])):
            [(field, opts)] = sort.items()
            hits.sort(
                key=lambda doc: datetime.fromisoformat(doc[field]),
                reverse=opts["order"] == "desc",
            )
        if "collapse" in body:
            field = body["collapse"]["field"]
            seen = set()
            collapsed = []
            for doc in hits:
                if doc[field] not in seen:
                    seen.add(doc[field])
                    collapsed.append(doc)
            hits = collapsed
        hits = hits[: body.get("size", 10)]
        return {"hits": {"hits": [{"_source": dict(doc)} for doc in hits]}}


@pytest.fixture
def config() -> RepoConfig:
    return RepoConfig(
        registry="dummy_registry.db",
        project="test_project",
        provider="local",
        entity_key_serialization_version=3,
        online_store=ElasticSearchOnlineStoreConfig(),
    )


@pytest.fixture
def table() -> MagicMock:
    table = MagicMock()
    table.name = "driver_stats"
    return table


@pytest.fixture
def store():
    client = _FakeElasticsearch()
    store = ElasticSearchOnlineStore()
    with (
        patch.object(store, "_get_client", return_value=client),
        patch.object(es_module.helpers, "bulk", side_effect=client.bulk),
    ):
        yield store


def _entity_key(driver_id: int) -> EntityKeyProto:
    return EntityKeyProto(
        join_keys=["driver_id"], entity_values=[ValueProto(int64_val=driver_id)]
    )


def _write(
    store: ElasticSearchOnlineStore,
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


TS = datetime(2024, 1, 1, 12, 30)
LATER_TS = datetime(2024, 1, 2, 12, 30)


def test_online_read_returns_values_and_event_timestamp(
    store: ElasticSearchOnlineStore, config: RepoConfig, table: MagicMock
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


def test_online_read_stays_aligned_with_missing_and_repeated_entities(
    store: ElasticSearchOnlineStore, config: RepoConfig, table: MagicMock
) -> None:
    _write(store, config, table, [(1, {"trips": 10}, TS), (3, {"trips": 30}, TS)])

    result = store.online_read(
        config,
        table,
        [_entity_key(3), _entity_key(2), _entity_key(1), _entity_key(3)],
        requested_features=["trips"],
    )

    # One result per requested key, in request order.
    assert [values for _, values in result] == [
        {"trips": ValueProto(int64_val=30)},
        None,
        {"trips": ValueProto(int64_val=10)},
        {"trips": ValueProto(int64_val=30)},
    ]


def test_online_read_returns_only_the_latest_document_of_an_entity(
    store: ElasticSearchOnlineStore, config: RepoConfig, table: MagicMock
) -> None:
    # Each event timestamp is stored as its own document.
    _write(store, config, table, [(1, {"trips": 10}, TS)])
    _write(store, config, table, [(1, {"trips": 11}, LATER_TS)])

    result = store.online_read(
        config, table, [_entity_key(1)], requested_features=["trips"]
    )

    assert result == [(LATER_TS, {"trips": ValueProto(int64_val=11)})]


def test_online_read_returns_more_than_ten_entities(
    store: ElasticSearchOnlineStore, config: RepoConfig, table: MagicMock
) -> None:
    _write(store, config, table, [(i, {"trips": i}, TS) for i in range(15)])

    result = store.online_read(
        config,
        table,
        [_entity_key(i) for i in range(15)],
        requested_features=["trips"],
    )

    assert [values for _, values in result] == [
        {"trips": ValueProto(int64_val=i)} for i in range(15)
    ]


def test_online_read_parses_timestamps_with_microseconds(
    store: ElasticSearchOnlineStore, config: RepoConfig, table: MagicMock
) -> None:
    ts = datetime(2024, 1, 1, 12, 30, 15, 123456)
    _write(store, config, table, [(1, {"trips": 10}, ts)])

    [(read_ts, values)] = store.online_read(
        config, table, [_entity_key(1)], requested_features=["trips"]
    )

    assert values == {"trips": ValueProto(int64_val=10)}
    assert read_ts == ts


class _FakeIndices:
    """Index API that rejects duplicate creates and unknown deletes, like the server."""

    def __init__(self, names) -> None:
        self.names = set(names)

    def exists(self, index):
        return index in self.names

    def create(self, index, mappings):
        if index in self.names:
            raise ValueError(f"resource_already_exists_exception: {index}")
        self.names.add(index)

    def delete(self, index, ignore_unavailable=False):
        if index not in self.names and not ignore_unavailable:
            raise ValueError(f"index_not_found_exception: {index}")
        self.names.discard(index)


def _feature_view(name: str) -> FeatureView:
    return FeatureView(
        name=name,
        entities=[Entity(name="driver", join_keys=["driver_id"])],
        schema=[Field(name="rate", dtype=Float32)],
        source=FileSource(path="unused.parquet", timestamp_field="ts"),
    )


@pytest.mark.parametrize(
    "existing, to_delete, to_keep, expected",
    [
        pytest.param([], [], ["a"], {"a"}, id="first_apply"),
        pytest.param(["a"], [], ["a"], {"a"}, id="repeat_apply"),
        pytest.param(["a"], [], ["a", "b"], {"a", "b"}, id="add_view"),
        pytest.param(["a", "b"], ["b"], ["a"], {"a"}, id="remove_view"),
        pytest.param(["a"], ["b"], ["a"], {"a"}, id="remove_view_without_index"),
    ],
)
def test_update_syncs_indices(config, existing, to_delete, to_keep, expected):
    client = MagicMock()
    client.indices = _FakeIndices(f"test_project.{name}" for name in existing)
    store = ElasticSearchOnlineStore()

    with patch.object(store, "_get_client", return_value=client):
        _update(store, config, to_delete=to_delete, to_keep=to_keep)

    assert client.indices.names == {f"test_project.{name}" for name in expected}
    client.delete_by_query.assert_not_called()


def _update(store, config, to_delete=(), to_keep=()) -> None:
    store.update(
        config=config,
        tables_to_delete=[_feature_view(name) for name in to_delete],
        tables_to_keep=[_feature_view(name) for name in to_keep],
        entities_to_delete=[],
        entities_to_keep=[],
        partial=False,
    )


@pytest.mark.parametrize("remove_with", ["update", "teardown"])
def test_removing_a_view_keeps_the_index_of_another_project(config, remove_with):
    other = config.model_copy(update={"project": "other_project"})
    client = MagicMock()
    client.indices = _FakeIndices([])
    store = ElasticSearchOnlineStore()

    with patch.object(store, "_get_client", return_value=client):
        _update(store, config, to_keep=["driver_stats"])
        _update(store, other, to_keep=["driver_stats"])
        assert len(client.indices.names) == 2

        if remove_with == "update":
            _update(store, other, to_delete=["driver_stats"])
        else:
            store.teardown(other, [_feature_view("driver_stats")], [])

    assert client.indices.names == {"test_project.driver_stats"}


def test_projects_with_the_same_view_name_do_not_share_values(store, config, table):
    other = config.model_copy(update={"project": "other_project"})
    _write(store, config, table, [(1, {"trips": 10}, TS)])
    _write(store, other, table, [(1, {"trips": 99}, LATER_TS)])

    for repo_config, trips in ((config, 10), (other, 99)):
        [(_, values)] = store.online_read(
            repo_config, table, [_entity_key(1)], ["trips"]
        )
        assert values == {"trips": ValueProto(int64_val=trips)}


@pytest.mark.parametrize("applied", [False, True])
def test_write_creates_a_missing_index(store, config, applied):
    client = store._get_client(config)
    client.indices.exists.return_value = applied
    view = _feature_view("driver_stats")

    _write(store, config, view, [(1, {"rate": 10}, TS)])

    created = [call.kwargs["index"] for call in client.indices.create.call_args_list]
    assert created == ([] if applied else ["test_project.driver_stats"])


@pytest.mark.parametrize(
    "first, second",
    [
        pytest.param(("a", "b_c"), ("a_b", "c"), id="separator"),
        pytest.param(("Prod", "stats"), ("prod", "stats"), id="project_case"),
    ],
)
def test_index_names_are_unique_and_lowercase(config, first, second):
    names = [
        es_module._index_name(
            config.model_copy(update={"project": project}), _feature_view(view)
        )
        for project, view in (first, second)
    ]
    assert names[0] != names[1]
    assert all(name == name.lower() for name in names)
