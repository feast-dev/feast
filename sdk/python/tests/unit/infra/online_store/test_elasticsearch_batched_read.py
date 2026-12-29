"""Unit tests for batching Elasticsearch online reads across feature views."""

import json
from collections import defaultdict
from datetime import timedelta
from typing import Any, Dict, List
from unittest.mock import MagicMock, patch

import pytest

pytest.importorskip("elasticsearch", reason="elasticsearch not installed")

from elastic_transport import JsonSerializer  # noqa: E402
from pydantic import ValidationError  # noqa: E402

from feast import Entity, FeatureView  # noqa: E402
from feast.field import Field  # noqa: E402
from feast.infra.online_stores.elasticsearch_online_store import (  # noqa: E402
    elasticsearch as es_module,
)
from feast.infra.online_stores.elasticsearch_online_store.elasticsearch import (  # noqa: E402
    MAX_BATCHED_RESULT_ROWS,
    ElasticSearchOnlineStore,
    ElasticSearchOnlineStoreConfig,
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
from feast.repo_config import RepoConfig  # noqa: E402
from feast.types import Int64  # noqa: E402
from feast.utils import _utc_now  # noqa: E402
from feast.value_type import ValueType  # noqa: E402

DRIVER = Entity(name="driver", join_keys=["driver_id"], value_type=ValueType.INT64)
CUSTOMER = Entity(
    name="customer", join_keys=["customer_id"], value_type=ValueType.INT64
)
JOIN_KEY_MAP = {"driver": "driver_id", "customer": "customer_id"}
# Within the views' ttl.
TS = _utc_now() - timedelta(hours=2)


class _FakeElasticsearch:
    """Stores documents in memory and records the searches of every request."""

    def __init__(self) -> None:
        self.docs: Dict[str, Dict[str, Any]] = defaultdict(dict)
        self.indices = MagicMock()
        self.indices.get_mapping.return_value = {}
        # The index names searched by each request.
        self.requests: List[List[str]] = []
        self.failing_index = ""

    def bulk(self, client, actions, refresh=None):
        for action in actions:
            source = json.loads(JsonSerializer().dumps(action["_source"]))
            self.docs[action["_index"]][action["_id"]] = source

    def search(self, index, body):
        self.requests.append([index])
        if index == self.failing_index:
            raise RuntimeError(f"no such index [{index}]")
        return self._search(index, body)

    def msearch(self, searches):
        headers, bodies = searches[::2], searches[1::2]
        self.requests.append([header["index"] for header in headers])
        return {
            "responses": [
                {"error": {"type": "index_not_found_exception"}, "status": 404}
                if header["index"] == self.failing_index
                else self._search(header["index"], body)
                for header, body in zip(headers, bodies)
            ]
        }

    def _search(self, index, body):
        """The latest document of each entity, in index order."""
        assert body["collapse"] == {"field": "entity_key"}
        assert body["sort"] == [{"timestamp": {"order": "desc"}}]
        keys = body["query"]["bool"]["filter"][0]["terms"]["entity_key"]
        includes = body["_source"]["includes"]
        latest: Dict[str, Dict[str, Any]] = {}
        for doc in self.docs[index].values():
            key = doc["entity_key"]
            if key in keys and doc["timestamp"] >= latest.get(key, doc)["timestamp"]:
                latest[key] = doc
        hits = [
            {"_source": {k: v for k, v in doc.items() if k in includes}}
            for doc in latest.values()
        ]
        return {"hits": {"hits": hits[: body["size"]]}, "status": 200}


def _feature_view(
    name: str, features: List[str], entity: Entity = DRIVER
) -> FeatureView:
    return FeatureView(
        name=name,
        entities=[entity],
        ttl=timedelta(days=1),
        schema=[Field(name=feature, dtype=Int64) for feature in features],
    )


def _config(**online_store) -> RepoConfig:
    return RepoConfig(
        registry="dummy_registry.db",
        project="test_project",
        provider="local",
        entity_key_serialization_version=3,
        online_store=ElasticSearchOnlineStoreConfig(**online_store),
    )


def _write(store, config, fv: FeatureView, join_key: str, rows: dict, ts=TS) -> None:
    """Store ``{entity value: {feature: value}}``."""
    store.online_write_batch(
        config,
        fv,
        [
            (
                EntityKeyProto(
                    join_keys=[join_key],
                    entity_values=[ValueProto(int64_val=entity_value)],
                ),
                {name: ValueProto(int64_val=value) for name, value in values.items()},
                ts,
                None,
            )
            for entity_value, values in rows.items()
        ],
        progress=None,
    )


def _drivers(*ids) -> dict:
    return {"driver_id": [ValueProto(int64_val=i) for i in ids]}


def _read(store, config, fake, grouped_refs, join_key_values, generic=False):
    """Run one read and return the response and the requests it made."""
    fake.requests.clear()
    response = GetOnlineFeaturesResponse()
    read = OnlineStore if generic else ElasticSearchOnlineStore
    read._read_features_per_fv(
        store,
        config,
        grouped_refs,
        join_key_values,
        JOIN_KEY_MAP,
        response,
        True,
        False,
    )
    return response, list(fake.requests)


def _values(response) -> Dict[str, list]:
    names = response.metadata.feature_names.val
    return {
        name: [
            (value.int64_val if status == FieldStatus.PRESENT else None)
            for value, status in zip(vector.values, vector.statuses)
        ]
        for name, vector in zip(names, response.results)
    }


@pytest.fixture
def setup():
    store, config, fake = ElasticSearchOnlineStore(), _config(), _FakeElasticsearch()
    with (
        patch.object(store, "_get_client", return_value=fake),
        patch.object(es_module.helpers, "bulk", side_effect=fake.bulk),
    ):
        yield store, config, fake


def test_views_share_one_request(setup):
    store, config, fake = setup
    # Two views on the same entity share a feature name, and a third one is keyed on
    # another entity.
    trips = _feature_view("trips", ["count", "score"])
    rating = _feature_view("rating", ["score"])
    orders = _feature_view("orders", ["total"], entity=CUSTOMER)
    _write(store, config, trips, "driver_id", {1: {"count": 5, "score": 6}})
    _write(store, config, rating, "driver_id", {1: {"score": 4}, 2: {"score": 3}})
    _write(store, config, orders, "customer_id", {1: {"total": 9}})
    # Only the latest document of an entity counts.
    later = TS + timedelta(hours=1)
    _write(store, config, rating, "driver_id", {1: {"score": 8}}, ts=later)
    grouped_refs = [
        (trips, ["score", "count"]),
        (orders, ["total"]),
        (rating, ["score"]),
    ]
    join_key_values = {
        **_drivers(2, 1, 2),
        "customer_id": [ValueProto(int64_val=i) for i in (1, 1, 7)],
    }

    response, requests = _read(store, config, fake, grouped_refs, join_key_values)
    generic, generic_requests = _read(
        store, config, fake, grouped_refs, join_key_values, generic=True
    )

    assert requests == [["trips", "orders", "rating"]]
    assert generic_requests == [["trips"], ["orders"], ["rating"]]
    assert response == generic
    assert _values(response) == {
        "trips__score": [None, 6, None],
        "trips__count": [None, 5, None],
        "orders__total": [9, 9, None],
        "rating__score": [3, 8, 3],
    }


def test_one_view_under_two_aliases(setup):
    store, config, fake = setup
    fv = _feature_view("fv", ["a", "b"])
    _write(store, config, fv, "driver_id", {1: {"a": 1, "b": 2}})
    grouped_refs = [(fv.with_name("first"), ["a"]), (fv.with_name("second"), ["b"])]

    response, requests = _read(store, config, fake, grouped_refs, _drivers(1, 3))
    generic, _ = _read(store, config, fake, grouped_refs, _drivers(1, 3), generic=True)

    assert len(requests) == 1
    assert response == generic
    assert _values(response) == {"first__a": [1, None], "second__b": [2, None]}


def test_entities_over_the_search_limit_are_split(setup, monkeypatch):
    monkeypatch.setattr(es_module, "_MAX_READ_BATCH_SIZE", 2)
    store, config, fake = setup
    views = [_feature_view("fv_x", ["f"]), _feature_view("fv_y", ["f"])]
    for i, fv in enumerate(views):
        rows = {n: {"f": 10 * i + n} for n in range(5) if n != 3}
        _write(store, config, fv, "driver_id", rows)
    grouped_refs = [(fv, ["f"]) for fv in views]

    response, requests = _read(store, config, fake, grouped_refs, _drivers(*range(5)))
    generic, _ = _read(
        store, config, fake, grouped_refs, _drivers(*range(5)), generic=True
    )

    assert requests == [["fv_x"] * 3 + ["fv_y"] * 3]
    assert response == generic
    assert _values(response) == {
        "fv_x__f": [0, 1, 2, None, 4],
        "fv_y__f": [10, 11, 12, None, 14],
    }


def test_failed_search_raises_the_error_of_the_generic_path(setup):
    store, config, fake = setup
    views = [_feature_view("fv_x", ["f"]), _feature_view("fv_y", ["f"])]
    fake.failing_index = "fv_y"

    with pytest.raises(RuntimeError, match="no such index"):
        _read(store, config, fake, [(fv, ["f"]) for fv in views], _drivers(1))

    # The failed search is the only one sent again.
    assert fake.requests == [["fv_x", "fv_y"], ["fv_y"]]


def test_search_that_failed_once_is_read_on_its_own(setup):
    store, config, fake = setup
    views = [_feature_view("fv_x", ["f"]), _feature_view("fv_y", ["f"])]
    for i, fv in enumerate(views):
        _write(store, config, fv, "driver_id", {1: {"f": i}})
    rejected = {"error": {"type": "es_rejected_execution_exception"}, "status": 429}

    with patch.object(fake, "msearch", return_value={"responses": [rejected] * 2}):
        response, requests = _read(
            store, config, fake, [(fv, ["f"]) for fv in views], _drivers(1)
        )

    assert requests == [["fv_x"], ["fv_y"]]
    assert _values(response) == {"fv_x__f": [0], "fv_y__f": [1]}


def test_single_view_keeps_the_generic_path(setup):
    store, config, fake = setup
    fv = _feature_view("fv", ["a"])

    with patch.object(
        OnlineStore, "_read_features_per_fv", autospec=True
    ) as generic_read:
        _read(store, config, fake, [(fv, ["a"])], _drivers(1))

    generic_read.assert_called_once()


@pytest.mark.parametrize("limit, expected_requests", [(0, 2), (3, 2), (4, 1)])
def test_max_batched_result_rows_limits_batching(setup, limit, expected_requests):
    store, _, fake = setup
    config = _config(max_batched_result_rows=limit)
    grouped_refs = [
        (_feature_view("fv_x", ["x"]), ["x"]),
        (_feature_view("fv_y", ["y"]), ["y"]),
    ]

    # 2 entity rows x 2 feature views = 4 result rows.
    _, requests = _read(store, config, fake, grouped_refs, _drivers(1, 2))

    assert len(requests) == expected_requests


def test_max_batched_result_rows_default_and_validation():
    config = ElasticSearchOnlineStoreConfig()
    assert config.max_batched_result_rows == MAX_BATCHED_RESULT_ROWS == 2048
    with pytest.raises(ValidationError):
        ElasticSearchOnlineStoreConfig(max_batched_result_rows=-1)
