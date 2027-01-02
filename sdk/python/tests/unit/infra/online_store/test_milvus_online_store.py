"""Unit tests for the Milvus online store, run against Milvus Lite or a mocked client."""

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from unittest.mock import MagicMock, patch

import pytest
from pydantic import ValidationError
from pymilvus import DataType, MilvusClient
from pymilvus.client.types import LoadState

from feast import Entity, FeatureView
from feast.field import Field
from feast.filter_models import ComparisonFilter, CompoundFilter
from feast.infra.online_stores.milvus_online_store.milvus import (
    PLACEHOLDER_VECTOR_DIM,
    PLACEHOLDER_VECTOR_FIELD,
    MilvusFilterTranslator,
    MilvusOnlineStore,
    MilvusOnlineStoreConfig,
)
from feast.protos.feast.types.EntityKey_pb2 import EntityKey as EntityKeyProto
from feast.protos.feast.types.Value_pb2 import (
    BoolList,
    FloatList,
    Int64List,
    StringList,
)
from feast.protos.feast.types.Value_pb2 import Value as ValueProto
from feast.repo_config import RepoConfig
from feast.type_map import python_values_to_proto_values
from feast.types import (
    Array,
    Bool,
    Bytes,
    Float32,
    Float64,
    Int32,
    Int64,
    Json,
    Map,
    String,
    Struct,
    UnixTimestamp,
)
from feast.value_type import ValueType

MILVUS_MODULE = "feast.infra.online_stores.milvus_online_store.milvus"


def _lite_config(tmp_path: Path, **online_store: Any) -> RepoConfig:
    return RepoConfig(
        project="test_milvus",
        provider="local",
        registry=str(tmp_path / "registry.db"),
        online_store={
            "type": "milvus",
            "path": str(tmp_path / "online_store.db"),
            "embedding_dim": 2,
            **online_store,
        },
        entity_key_serialization_version=3,
        repo_path=tmp_path,
    )


def _mock_config(**online_store: Any) -> MagicMock:
    config = MagicMock()
    config.project = "test_milvus"
    config.entity_key_serialization_version = 3
    config.registry.enable_online_feature_view_versioning = False
    config.provider = "local"
    config.repo_path = None
    config.online_store = MilvusOnlineStoreConfig(**online_store)
    return config


def _mock_client(mock_client_cls: MagicMock, has_collection: bool) -> MagicMock:
    mock_client = MagicMock()
    mock_client_cls.return_value = mock_client
    mock_client.has_collection.return_value = has_collection
    mock_client.prepare_index_params.side_effect = MilvusClient.prepare_index_params
    return mock_client


def _created_indexes(mock_client: MagicMock) -> Dict[str, Dict[str, Any]]:
    """Map field name -> index definition for indexes passed to the client."""
    index_params = []
    for call in (
        mock_client.create_collection.call_args,
        mock_client.create_index.call_args,
    ):
        if call is not None and call.kwargs.get("index_params") is not None:
            index_params.extend(call.kwargs["index_params"])
    return {index.field_name: index.to_dict() for index in index_params}


def _driver_entity() -> Entity:
    return Entity(name="driver_id", join_keys=["driver_id"], value_type=ValueType.INT64)


def _scalar_feature_view(name: str = "driver_stats") -> FeatureView:
    return FeatureView(
        name=name,
        entities=[_driver_entity()],
        ttl=timedelta(days=1),
        schema=[
            Field(name="driver_id", dtype=Int64),
            Field(name="trips_today", dtype=Float32),
            Field(name="city", dtype=String),
        ],
    )


def _entity_key(driver_id: int) -> EntityKeyProto:
    return EntityKeyProto(
        join_keys=["driver_id"], entity_values=[ValueProto(int64_val=driver_id)]
    )


def _write_rows(
    store: MilvusOnlineStore,
    config: RepoConfig,
    fv: FeatureView,
    rows: Dict[int, Dict[str, ValueProto]],
) -> None:
    now = datetime.now(timezone.utc)
    store.online_write_batch(
        config,
        fv,
        [(_entity_key(k), dict(v), now, now) for k, v in rows.items()],
        progress=None,
    )


def _read(
    store: MilvusOnlineStore,
    config: RepoConfig,
    fv: FeatureView,
    driver_ids: List[int],
    features: List[str],
) -> List[Optional[Dict[str, ValueProto]]]:
    results = store.online_read(
        config, fv, [_entity_key(d) for d in driver_ids], features
    )
    return [values for _, values in results]


def test_scalar_feature_view_round_trip_with_placeholder(tmp_path: Path) -> None:
    config = _lite_config(tmp_path)
    fv = _scalar_feature_view()
    store = MilvusOnlineStore()
    store.update(config, [], [fv], [], [], partial=False)

    _write_rows(
        store,
        config,
        fv,
        {
            1: {
                "trips_today": ValueProto(float_val=3.0),
                "city": ValueProto(string_val="Paris"),
            },
            2: {
                "trips_today": ValueProto(float_val=5.0),
                "city": ValueProto(string_val="Rome"),
            },
        },
    )
    rows = _read(store, config, fv, [1, 2, 3], ["trips_today", "city"])

    assert rows[0] is not None and rows[0]["city"].string_val == "Paris"
    assert rows[1] is not None and rows[1]["trips_today"].float_val == 5.0
    assert rows[2] is None

    collection = store.client.describe_collection("test_milvus_driver_stats")
    placeholder = next(
        f for f in collection["fields"] if f["name"] == PLACEHOLDER_VECTOR_FIELD
    )
    assert placeholder["params"]["dim"] == PLACEHOLDER_VECTOR_DIM


@pytest.mark.parametrize(
    "rows, expected_city",
    [
        # Equal event timestamps: the latest created timestamp wins, in any order.
        ([("Oslo", 0, 1), ("Rome", 0, 2)], "Rome"),
        ([("Rome", 0, 2), ("Oslo", 0, 1)], "Rome"),
        # A newer event timestamp wins over a newer created timestamp.
        ([("Oslo", 1, 1), ("Rome", 0, 2)], "Oslo"),
        # Equal timestamps: the last row of the batch wins.
        ([("Oslo", 0, 1), ("Rome", 0, 1)], "Rome"),
    ],
)
def test_write_batch_keeps_the_newest_row_per_entity(
    tmp_path: Path, rows: List[Tuple[str, int, int]], expected_city: str
) -> None:
    store = MilvusOnlineStore()
    config = _lite_config(tmp_path)
    fv = _scalar_feature_view()
    base = datetime(2024, 1, 1, tzinfo=timezone.utc)

    store.online_write_batch(
        config,
        fv,
        [
            (
                _entity_key(1),
                {"city": ValueProto(string_val=city)},
                base + timedelta(seconds=event_ts),
                base + timedelta(seconds=created_ts),
            )
            for city, event_ts, created_ts in rows
        ],
        progress=None,
    )

    rows_read = _read(store, config, fv, [1], ["city"])
    assert rows_read[0] is not None
    assert rows_read[0]["city"].string_val == expected_city


def test_write_batch_keeps_one_row_per_entity(tmp_path: Path) -> None:
    store = MilvusOnlineStore()
    config = _lite_config(tmp_path)
    fv = _scalar_feature_view()
    now = datetime(2024, 1, 1, tzinfo=timezone.utc)

    store.online_write_batch(
        config,
        fv,
        [
            (_entity_key(1), {"city": ValueProto(string_val="Oslo")}, now, now),
            (_entity_key(2), {"city": ValueProto(string_val="Rome")}, now, now),
        ],
        progress=None,
    )

    rows = _read(store, config, fv, [1, 2], ["city"])
    assert [row["city"].string_val for row in rows if row is not None] == [
        "Oslo",
        "Rome",
    ]


@patch(f"{MILVUS_MODULE}.MilvusClient")
def test_placeholder_vector_is_indexed_and_valid(mock_client_cls: MagicMock) -> None:
    mock_client = _mock_client(mock_client_cls, has_collection=False)

    store = MilvusOnlineStore()
    store._get_or_create_collection(_mock_config(), _scalar_feature_view())

    schema = mock_client.create_collection.call_args.kwargs["schema"]
    placeholder = next(f for f in schema.fields if f.name == PLACEHOLDER_VECTOR_FIELD)
    assert placeholder.dtype == DataType.FLOAT_VECTOR
    # Milvus servers reject vectors with fewer than two dimensions.
    assert placeholder.params["dim"] >= 2

    assert PLACEHOLDER_VECTOR_FIELD in _created_indexes(mock_client)


@patch(f"{MILVUS_MODULE}.MilvusClient")
def test_placeholder_values_are_finite_and_match_collection_dim(
    mock_client_cls: MagicMock,
) -> None:
    mock_client = _mock_client(mock_client_cls, has_collection=True)
    # A collection created by an older Feast version, with a 1-dim placeholder.
    mock_client.describe_collection.return_value = {
        "collection_name": "test_milvus_driver_stats",
        "fields": [
            {"name": "driver_id_pk", "type": DataType.VARCHAR, "params": {}},
            {"name": "driver_id", "type": DataType.VARCHAR, "params": {}},
            {"name": "event_ts", "type": DataType.INT64, "params": {}},
            {"name": "created_ts", "type": DataType.INT64, "params": {}},
            {"name": "trips_today", "type": DataType.VARCHAR, "params": {}},
            {"name": "city", "type": DataType.VARCHAR, "params": {}},
            {
                "name": PLACEHOLDER_VECTOR_FIELD,
                "type": DataType.FLOAT_VECTOR,
                "params": {"dim": 1},
            },
        ],
    }

    store = MilvusOnlineStore()
    config = _mock_config()
    _write_rows(
        store,
        config,
        _scalar_feature_view(),
        {
            1: {
                "trips_today": ValueProto(float_val=1.0),
                "city": ValueProto(string_val="Oslo"),
            }
        },
    )

    data = mock_client.upsert.call_args.kwargs["data"]
    assert data[0][PLACEHOLDER_VECTOR_FIELD] == [0.0]


def _existing_collection_description() -> Dict[str, Any]:
    return {
        "collection_name": "test_milvus_driver_stats",
        "fields": [
            {"name": "driver_id_pk", "type": DataType.VARCHAR, "params": {}},
            {"name": "driver_id", "type": DataType.VARCHAR, "params": {}},
            {"name": "event_ts", "type": DataType.INT64, "params": {}},
            {"name": "created_ts", "type": DataType.INT64, "params": {}},
            {"name": "trips_today", "type": DataType.VARCHAR, "params": {}},
            {"name": "city", "type": DataType.VARCHAR, "params": {}},
            {
                "name": PLACEHOLDER_VECTOR_FIELD,
                "type": DataType.FLOAT_VECTOR,
                "params": {"dim": PLACEHOLDER_VECTOR_DIM},
            },
        ],
    }


@pytest.mark.parametrize(
    "load_state, expected_loads",
    [(LoadState.Loaded, 0), (LoadState.NotLoad, 1)],
)
@patch(f"{MILVUS_MODULE}.MilvusClient")
def test_existing_collection_is_loaded_at_most_once(
    mock_client_cls: MagicMock, load_state: LoadState, expected_loads: int
) -> None:
    mock_client = _mock_client(mock_client_cls, has_collection=True)
    mock_client.describe_collection.return_value = _existing_collection_description()
    mock_client.get_load_state.return_value = {"state": load_state}
    mock_client.query.return_value = []

    store = MilvusOnlineStore()
    config = _mock_config()
    fv = _scalar_feature_view()
    for _ in range(5):
        store.online_read(config, fv, [_entity_key(1)], ["city"])

    assert mock_client.load_collection.call_count == expected_loads
    assert mock_client.query.call_count == 5


@patch(f"{MILVUS_MODULE}.MilvusClient")
def test_new_collection_is_created_with_indexes_so_it_loads(
    mock_client_cls: MagicMock,
) -> None:
    mock_client = _mock_client(mock_client_cls, has_collection=False)

    store = MilvusOnlineStore()
    store._get_or_create_collection(_mock_config(), _scalar_feature_view())

    # MilvusClient.create_collection loads the collection when it is given
    # index params; creating indexes separately would leave it unloaded.
    assert mock_client.create_collection.call_args.kwargs["index_params"]
    mock_client.create_index.assert_not_called()
    mock_client.load_collection.assert_not_called()


def test_load_collection_not_called_per_query(tmp_path: Path) -> None:
    config = _lite_config(tmp_path)
    fv = _scalar_feature_view()
    store = MilvusOnlineStore()
    store.update(config, [], [fv], [], [], partial=False)
    _write_rows(
        store,
        config,
        fv,
        {
            1: {
                "trips_today": ValueProto(float_val=1.0),
                "city": ValueProto(string_val="Oslo"),
            }
        },
    )

    assert store.client is not None
    with patch.object(
        store.client, "load_collection", wraps=store.client.load_collection
    ) as load_spy:
        for _ in range(3):
            _read(store, config, fv, [1], ["city"])
            store.retrieve_online_documents_v2(
                config, fv, ["city"], embedding=None, top_k=1, query_string="Oslo"
            )

    assert load_spy.call_count == 0


@pytest.mark.parametrize(
    "online_store, expected_kwargs",
    [
        # Existing configs build exactly the same client arguments as before.
        ({}, {"uri": "http://localhost:19530", "token": ""}),
        (
            {
                "host": "https://milvus.internal",
                "port": 443,
                "username": "u",
                "password": "p",
            },
            {"uri": "https://milvus.internal:443", "token": "u:p"},
        ),
        # token takes precedence over username/password.
        (
            {"username": "u", "password": "p", "token": "api-key"},
            {"uri": "http://localhost:19530", "token": "api-key"},
        ),
        # uri takes precedence over host/port.
        (
            {
                "uri": "https://in01-abc.zillizcloud.com",
                "host": "http://ignored",
                "token": "k",
            },
            {"uri": "https://in01-abc.zillizcloud.com", "token": "k"},
        ),
        (
            {
                "uri": "https://in01-abc.zillizcloud.com",
                "token": "k",
                "db_name": "catalog",
            },
            {
                "uri": "https://in01-abc.zillizcloud.com",
                "token": "k",
                "db_name": "catalog",
            },
        ),
    ],
)
@patch(f"{MILVUS_MODULE}.MilvusClient")
def test_remote_client_arguments(
    mock_client_cls: MagicMock,
    online_store: Dict[str, Any],
    expected_kwargs: Dict[str, Any],
) -> None:
    config = _mock_config(**online_store)

    MilvusOnlineStore()._connect(config)

    mock_client_cls.assert_called_once_with(**expected_kwargs)


@patch(f"{MILVUS_MODULE}.MilvusClient")
def test_uri_takes_precedence_over_lite_path(mock_client_cls: MagicMock) -> None:
    config = _mock_config(path="online_store.db", uri="http://milvus:19530", token="k")

    MilvusOnlineStore()._connect(config)

    mock_client_cls.assert_called_once_with(uri="http://milvus:19530", token="k")


@pytest.mark.parametrize("provider", ["local", "aws"])
@patch(f"{MILVUS_MODULE}.MilvusClient")
def test_lite_path_used_without_uri(mock_client_cls: MagicMock, provider: str) -> None:
    config = _mock_config(path="/tmp/online_store.db", token="ignored")
    config.provider = provider

    MilvusOnlineStore()._connect(config)

    mock_client_cls.assert_called_once_with("/tmp/online_store.db")


def _vector_feature_view(name: str = "driver_embeddings") -> FeatureView:
    return FeatureView(
        name=name,
        entities=[_driver_entity()],
        ttl=timedelta(days=1),
        schema=[
            Field(name="driver_id", dtype=Int64),
            Field(
                name="embedding",
                dtype=Array(Float32),
                vector_index=True,
                vector_search_metric="COSINE",
            ),
            Field(name="city", dtype=String),
        ],
    )


def _vector_rows() -> Dict[int, Dict[str, ValueProto]]:
    def embedding(x: float, y: float) -> ValueProto:
        value = ValueProto()
        value.float_list_val.val.extend([x, y])
        return value

    return {
        1: {"embedding": embedding(1.0, 0.0), "city": ValueProto(string_val="Paris")},
        2: {"embedding": embedding(0.0, 1.0), "city": ValueProto(string_val="Rome")},
    }


def _search_with_mock(**online_store: Any) -> Dict[str, Any]:
    """Create a collection and search it with a mocked client.

    Returns the index definition of the embedding field and the search kwargs.
    """
    with patch(f"{MILVUS_MODULE}.MilvusClient") as mock_client_cls:
        mock_client = _mock_client(mock_client_cls, has_collection=False)
        mock_client.describe_collection.return_value = {
            "collection_name": "test_milvus_driver_embeddings",
            "fields": [
                {"name": "driver_id_pk", "type": DataType.VARCHAR, "params": {}},
                {"name": "event_ts", "type": DataType.INT64, "params": {}},
                {"name": "created_ts", "type": DataType.INT64, "params": {}},
                {
                    "name": "embedding",
                    "type": DataType.FLOAT_VECTOR,
                    "params": {"dim": 2},
                },
                {"name": "city", "type": DataType.VARCHAR, "params": {}},
            ],
        }
        mock_client.search.return_value = [[]]

        store = MilvusOnlineStore()
        store.retrieve_online_documents_v2(
            _mock_config(embedding_dim=2, **online_store),
            _vector_feature_view(),
            ["embedding", "city"],
            embedding=[1.0, 0.0],
            top_k=1,
        )
        return {
            "index": _created_indexes(mock_client)["embedding"],
            "search": mock_client.search.call_args.kwargs,
        }


def test_default_index_and_search_params_unchanged() -> None:
    result = _search_with_mock(index_type="IVF_FLAT")

    assert result["index"]["index_type"] == "IVF_FLAT"
    assert result["index"]["nlist"] == 128
    assert result["search"]["search_params"]["params"] == {"nprobe": 10}


def test_autoindex_gets_no_index_or_search_params_by_default() -> None:
    result = _search_with_mock(index_type="AUTOINDEX")

    # Milvus servers reject AUTOINDEX with any build param besides the metric.
    assert result["index"] == {
        "field_name": "embedding",
        "index_type": "AUTOINDEX",
        "index_name": "vector_index_embedding",
        "metric_type": "COSINE",
    }
    assert result["search"]["search_params"]["params"] == {}


def test_index_and_search_params_pass_through() -> None:
    result = _search_with_mock(
        index_type="HNSW",
        index_params={"M": 16, "efConstruction": 200},
        search_params={"ef": 64},
    )

    assert result["index"]["M"] == 16
    assert result["index"]["efConstruction"] == 200
    assert "nlist" not in result["index"]
    assert result["search"]["search_params"]["params"] == {"ef": 64}


def test_autoindex_search_with_level(tmp_path: Path) -> None:
    config = _lite_config(tmp_path, index_type="AUTOINDEX", search_params={"level": 2})
    fv = _vector_feature_view()
    store = MilvusOnlineStore()
    store.update(config, [], [fv], [], [], partial=False)
    _write_rows(store, config, fv, _vector_rows())

    results = store.retrieve_online_documents_v2(
        config,
        fv,
        ["embedding", "city"],
        embedding=[1.0, 0.0],
        top_k=1,
        distance_metric="COSINE",
    )

    assert len(results) == 1
    assert results[0][2] is not None and results[0][2]["city"].string_val == "Paris"


def _consistency_calls(
    **online_store: Any,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """Return the kwargs of create_collection calls and of query/search calls."""
    with patch(f"{MILVUS_MODULE}.MilvusClient") as mock_client_cls:
        mock_client = _mock_client(mock_client_cls, has_collection=False)
        mock_client.describe_collection.return_value = {
            "collection_name": "test_milvus_driver_embeddings",
            "fields": [
                {"name": "driver_id_pk", "type": DataType.VARCHAR, "params": {}},
                {"name": "event_ts", "type": DataType.INT64, "params": {}},
                {"name": "created_ts", "type": DataType.INT64, "params": {}},
                {
                    "name": "embedding",
                    "type": DataType.FLOAT_VECTOR,
                    "params": {"dim": 2},
                },
                {"name": "city", "type": DataType.VARCHAR, "params": {}},
            ],
        }
        mock_client.search.return_value = [[]]
        mock_client.query.return_value = []

        store = MilvusOnlineStore()
        config = _mock_config(embedding_dim=2, **online_store)
        fv = _vector_feature_view()
        store.online_read(config, fv, [_entity_key(1)], ["city"])
        store.retrieve_online_documents_v2(
            config, fv, ["embedding", "city"], embedding=[1.0, 0.0], top_k=1
        )
        store.retrieve_online_documents_v2(
            config, fv, ["city"], embedding=None, top_k=1, query_string="Paris"
        )
        create_calls = [
            call.kwargs for call in mock_client.create_collection.call_args_list
        ]
        read_calls = [
            call.kwargs
            for call in mock_client.query.call_args_list
            + mock_client.search.call_args_list
        ]
        return create_calls, read_calls


def test_consistency_levels_not_sent_when_unset() -> None:
    create_calls, read_calls = _consistency_calls()

    assert len(create_calls) == 1 and len(read_calls) == 3
    assert all("consistency_level" not in kwargs for kwargs in create_calls)
    assert all("consistency_level" not in kwargs for kwargs in read_calls)


def test_consistency_level_applied_to_reads_and_searches_only() -> None:
    create_calls, read_calls = _consistency_calls(consistency_level="Strong")

    assert "consistency_level" not in create_calls[0]
    assert len(read_calls) == 3
    assert all(kwargs["consistency_level"] == "Strong" for kwargs in read_calls)


def test_collection_consistency_level_applied_on_create_only() -> None:
    create_calls, read_calls = _consistency_calls(collection_consistency_level="Strong")

    assert create_calls[0]["consistency_level"] == "Strong"
    assert all("consistency_level" not in kwargs for kwargs in read_calls)


def test_collection_and_read_consistency_levels_independent() -> None:
    create_calls, read_calls = _consistency_calls(
        collection_consistency_level="Session", consistency_level="Strong"
    )

    assert create_calls[0]["consistency_level"] == "Session"
    assert all(kwargs["consistency_level"] == "Strong" for kwargs in read_calls)


@patch(f"{MILVUS_MODULE}.MilvusClient")
def test_search_names_the_vector_field_next_to_a_bm25_output(
    mock_client_cls: MagicMock,
) -> None:
    mock_client = _mock_client(mock_client_cls, has_collection=False)
    mock_client.describe_collection.return_value = {
        "collection_name": "test_milvus_driver_embeddings",
        "fields": [
            {"name": "driver_id_pk", "type": DataType.VARCHAR, "params": {}},
            {"name": "event_ts", "type": DataType.INT64, "params": {}},
            {"name": "created_ts", "type": DataType.INT64, "params": {}},
            {"name": "embedding", "type": DataType.FLOAT_VECTOR, "params": {"dim": 2}},
            {"name": "city", "type": DataType.VARCHAR, "params": {}},
            {
                "name": "city_bm25",
                "type": DataType.SPARSE_FLOAT_VECTOR,
                "params": {},
                "is_function_output": True,
            },
        ],
    }
    mock_client.search.return_value = [[]]

    MilvusOnlineStore().retrieve_online_documents_v2(
        _mock_config(embedding_dim=2),
        _vector_feature_view(),
        ["city"],
        embedding=[1.0, 0.0],
        top_k=1,
    )

    assert mock_client.search.call_args.kwargs["anns_field"] == "embedding"


@pytest.mark.parametrize("field", ["consistency_level", "collection_consistency_level"])
def test_invalid_consistency_level_rejected(field: str) -> None:
    with pytest.raises(ValidationError):
        MilvusOnlineStoreConfig(**{field: "Immediate"})


def _catalog_feature_view(tags: Optional[Dict[str, str]] = None) -> FeatureView:
    return FeatureView(
        name="products",
        entities=[
            Entity(
                name="product_id", join_keys=["product_id"], value_type=ValueType.INT64
            )
        ],
        ttl=timedelta(days=1),
        schema=[
            Field(name="product_id", dtype=Int64),
            Field(name="brand_id", dtype=String),
            Field(
                name="embedding",
                dtype=Array(Float32),
                vector_index=True,
                vector_search_metric="COSINE",
            ),
            Field(name="title", dtype=String),
            Field(name="price", dtype=Float32),
        ],
        tags=tags or {},
    )


def _product_key(product_id: int) -> EntityKeyProto:
    return EntityKeyProto(
        join_keys=["product_id"], entity_values=[ValueProto(int64_val=product_id)]
    )


def _write_products(
    store: MilvusOnlineStore, config: RepoConfig, fv: FeatureView
) -> None:
    def embedding(x: float, y: float) -> ValueProto:
        value = ValueProto()
        value.float_list_val.val.extend([x, y])
        return value

    now = datetime.now(timezone.utc)
    products = [
        (1, "acme", (1.0, 0.0), "Acme kettle"),
        (2, "acme", (0.9, 0.1), "Acme toaster"),
        (3, "globex", (1.0, 0.0), "Globex kettle"),
    ]
    store.online_write_batch(
        config,
        fv,
        [
            (
                _product_key(product_id),
                {
                    "brand_id": ValueProto(string_val=brand),
                    "embedding": embedding(*vector),
                    "title": ValueProto(string_val=title),
                },
                now,
                now,
            )
            for product_id, brand, vector, title in products
        ],
        progress=None,
    )


def _partition_key_field(
    store: MilvusOnlineStore, collection_name: str
) -> Optional[str]:
    assert store.client is not None
    fields = store.client.describe_collection(collection_name)["fields"]
    return next((f["name"] for f in fields if f.get("is_partition_key")), None)


@pytest.mark.parametrize(
    "online_store, tags",
    [
        ({}, {"milvus.partition_key": "brand_id"}),
        ({"partition_key": "brand_id"}, {}),
    ],
    ids=["feature_view_tag", "store_config"],
)
def test_partition_key_filtering(
    tmp_path: Path, online_store: Dict[str, Any], tags: Dict[str, str]
) -> None:
    config = _lite_config(tmp_path, **online_store)
    fv = _catalog_feature_view(tags)
    store = MilvusOnlineStore()
    store.update(config, [], [fv], [], [], partial=False)
    _write_products(store, config, fv)

    assert _partition_key_field(store, "test_milvus_products") == "brand_id"
    results = store.retrieve_online_documents_v2(
        config,
        fv,
        ["embedding", "brand_id", "title"],
        embedding=[1.0, 0.0],
        top_k=5,
        distance_metric="COSINE",
        filters=ComparisonFilter(type="eq", key="brand_id", value="acme"),
    )

    titles = sorted(values["title"].string_val for _, _, values in results if values)
    assert titles == ["Acme kettle", "Acme toaster"]


def test_store_partition_key_ignored_for_feature_views_without_the_field(
    tmp_path: Path,
) -> None:
    config = _lite_config(tmp_path, partition_key="brand_id")
    fv = _scalar_feature_view()
    store = MilvusOnlineStore()
    store.update(config, [], [fv], [], [], partial=False)

    assert _partition_key_field(store, "test_milvus_driver_stats") is None


def test_feature_view_tag_overrides_store_partition_key(tmp_path: Path) -> None:
    config = _lite_config(tmp_path, partition_key="brand_id")
    fv = _catalog_feature_view({"milvus.partition_key": "title"})
    store = MilvusOnlineStore()
    store.update(config, [], [fv], [], [], partial=False)

    assert _partition_key_field(store, "test_milvus_products") == "title"


@pytest.mark.parametrize(
    "online_store, partition_key, error",
    [
        ({}, "missing_field", "is not a field"),
        # Native numeric storage makes price a FLOAT, which can't be a partition key.
        ({"enable_openai_compatible_store": True}, "price", "must be INT64 or VARCHAR"),
    ],
)
@patch(f"{MILVUS_MODULE}.MilvusClient")
def test_invalid_partition_key(
    mock_client_cls: MagicMock,
    online_store: Dict[str, Any],
    partition_key: str,
    error: str,
) -> None:
    mock_client = _mock_client(mock_client_cls, has_collection=False)
    fv = _catalog_feature_view({"milvus.partition_key": partition_key})

    with pytest.raises(ValueError, match=error):
        MilvusOnlineStore()._get_or_create_collection(_mock_config(**online_store), fv)
    mock_client.create_collection.assert_not_called()


@patch(f"{MILVUS_MODULE}.MilvusClient")
def test_warns_when_existing_collection_lacks_partition_key(
    mock_client_cls: MagicMock, caplog: pytest.LogCaptureFixture
) -> None:
    mock_client = _mock_client(mock_client_cls, has_collection=True)
    mock_client.get_load_state.return_value = {"state": LoadState.Loaded}
    mock_client.describe_collection.return_value = {
        "collection_name": "test_milvus_products",
        "fields": [{"name": "brand_id", "type": DataType.VARCHAR, "params": {}}],
    }
    fv = _catalog_feature_view({"milvus.partition_key": "brand_id"})

    MilvusOnlineStore()._get_or_create_collection(_mock_config(), fv)

    assert "created without partition key 'brand_id'" in caplog.text
    mock_client.create_collection.assert_not_called()


@patch(f"{MILVUS_MODULE}.MilvusClient")
def test_partition_options_sent_only_for_partitioned_collections(
    mock_client_cls: MagicMock,
) -> None:
    mock_client = _mock_client(mock_client_cls, has_collection=False)
    config = _mock_config(
        partition_key="brand_id", num_partitions=32, partition_key_isolation=True
    )
    store = MilvusOnlineStore()

    store._get_or_create_collection(config, _catalog_feature_view())
    kwargs = mock_client.create_collection.call_args.kwargs
    assert kwargs["num_partitions"] == 32
    assert kwargs["properties"] == {"partitionkey.isolation": "true"}

    store._get_or_create_collection(config, _scalar_feature_view())
    kwargs = mock_client.create_collection.call_args.kwargs
    assert "num_partitions" not in kwargs and "properties" not in kwargs


@patch(f"{MILVUS_MODULE}.MilvusClient")
def test_partition_options_not_sent_when_unset(mock_client_cls: MagicMock) -> None:
    mock_client = _mock_client(mock_client_cls, has_collection=False)

    MilvusOnlineStore()._get_or_create_collection(
        _mock_config(partition_key="brand_id"), _catalog_feature_view()
    )

    kwargs = mock_client.create_collection.call_args.kwargs
    assert "num_partitions" not in kwargs and "properties" not in kwargs


def test_invalid_num_partitions_rejected() -> None:
    with pytest.raises(ValidationError, match="num_partitions"):
        MilvusOnlineStoreConfig(num_partitions=0)


def test_online_delete_by_entity_key_and_by_filter(tmp_path: Path) -> None:
    config = _lite_config(tmp_path)
    fv = _scalar_feature_view()
    store = MilvusOnlineStore()
    store.update(config, [], [fv], [], [], partial=False)
    _write_rows(
        store,
        config,
        fv,
        {
            driver_id: {
                "trips_today": ValueProto(float_val=float(driver_id)),
                "city": ValueProto(string_val=city),
            }
            for driver_id, city in [(1, "Paris"), (2, "Rome"), (3, "Rome")]
        },
    )

    store.online_delete(config, fv, [_entity_key(1)])
    rows = _read(store, config, fv, [1, 2, 3], ["city"])
    assert [row is None for row in rows] == [True, False, False]

    store.online_delete(
        config, fv, filters=ComparisonFilter(type="eq", key="city", value="Rome")
    )
    assert _read(store, config, fv, [1, 2, 3], ["city"]) == [None, None, None]

    # No tombstone is kept, so the row can be written again.
    _write_rows(
        store,
        config,
        fv,
        {
            1: {
                "trips_today": ValueProto(float_val=4.0),
                "city": ValueProto(string_val="Oslo"),
            }
        },
    )
    rows = _read(store, config, fv, [1], ["city"])
    assert rows[0] is not None and rows[0]["city"].string_val == "Oslo"


@pytest.mark.parametrize(
    "kwargs",
    [
        {},
        {
            "entity_keys": [_entity_key(1)],
            "filters": ComparisonFilter(type="eq", key="city", value="Rome"),
        },
        {"filters": CompoundFilter(type="and", filters=[])},
        {
            "filters": CompoundFilter(
                type="and",
                filters=[
                    ComparisonFilter(type="eq", key="brand_id", value="acme"),
                    CompoundFilter(type="or", filters=[]),
                ],
            )
        },
    ],
)
def test_online_delete_rejects_ambiguous_and_unbounded_calls(
    kwargs: Dict[str, Any],
) -> None:
    store = MilvusOnlineStore()
    store.client = MagicMock()

    with pytest.raises(ValueError):
        store.online_delete(_mock_config(), _scalar_feature_view(), **kwargs)

    store.client.delete.assert_not_called()


@patch(f"{MILVUS_MODULE}.MilvusClient")
def test_online_delete_does_not_create_a_missing_collection(
    mock_client_cls: MagicMock,
) -> None:
    mock_client = _mock_client(mock_client_cls, has_collection=False)
    store = MilvusOnlineStore()

    store.online_delete(_mock_config(), _scalar_feature_view(), [_entity_key(1)])
    store.online_delete(_mock_config(), _scalar_feature_view(), [])

    mock_client.create_collection.assert_not_called()
    mock_client.delete.assert_not_called()


@patch(f"{MILVUS_MODULE}.MilvusClient")
def test_online_delete_with_no_entity_keys_sends_nothing(
    mock_client_cls: MagicMock,
) -> None:
    MilvusOnlineStore().online_delete(
        _mock_config(), _scalar_feature_view(), entity_keys=[]
    )

    mock_client_cls.assert_not_called()


def _typed_feature_view(name: str, dtype: Any, **field_kwargs: Any) -> FeatureView:
    return FeatureView(
        name=name,
        entities=[_driver_entity()],
        ttl=timedelta(days=1),
        schema=[
            Field(name="driver_id", dtype=Int64),
            Field(name="value", dtype=dtype, **field_kwargs),
        ],
    )


_TYPED_VALUES: List[Tuple[Any, ValueProto]] = [
    (Bool, ValueProto(bool_val=False)),
    (Int32, ValueProto(int32_val=-7)),
    (Int64, ValueProto(int64_val=1 << 40)),
    (Float32, ValueProto(float_val=0.1)),
    (Float64, ValueProto(double_val=2.5)),
    (String, ValueProto(string_val="True")),
    (Bytes, ValueProto(bytes_val=b"\x00\xff")),
    (Bytes, ValueProto(bytes_val=b"")),
    (UnixTimestamp, ValueProto(unix_timestamp_val=1_700_000_000)),
    (Json, ValueProto(json_val='{"a": [1, 2]}')),
    (Array(String), ValueProto(string_list_val=StringList(val=["a", "b"]))),
    (Array(Int64), ValueProto(int64_list_val=Int64List(val=[1, 2, 3]))),
    (Map, python_values_to_proto_values([{"a": "x", "n": 1}], ValueType.MAP)[0]),
]


@pytest.mark.parametrize(
    "online_store",
    [{}, {"enable_openai_compatible_store": True}],
    ids=["varchar", "native_numerics"],
)
def test_every_feast_type_round_trips(
    tmp_path: Path, online_store: Dict[str, Any]
) -> None:
    config = _lite_config(tmp_path, **online_store)
    store = MilvusOnlineStore()

    for index, (dtype, value) in enumerate(_TYPED_VALUES):
        fv = _typed_feature_view(f"typed_{index}", dtype)
        store.update(config, [], [fv], [], [], partial=False)
        _write_rows(store, config, fv, {1: {"value": value}})
        rows = _read(store, config, fv, [1], ["value"])
        assert rows[0] is not None and rows[0]["value"] == value, dtype


@patch(f"{MILVUS_MODULE}.MilvusClient")
def test_column_types_follow_vector_index_and_vector_length(
    mock_client_cls: MagicMock,
) -> None:
    mock_client = _mock_client(mock_client_cls, has_collection=False)
    fv = FeatureView(
        name="catalog",
        entities=[_driver_entity()],
        ttl=timedelta(days=1),
        schema=[
            Field(name="driver_id", dtype=Int64),
            Field(
                name="embedding",
                dtype=Array(Float32),
                vector_index=True,
                vector_length=3,
            ),
            Field(name="history", dtype=Array(Float32)),
            Field(name="seen_at", dtype=UnixTimestamp),
        ],
    )

    for native, seen_at_type, history_type in [
        (False, DataType.VARCHAR, DataType.ARRAY),
        (True, DataType.INT64, DataType.ARRAY),
    ]:
        MilvusOnlineStore()._get_or_create_collection(
            _mock_config(embedding_dim=2, enable_openai_compatible_store=native), fv
        )
        schema = mock_client.create_collection.call_args.kwargs["schema"]
        fields = {field.name: field for field in schema.fields}
        assert fields["embedding"].dtype == DataType.FLOAT_VECTOR
        assert fields["embedding"].params["dim"] == 3
        assert fields["history"].dtype == history_type
        assert fields["seen_at"].dtype == seen_at_type
        assert PLACEHOLDER_VECTOR_FIELD not in fields


def test_missing_value_in_a_text_column_reads_as_null(tmp_path: Path) -> None:
    config = _lite_config(tmp_path)
    fv = _scalar_feature_view()
    store = MilvusOnlineStore()
    store.update(config, [], [fv], [], [], partial=False)

    _write_rows(
        store,
        config,
        fv,
        {1: {"trips_today": ValueProto(), "city": ValueProto(string_val="Paris")}},
    )
    rows = _read(store, config, fv, [1], ["trips_today", "city"])

    assert rows[0] is not None
    assert rows[0]["trips_today"].WhichOneof("val") is None
    assert rows[0]["city"].string_val == "Paris"


def test_nullable_tag_stores_null_instead_of_the_column_default(
    tmp_path: Path,
) -> None:
    config = _lite_config(tmp_path, enable_openai_compatible_store=True)
    fv = FeatureView(
        name="driver_stats",
        entities=[_driver_entity()],
        ttl=timedelta(days=1),
        schema=[
            Field(name="driver_id", dtype=Int64),
            Field(name="trips_today", dtype=Float32, tags={"milvus.nullable": "true"}),
            Field(name="rating", dtype=Float32),
        ],
    )
    store = MilvusOnlineStore()
    store.update(config, [], [fv], [], [], partial=False)
    assert store.client is not None
    description = store.client.describe_collection("test_milvus_driver_stats")
    nullable = {f["name"]: f.get("nullable", False) for f in description["fields"]}
    assert nullable["trips_today"] and not nullable["rating"]

    _write_rows(
        store, config, fv, {1: {"trips_today": ValueProto(), "rating": ValueProto()}}
    )
    rows = _read(store, config, fv, [1], ["trips_today", "rating"])

    assert rows[0] is not None
    assert rows[0]["trips_today"].WhichOneof("val") is None
    # A column that is not nullable keeps the type's default.
    assert rows[0]["rating"].float_val == 0.0


@pytest.mark.parametrize(
    "field, match",
    [
        (
            Field(name="driver_id", dtype=Int64, tags={"milvus.nullable": "true"}),
            "cannot be nullable",
        ),
        (
            Field(
                name="embedding",
                dtype=Array(Float32),
                vector_index=True,
                tags={"milvus.nullable": "true"},
            ),
            "cannot be nullable",
        ),
        (
            Field(name="city", dtype=String, tags={"milvus.nullable": "maybe"}),
            "invalid milvus.nullable tag",
        ),
    ],
    ids=["entity", "vector", "invalid"],
)
@patch(f"{MILVUS_MODULE}.MilvusClient")
def test_nullable_tag_is_rejected_where_a_value_is_required(
    mock_client_cls: MagicMock, field: Field, match: str
) -> None:
    mock_client = _mock_client(mock_client_cls, has_collection=False)
    schema = [Field(name="driver_id", dtype=Int64)] if field.name != "driver_id" else []
    fv = FeatureView(
        name="driver_stats",
        entities=[_driver_entity()],
        ttl=timedelta(days=1),
        schema=schema + [field],
    )

    with pytest.raises(ValueError, match=match):
        MilvusOnlineStore()._get_or_create_collection(_mock_config(), fv)

    mock_client.create_collection.assert_not_called()


def test_search_hits_decode_values_like_reads(tmp_path: Path) -> None:
    config = _lite_config(tmp_path)
    fv = FeatureView(
        name="documents",
        entities=[_driver_entity()],
        ttl=timedelta(days=1),
        schema=[
            Field(name="driver_id", dtype=Int64),
            Field(
                name="embedding",
                dtype=Array(Float32),
                vector_index=True,
                vector_search_metric="COSINE",
            ),
            Field(name="flag", dtype=Bool),
            Field(name="blob", dtype=Bytes),
            Field(name="doc", dtype=Json),
            Field(name="tags", dtype=Array(String)),
            Field(name="labels", dtype=Map),
        ],
    )
    values = {
        "embedding": ValueProto(float_list_val=FloatList(val=[1.0, 0.0])),
        "flag": ValueProto(bool_val=False),
        "blob": ValueProto(bytes_val=b"\x00\xff"),
        "doc": ValueProto(json_val='{"a": 1}'),
        "tags": ValueProto(string_list_val=StringList(val=["a", "b"])),
        "labels": python_values_to_proto_values([{"a": "x"}], ValueType.MAP)[0],
    }
    features = ["flag", "blob", "doc", "tags", "labels"]
    store = MilvusOnlineStore()
    store.update(config, [], [fv], [], [], partial=False)
    _write_rows(store, config, fv, {1: values})

    hits = store.retrieve_online_documents_v2(config, fv, features, [1.0, 0.0], top_k=1)

    assert len(hits) == 1
    _, _, hit = hits[0]
    assert hit is not None
    expected = {name: values[name] for name in features}
    assert {name: hit[name] for name in features} == expected
    assert _read(store, config, fv, [1], features) == [expected]


def test_entity_columns_use_the_same_encoding_as_features(tmp_path: Path) -> None:
    config = _lite_config(tmp_path)
    fv = FeatureView(
        name="devices",
        entities=[
            Entity(name="device", join_keys=["device"], value_type=ValueType.BYTES),
            Entity(
                name="seen", join_keys=["seen"], value_type=ValueType.UNIX_TIMESTAMP
            ),
        ],
        ttl=timedelta(days=1),
        schema=[
            Field(name="device", dtype=Bytes),
            Field(name="seen", dtype=UnixTimestamp),
            Field(name="city", dtype=String),
        ],
    )
    key = EntityKeyProto(
        join_keys=["device", "seen"],
        entity_values=[
            ValueProto(bytes_val=b"\x00\xff"),
            ValueProto(unix_timestamp_val=1_700_000_000),
        ],
    )
    store = MilvusOnlineStore()
    store.update(config, [], [fv], [], [], partial=False)
    now = datetime.now(timezone.utc)
    store.online_write_batch(
        config, fv, [(key, {"city": ValueProto(string_val="Oslo")}, now, now)], None
    )

    _, values = store.online_read(config, fv, [key], ["device", "seen", "city"])[0]

    assert values == {
        "device": ValueProto(bytes_val=b"\x00\xff"),
        "seen": ValueProto(unix_timestamp_val=1_700_000_000),
        "city": ValueProto(string_val="Oslo"),
    }


@patch(f"{MILVUS_MODULE}.MilvusClient")
def test_bool_array_cannot_be_a_vector_field(mock_client_cls: MagicMock) -> None:
    mock_client = _mock_client(mock_client_cls, has_collection=False)
    fv = _typed_feature_view("flags", Array(Bool), vector_index=True)

    with pytest.raises(ValueError, match="binary vectors are not supported"):
        MilvusOnlineStore()._get_or_create_collection(_mock_config(), fv)

    mock_client.create_collection.assert_not_called()


@patch(f"{MILVUS_MODULE}.MilvusClient")
def test_native_types_get_json_and_array_columns(mock_client_cls: MagicMock) -> None:
    mock_client = _mock_client(mock_client_cls, has_collection=False)
    fv = FeatureView(
        name="catalog",
        entities=[_driver_entity()],
        ttl=timedelta(days=1),
        schema=[
            Field(name="driver_id", dtype=Int64),
            Field(name="attributes", dtype=Json),
            Field(name="labels", dtype=Map),
            Field(name="tags", dtype=Array(String), tags={"milvus.max_capacity": "16"}),
            Field(name="counts", dtype=Array(Int64)),
            Field(name="blobs", dtype=Array(Bytes)),
        ],
    )

    MilvusOnlineStore()._get_or_create_collection(_mock_config(), fv)

    fields = {
        field.name: field.to_dict()
        for field in mock_client.create_collection.call_args.kwargs["schema"].fields
    }
    assert fields["attributes"]["type"] == DataType.JSON
    assert fields["attributes"]["nullable"] is True
    assert fields["labels"]["type"] == DataType.VARCHAR
    assert fields["tags"]["type"] == DataType.ARRAY
    assert fields["tags"]["nullable"] is True
    assert fields["tags"]["element_type"] == DataType.VARCHAR
    assert fields["tags"]["params"] == {"max_capacity": 16, "max_length": 65535}
    assert fields["counts"]["element_type"] == DataType.INT64
    assert fields["counts"]["params"] == {"max_capacity": 4096}
    assert fields["blobs"]["type"] == DataType.VARCHAR


_NATIVE_COMPLEX_VALUES: List[Tuple[Any, ValueProto]] = [
    (Json, ValueProto(json_val='{"a": [1, 2], "b": "x"}')),
    (Map, python_values_to_proto_values([{"a": "x", "n": 1}], ValueType.MAP)[0]),
    (
        Struct({"a": Int64}),
        python_values_to_proto_values([{"a": 1}], ValueType.STRUCT)[0],
    ),
    (Json, ValueProto(json_val="[]")),
    (Array(String), ValueProto(string_list_val=StringList(val=["a", "b"]))),
    (Array(String), ValueProto(string_list_val=StringList(val=[]))),
    (Array(Int64), ValueProto(int64_list_val=Int64List(val=[1, 2, 3]))),
    (Array(Bool), ValueProto(bool_list_val=BoolList(val=[True, False]))),
    (Array(Float32), ValueProto(float_list_val=FloatList(val=[0.5, 1.5]))),
    (Array(Json), ValueProto(json_list_val=StringList(val=[]))),
    (
        Array(Json),
        python_values_to_proto_values([['{"a": 1}', '{"b": 2}']], ValueType.JSON_LIST)[
            0
        ],
    ),
    (
        Array(Map),
        python_values_to_proto_values([[{"a": 1}, {"a": 2}]], ValueType.MAP_LIST)[0],
    ),
]


def test_native_complex_values_round_trip(tmp_path: Path) -> None:
    config = _lite_config(tmp_path)
    store = MilvusOnlineStore()

    for index, (dtype, value) in enumerate(_NATIVE_COMPLEX_VALUES):
        fv = _typed_feature_view(f"native_{index}", dtype)
        store.update(config, [], [fv], [], [], partial=False)
        _write_rows(
            store, config, fv, {1: {"value": value}, 2: {"value": ValueProto()}}
        )
        rows = _read(store, config, fv, [1, 2], ["value"])
        assert rows[0] is not None and rows[0]["value"] == value, dtype
        assert rows[1] is not None and rows[1]["value"].WhichOneof("val") is None


def _attributes_feature_view(tags: Optional[Dict[str, str]] = None) -> FeatureView:
    return FeatureView(
        name="products",
        entities=[_driver_entity()],
        ttl=timedelta(days=1),
        schema=[
            Field(name="driver_id", dtype=Int64),
            Field(
                name="embedding",
                dtype=Array(Float32),
                vector_index=True,
                vector_search_metric="COSINE",
            ),
            Field(name="brand", dtype=String, tags={"milvus.index": "INVERTED"}),
            Field(name="attributes", dtype=Json, tags=tags),
            Field(name="tags", dtype=Array(String)),
        ],
    )


def _product_rows() -> Dict[int, Dict[str, ValueProto]]:
    return {
        1: {
            "embedding": ValueProto(float_list_val=FloatList(val=[1.0, 0.0])),
            "brand": ValueProto(string_val="acme"),
            "attributes": ValueProto(json_val='{"price": 10}'),
            "tags": ValueProto(string_list_val=StringList(val=["red", "sale"])),
        },
        2: {
            "embedding": ValueProto(float_list_val=FloatList(val=[0.0, 1.0])),
            "brand": ValueProto(string_val="globex"),
            "attributes": ValueProto(json_val='{"price": 50}'),
            "tags": ValueProto(string_list_val=StringList(val=["blue"])),
        },
    }


def test_filters_address_json_paths_and_array_elements(tmp_path: Path) -> None:
    config = _lite_config(tmp_path)
    fv = _attributes_feature_view()
    store = MilvusOnlineStore()
    store.update(config, [], [fv], [], [], partial=False)
    _write_rows(store, config, fv, _product_rows())

    hits = store.retrieve_online_documents_v2(
        config,
        fv,
        ["brand", "attributes"],
        [1.0, 0.0],
        top_k=5,
        filters=ComparisonFilter(type="gt", key='attributes["price"]', value=20),
    )
    assert [hit["brand"].string_val for _, _, hit in hits if hit] == ["globex"]

    store.online_delete(
        config, fv, filters=ComparisonFilter(type="eq", key="tags[0]", value="blue")
    )
    assert [row is None for row in _read(store, config, fv, [1, 2], ["brand"])] == [
        False,
        True,
    ]


@pytest.mark.parametrize(
    "key, valid",
    [
        ("brand", True),
        ('attributes["price"]', True),
        ('attributes["a"]["b"]', True),
        ("tags[0]", True),
        ("brand-id", False),
        ('attributes["price', False),
        ("brand; drop", False),
    ],
)
def test_filter_keys_allow_json_paths_and_array_elements(key: str, valid: bool) -> None:
    translator = MilvusFilterTranslator()
    comparison = ComparisonFilter(type="eq", key=key, value=1)

    if valid:
        assert translator.translate(comparison) == f"{key} == 1"
    else:
        with pytest.raises(ValueError, match="Invalid filter key"):
            translator.translate(comparison)


@patch(f"{MILVUS_MODULE}.MilvusClient")
def test_index_tags_create_scalar_and_json_path_indexes(
    mock_client_cls: MagicMock,
) -> None:
    mock_client = _mock_client(mock_client_cls, has_collection=False)
    fv = _attributes_feature_view(
        tags={
            "milvus.json_indexes": (
                '[{"json_path": "attributes[\\"price\\"]", "json_cast_type": "double"}]'
            )
        }
    )

    MilvusOnlineStore()._get_or_create_collection(_mock_config(), fv)

    created = _created_indexes(mock_client)
    assert created["brand"]["index_type"] == "INVERTED"
    assert created["brand"]["index_name"] == "scalar_index_brand"
    assert created["attributes"]["index_name"] == "json_index_attributes_0"
    assert created["attributes"]["index_type"] == "INVERTED"
    assert created["attributes"]["json_path"] == 'attributes["price"]'
    assert created["attributes"]["json_cast_type"] == "double"
    assert created["embedding"]["index_type"] == "FLAT"


@pytest.mark.parametrize(
    "field, online_store, match",
    [
        (
            Field(name="brand", dtype=String, tags={"milvus.index_params": "{}"}),
            {},
            "without milvus.index",
        ),
        (
            Field(
                name="brand",
                dtype=String,
                tags={"milvus.index": "INVERTED", "milvus.index_params": "nope"},
            ),
            {},
            "must be a JSON dict",
        ),
        (
            Field(
                name="brand",
                dtype=String,
                tags={"milvus.json_indexes": '[{"json_path": "brand"}]'},
            ),
            {},
            "not stored as JSON",
        ),
        (
            Field(
                name="embedding",
                dtype=Array(Float32),
                vector_index=True,
                tags={"milvus.index": "INVERTED"},
            ),
            {},
            "is a vector",
        ),
        (
            Field(name="tags", dtype=Array(String), tags={"milvus.max_capacity": "0"}),
            {},
            "milvus.max_capacity tag must be",
        ),
        (
            Field(name="price", dtype=Float64, tags={"milvus.enable_match": "true"}),
            {},
            "not a String feature",
        ),
        (
            Field(name="title", dtype=String, tags={"milvus.enable_match": "yes"}),
            {},
            "must be 'true' or 'false'",
        ),
        (
            Field(name="title", dtype=String, tags={"milvus.analyzer_params": "[]"}),
            {},
            "milvus.analyzer_params must be a JSON dict",
        ),
        (
            Field(name="price", dtype=Float64, tags={"milvus.bm25": "true"}),
            {},
            "not a String feature",
        ),
        (
            Field(
                name="title",
                dtype=String,
                tags={"milvus.bm25_index_params": '{"bm25_b": 0.3}'},
            ),
            {},
            "without milvus.bm25",
        ),
    ],
    ids=[
        "params_without_index",
        "bad_json",
        "json_index_on_text",
        "vector",
        "capacity",
        "analysis_on_non_string",
        "match_not_boolean",
        "analyzer_not_object",
        "bm25_on_non_string",
        "bm25_params_without_bm25",
    ],
)
@patch(f"{MILVUS_MODULE}.MilvusClient")
def test_field_tags_are_validated(
    mock_client_cls: MagicMock, field: Field, online_store: Dict[str, Any], match: str
) -> None:
    mock_client = _mock_client(mock_client_cls, has_collection=False)
    fv = FeatureView(
        name="products",
        entities=[_driver_entity()],
        ttl=timedelta(days=1),
        schema=[Field(name="driver_id", dtype=Int64), field],
    )

    with pytest.raises(ValueError, match=match):
        MilvusOnlineStore()._get_or_create_collection(_mock_config(**online_store), fv)

    mock_client.create_collection.assert_not_called()


@pytest.mark.parametrize(
    "tags, expected",
    [
        (
            {"milvus.analyzer_params": '{"tokenizer": "whitespace"}'},
            {"enable_analyzer": True, "analyzer_params": {"tokenizer": "whitespace"}},
        ),
        (
            {"milvus.enable_match": "true"},
            {"enable_analyzer": True, "enable_match": True},
        ),
        (
            {
                "milvus.analyzer_params": '{"tokenizer": "whitespace"}',
                "milvus.enable_match": "true",
            },
            {
                "enable_analyzer": True,
                "analyzer_params": {"tokenizer": "whitespace"},
                "enable_match": True,
            },
        ),
        ({"milvus.enable_match": "false"}, {}),
    ],
    ids=["analyzer", "match", "both", "match_false"],
)
@patch(f"{MILVUS_MODULE}.MilvusClient")
def test_text_analysis_tags_set_field_params(
    mock_client_cls: MagicMock, tags: Dict[str, str], expected: Dict[str, Any]
) -> None:
    mock_client = _mock_client(mock_client_cls, has_collection=False)
    fv = FeatureView(
        name="products",
        entities=[_driver_entity()],
        ttl=timedelta(days=1),
        schema=[
            Field(name="driver_id", dtype=Int64),
            Field(name="title", dtype=String, tags=tags),
        ],
    )

    MilvusOnlineStore()._get_or_create_collection(_mock_config(), fv)

    schema = mock_client.create_collection.call_args.kwargs["schema"]
    params = next(field for field in schema.fields if field.name == "title").params
    text_params = {
        name: params[name]
        for name in ("enable_analyzer", "analyzer_params", "enable_match")
        if name in params
    }
    if "analyzer_params" in text_params:
        text_params["analyzer_params"] = json.loads(text_params["analyzer_params"])
    assert text_params == expected


@pytest.mark.parametrize(
    "tags, index_params",
    [
        ({}, {}),
        (
            {"milvus.bm25_index_params": '{"inverted_index_algo": "TAAT_NAIVE"}'},
            {"inverted_index_algo": "TAAT_NAIVE"},
        ),
    ],
    ids=["default_params", "index_params"],
)
@patch(f"{MILVUS_MODULE}.MilvusClient")
def test_bm25_tag_creates_output_function_and_index(
    mock_client_cls: MagicMock, tags: Dict[str, str], index_params: Dict[str, Any]
) -> None:
    mock_client = _mock_client(mock_client_cls, has_collection=False)
    fv = FeatureView(
        name="products",
        entities=[_driver_entity()],
        ttl=timedelta(days=1),
        schema=[
            Field(name="driver_id", dtype=Int64),
            Field(name="title", dtype=String, tags={"milvus.bm25": "true", **tags}),
        ],
    )

    MilvusOnlineStore()._get_or_create_collection(_mock_config(), fv)

    schema = mock_client.create_collection.call_args.kwargs["schema"]
    fields = {field.name: field for field in schema.fields}
    assert fields["title"].params["enable_analyzer"] is True
    assert fields["title_bm25"].dtype == DataType.SPARSE_FLOAT_VECTOR
    # The sparse output is the collection's vector field, so no placeholder.
    assert PLACEHOLDER_VECTOR_FIELD not in fields
    [function] = schema.functions
    assert (function.name, function.input_field_names, function.output_field_names) == (
        "title_bm25_fn",
        ["title"],
        ["title_bm25"],
    )
    assert _created_indexes(mock_client)["title_bm25"] == {
        "field_name": "title_bm25",
        "index_type": "SPARSE_INVERTED_INDEX",
        "index_name": "bm25_index_title",
        "metric_type": "BM25",
        **index_params,
    }


@patch(f"{MILVUS_MODULE}.MilvusClient")
def test_bm25_output_name_clash_is_rejected(mock_client_cls: MagicMock) -> None:
    mock_client = _mock_client(mock_client_cls, has_collection=False)
    fv = FeatureView(
        name="products",
        entities=[_driver_entity()],
        ttl=timedelta(days=1),
        schema=[
            Field(name="driver_id", dtype=Int64),
            Field(name="title", dtype=String, tags={"milvus.bm25": "true"}),
            Field(name="title_bm25", dtype=String),
        ],
    )

    with pytest.raises(ValueError, match="name of a milvus.bm25 output"):
        MilvusOnlineStore()._get_or_create_collection(_mock_config(), fv)

    mock_client.create_collection.assert_not_called()


def test_writes_leave_the_bm25_output_to_milvus(tmp_path: Path) -> None:
    config = _lite_config(tmp_path)
    fv = FeatureView(
        name="products",
        entities=[_driver_entity()],
        ttl=timedelta(days=1),
        schema=[
            Field(name="driver_id", dtype=Int64),
            Field(name="title", dtype=String, tags={"milvus.bm25": "true"}),
        ],
    )
    store = MilvusOnlineStore()
    store.update(config, [], [fv], [], [], partial=False)
    _write_rows(store, config, fv, {1: {"title": ValueProto(string_val="red wool")}})

    # A new store reads the collection's schema from Milvus, as another process would.
    store = MilvusOnlineStore()
    _write_rows(store, config, fv, {1: {"title": ValueProto(string_val="blue cotton")}})
    rows = _read(store, config, fv, [1], ["title"])

    assert rows[0] is not None
    assert rows[0]["title"].string_val == "blue cotton"


@patch(f"{MILVUS_MODULE}.MilvusClient")
def test_missing_tag_indexes_on_an_existing_collection_are_logged(
    mock_client_cls: MagicMock, caplog: pytest.LogCaptureFixture
) -> None:
    mock_client = _mock_client(mock_client_cls, has_collection=True)
    mock_client.get_load_state.return_value = {"state": LoadState.Loaded}
    mock_client.describe_collection.return_value = _existing_collection_description()
    mock_client.list_indexes.return_value = ["vector_index__placeholder_vector"]
    fv = FeatureView(
        name="driver_stats",
        entities=[_driver_entity()],
        ttl=timedelta(days=1),
        schema=[
            Field(name="driver_id", dtype=Int64),
            Field(name="trips_today", dtype=Float32),
            Field(name="city", dtype=String, tags={"milvus.index": "INVERTED"}),
        ],
    )

    MilvusOnlineStore()._get_or_create_collection(_mock_config(), fv)

    assert "scalar_index_city" in caplog.text
    mock_client.create_index.assert_not_called()


def test_json_null_reads_as_missing_and_json_scalars_are_rejected(
    tmp_path: Path,
) -> None:
    config = _lite_config(tmp_path)
    fv = _typed_feature_view("documents", Json)
    store = MilvusOnlineStore()
    store.update(config, [], [fv], [], [], partial=False)

    _write_rows(store, config, fv, {1: {"value": ValueProto(json_val="null")}})
    rows = _read(store, config, fv, [1], ["value"])
    assert rows[0] is not None and rows[0]["value"].WhichOneof("val") is None

    for text, match in [
        ('"text"', "not a top-level str"),
        ("12", "not a top-level int"),
        ("not json", "not valid JSON"),
    ]:
        with pytest.raises(ValueError, match=match):
            _write_rows(store, config, fv, {2: {"value": ValueProto(json_val=text)}})


def test_a_json_column_that_cannot_be_null_rejects_a_missing_value(
    tmp_path: Path,
) -> None:
    config = _lite_config(tmp_path)
    fv = _typed_feature_view("documents", Json, tags={"milvus.nullable": "false"})
    store = MilvusOnlineStore()
    store.update(config, [], [fv], [], [], partial=False)
    assert store.client is not None
    description = store.client.describe_collection("test_milvus_documents")
    assert not next(f for f in description["fields"] if f["name"] == "value").get(
        "nullable", False
    )

    with pytest.raises(ValueError, match="cannot be null"):
        _write_rows(store, config, fv, {1: {"value": ValueProto()}})


@pytest.mark.parametrize("timeout", [0, -1, float("nan"), float("inf")])
def test_invalid_mutation_timeout_rejected(timeout: float) -> None:
    with pytest.raises(ValidationError, match="mutation_timeout"):
        MilvusOnlineStoreConfig(mutation_timeout=timeout)


@pytest.mark.parametrize(
    "online_store, expected",
    [({}, {}), ({"mutation_timeout": 5}, {"timeout": 5})],
)
def test_mutation_timeout_sent_to_upserts_and_deletes(
    tmp_path: Path, online_store: Dict[str, Any], expected: Dict[str, Any]
) -> None:
    config = _lite_config(tmp_path, **online_store)
    fv = _scalar_feature_view()
    store = MilvusOnlineStore()
    store.update(config, [], [fv], [], [], partial=False)
    assert store.client is not None

    with (
        patch.object(store.client, "upsert", wraps=store.client.upsert) as upsert,
        patch.object(store.client, "delete", wraps=store.client.delete) as delete,
    ):
        _write_rows(store, config, fv, {1: {"city": ValueProto(string_val="Paris")}})
        store.online_delete(config, fv, [_entity_key(1)])

    for call in (upsert.call_args, delete.call_args):
        sent = {key: call.kwargs[key] for key in expected}
        assert sent == expected and ("timeout" in call.kwargs) == bool(expected)
    assert _read(store, config, fv, [1], ["city"]) == [None]


def _mismatched_collection_description() -> Dict[str, Any]:
    """The scalar collection without ``city``, with ``country`` and a 1-dim placeholder."""
    description = _existing_collection_description()
    description["fields"] = [
        field for field in description["fields"] if field["name"] != "city"
    ] + [{"name": "country", "type": DataType.VARCHAR, "params": {}}]
    for field in description["fields"]:
        if field["name"] == PLACEHOLDER_VECTOR_FIELD:
            field["params"] = {"dim": 1}
    return description


@patch(f"{MILVUS_MODULE}.MilvusClient")
def test_schema_mismatch_is_logged_by_default(
    mock_client_cls: MagicMock, caplog: pytest.LogCaptureFixture
) -> None:
    mock_client = _mock_client(mock_client_cls, has_collection=True)
    mock_client.get_load_state.return_value = {"state": LoadState.Loaded}
    mock_client.describe_collection.return_value = _mismatched_collection_description()

    MilvusOnlineStore()._get_or_create_collection(
        _mock_config(), _scalar_feature_view()
    )

    assert "field 'city' is not in the collection" in caplog.text
    assert "field 'country' is not in the feature view" in caplog.text
    assert PLACEHOLDER_VECTOR_FIELD not in caplog.text
    mock_client.create_collection.assert_not_called()


@patch(f"{MILVUS_MODULE}.MilvusClient")
def test_schema_mismatch_raises_when_configured(mock_client_cls: MagicMock) -> None:
    mock_client = _mock_client(mock_client_cls, has_collection=True)
    mock_client.get_load_state.return_value = {"state": LoadState.Loaded}
    mock_client.describe_collection.return_value = _mismatched_collection_description()
    store = MilvusOnlineStore()

    with pytest.raises(ValueError, match="field 'city' is not in the collection"):
        store._get_or_create_collection(
            _mock_config(fail_on_schema_mismatch=True), _scalar_feature_view()
        )

    assert store._collections == {}


@patch(f"{MILVUS_MODULE}.MilvusClient")
def test_vector_dimension_mismatch_is_reported(mock_client_cls: MagicMock) -> None:
    mock_client = _mock_client(mock_client_cls, has_collection=True)
    mock_client.get_load_state.return_value = {"state": LoadState.Loaded}
    mock_client.describe_collection.return_value = {
        "collection_name": "test_milvus_driver_embeddings",
        "fields": [
            {"name": "driver_id_pk", "type": DataType.VARCHAR, "params": {}},
            {"name": "event_ts", "type": DataType.INT64, "params": {}},
            {"name": "created_ts", "type": DataType.INT64, "params": {}},
            {"name": "driver_id", "type": DataType.VARCHAR, "params": {}},
            {"name": "embedding", "type": DataType.FLOAT_VECTOR, "params": {"dim": 3}},
            {"name": "city", "type": DataType.VARCHAR, "params": {}},
        ],
    }

    with pytest.raises(ValueError, match="dim 3, the feature view declares dim 2"):
        MilvusOnlineStore()._get_or_create_collection(
            _mock_config(embedding_dim=2, fail_on_schema_mismatch=True),
            _vector_feature_view(),
        )


def test_schema_mismatch_on_an_existing_collection(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    config = _lite_config(tmp_path)
    store = MilvusOnlineStore()
    store.update(config, [], [_scalar_feature_view()], [], [], partial=False)
    changed = FeatureView(
        name="driver_stats",
        entities=[_driver_entity()],
        ttl=timedelta(days=1),
        schema=[
            Field(name="driver_id", dtype=Int64),
            Field(name="trips_today", dtype=Float32),
            Field(name="city", dtype=String),
            Field(name="country", dtype=String),
        ],
    )

    # The same process applies the changed view: the cached collection is checked again.
    store.update(config, [], [changed], [], [], partial=False)
    assert "field 'country' is not in the collection" in caplog.text

    with pytest.raises(ValueError, match="field 'country' is not in the collection"):
        store.update(
            _lite_config(tmp_path, fail_on_schema_mismatch=True),
            [],
            [changed],
            [],
            [],
            partial=False,
        )


@pytest.mark.parametrize(
    "requested, expected",
    [
        (None, {"trips_today": 3.0, "city": "Paris"}),
        (["city"], {"city": "Paris"}),
        ([], None),
    ],
)
def test_online_read_requested_features(
    tmp_path: Path,
    requested: Optional[List[str]],
    expected: Optional[Dict[str, Any]],
) -> None:
    config = _lite_config(tmp_path)
    fv = _scalar_feature_view()
    store = MilvusOnlineStore()
    store.update(config, [], [fv], [], [], partial=False)
    _write_rows(
        store,
        config,
        fv,
        {
            1: {
                "trips_today": ValueProto(float_val=3.0),
                "city": ValueProto(string_val="Paris"),
            }
        },
    )

    results = store.online_read(config, fv, [_entity_key(1), _entity_key(2)], requested)

    assert results[1] == (None, None)
    if expected is None:
        assert results[0] == (None, None)
    else:
        ts, values = results[0]
        assert ts is not None and values is not None
        decoded = {
            name: value.string_val if name == "city" else value.float_val
            for name, value in values.items()
        }
        assert decoded == expected
