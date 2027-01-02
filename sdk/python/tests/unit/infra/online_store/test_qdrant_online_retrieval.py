"""Unit tests for Qdrant retrieve_online_documents_v2."""

# ruff: noqa: E402

import base64
import uuid
from datetime import UTC, datetime
from unittest.mock import MagicMock, patch

import pytest

pytest.importorskip("qdrant_client")

from qdrant_client import QdrantClient, models  # noqa: E402

from feast import Entity, FeatureView, Field, FileSource, RepoConfig  # noqa: E402
from feast.filter_models import ComparisonFilter, CompoundFilter
from feast.infra.key_encoding_utils import serialize_entity_key
from feast.infra.online_stores.qdrant_online_store.qdrant import (  # noqa: E402
    QdrantFilterTranslator,
    QdrantOnlineStore,
    QdrantOnlineStoreConfig,
    _decode_feature_value,
    _entity_key_bytes_from_payload,
    _parse_timestamp,
)
from feast.protos.feast.types.EntityKey_pb2 import EntityKey as EntityKeyProto
from feast.protos.feast.types.Value_pb2 import FloatList as FloatListProto
from feast.protos.feast.types.Value_pb2 import Int64List as Int64ListProto
from feast.protos.feast.types.Value_pb2 import Value as ValueProto
from feast.types import Array, Float32, Int64, String
from feast.value_type import ValueType


def _make_repo_config(**kwargs) -> RepoConfig:
    online_store = QdrantOnlineStoreConfig(
        host="localhost",
        port=6333,
        similarity="cosine",
        **kwargs,
    )
    return RepoConfig(
        project="test_project",
        registry="data/registry.db",
        provider="local",
        online_store=online_store,
        entity_key_serialization_version=3,
    )


def _make_document_fv() -> FeatureView:
    item = Entity(name="item_id", join_keys=["item_id"], value_type=ValueType.INT64)
    return FeatureView(
        name="documents",
        entities=[item],
        schema=[
            Field(name="embedding", dtype=Array(Float32), vector_index=True),
            Field(name="text_field", dtype=String),
            Field(name="item_id", dtype=Int64),
        ],
        source=FileSource(path="fake.parquet", timestamp_field="event_timestamp"),
    )


def _entity_key(item_id: int = 1) -> EntityKeyProto:
    return EntityKeyProto(
        join_keys=["item_id"],
        entity_values=[ValueProto(int64_val=item_id)],
    )


def test_entity_key_bytes_from_payload_handles_bytes_and_base64():
    raw = b"\x01\x02\x03"
    assert _entity_key_bytes_from_payload(raw) == raw
    encoded = base64.b64encode(raw).decode("utf-8")
    assert _entity_key_bytes_from_payload(encoded) == raw


def test_decode_feature_value_round_trip():
    original = ValueProto(string_val="hello")
    encoded = base64.b64encode(original.SerializeToString()).decode("utf-8")
    decoded = _decode_feature_value(encoded)
    assert decoded.string_val == "hello"


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("2024-01-01T12:00:00.000000", datetime(2024, 1, 1, 12, 0, 0)),
        ("2024-01-01T12:00:00", datetime(2024, 1, 1, 12, 0, 0)),
        (datetime(2024, 6, 1, 8, 30, 15), datetime(2024, 6, 1, 8, 30, 15)),
    ],
)
def test_parse_timestamp_handles_fractional_and_whole_seconds(raw, expected):
    assert _parse_timestamp(raw) == expected


def test_parse_timestamp_returns_none_for_missing_value():
    assert _parse_timestamp(None) is None


def test_build_v2_result_includes_requested_features_and_distance():
    entity_key = _entity_key(7)
    entity_key_bin = serialize_entity_key(
        entity_key, entity_key_serialization_version=3
    )
    title_proto = ValueProto(string_val="doc title")
    features_by_entity = {entity_key_bin: {"text_field": title_proto}}
    payload = {"timestamp": datetime(2024, 1, 1, 12, 0, 0)}

    ts, entity_proto, feature_dict = QdrantOnlineStore()._build_v2_result(
        entity_key_bin,
        payload,
        requested_features=["text_field", "embedding"],
        features_by_entity=features_by_entity,
        distance=0.91,
        text_rank=None,
        entity_key_serialization_version=3,
    )

    assert ts == payload["timestamp"]
    assert entity_proto is not None
    assert entity_proto.entity_values[0].int64_val == 7
    assert feature_dict is not None
    assert feature_dict["text_field"].string_val == "doc title"
    assert feature_dict["embedding"] == ValueProto()
    assert feature_dict["distance"].float_val == pytest.approx(0.91)


def test_retrieve_online_documents_v1_decodes_base64_entity_key():
    config = _make_repo_config()
    table = _make_document_fv()
    store = QdrantOnlineStore()
    entity_key = _entity_key(42)
    entity_key_bin = serialize_entity_key(
        entity_key, entity_key_serialization_version=3
    )

    text_proto = ValueProto(string_val="doc body")
    encoded_text = base64.b64encode(text_proto.SerializeToString()).decode("utf-8")
    hit_point = MagicMock()
    hit_point.payload = {
        "entity_key": base64.b64encode(entity_key_bin).decode("ascii"),
        "feature_value": encoded_text,
        "timestamp": "2024-01-01T12:00:00",
    }
    hit_point.score = 0.95
    hit_point.vector = {"": [0.1, 0.2, 0.3]}

    mock_client = MagicMock()
    mock_client.query_points.return_value = MagicMock(points=[hit_point])

    with patch.object(store, "_get_client", return_value=mock_client):
        results = store.retrieve_online_documents(
            config=config,
            table=table,
            requested_features=["text_field"],
            embedding=[0.1, 0.2, 0.3],
            top_k=1,
        )

    assert len(results) == 1
    ts, entity_proto, feature_proto, vector_proto, distance_proto = results[0]
    assert entity_proto is not None
    assert entity_proto.entity_values[0].int64_val == 42
    assert feature_proto is not None
    assert feature_proto.string_val == "doc body"
    assert distance_proto is not None
    assert distance_proto.float_val == pytest.approx(0.95)
    assert ts == datetime(2024, 1, 1, 12, 0, 0)


def test_retrieve_online_documents_v2_dense_search_joins_features():
    config = _make_repo_config()
    table = _make_document_fv()
    store = QdrantOnlineStore()
    entity_key = _entity_key(1)
    entity_key_bin = serialize_entity_key(
        entity_key, entity_key_serialization_version=3
    )

    import base64

    text_proto = ValueProto(string_val="hello world")
    encoded_text = base64.b64encode(text_proto.SerializeToString()).decode("utf-8")
    hit_payload = {
        "entity_key": base64.b64encode(entity_key_bin).decode("ascii"),
        "feature_name": "embedding",
        "feature_value": encoded_text,
        "timestamp": "2024-01-01T12:00:00.000000",
    }
    hit_point = MagicMock()
    hit_point.payload = hit_payload
    hit_point.score = 0.88

    scroll_point = MagicMock()
    scroll_point.payload = {
        "entity_key": base64.b64encode(entity_key_bin).decode("ascii"),
        "feature_name": "text_field",
        "feature_value": encoded_text,
    }

    mock_client = MagicMock()
    mock_client.query_points.return_value = MagicMock(points=[hit_point])
    mock_client.scroll.return_value = ([scroll_point], None)

    with patch.object(store, "_get_client", return_value=mock_client):
        results = store.retrieve_online_documents_v2(
            config=config,
            table=table,
            requested_features=["text_field", "embedding"],
            embedding=[0.1, 0.2, 0.3],
            top_k=1,
            filters=None,
        )

    assert len(results) == 1
    ts, entity_proto, feature_dict = results[0]
    assert entity_proto is not None
    assert feature_dict is not None
    assert feature_dict["text_field"].string_val == "hello world"
    assert feature_dict["distance"].float_val == pytest.approx(0.88)
    assert ts == datetime(2024, 1, 1, 12, 0, 0)

    query_kwargs = mock_client.query_points.call_args.kwargs
    assert query_kwargs["limit"] == 1
    assert query_kwargs["query"] == [0.1, 0.2, 0.3]


def _field_condition(key: str, **kwargs) -> models.FieldCondition:
    return models.FieldCondition(key=f"features.{key}", **kwargs)


FIELD_TYPES = {
    "category": ValueType.STRING,
    "tags": ValueType.STRING_LIST,
    "doc_uuid": ValueType.UUID,
    "year": ValueType.INT64,
    "published": ValueType.UNIX_TIMESTAMP,
    "price": ValueType.DOUBLE,
    "score": ValueType.FLOAT,
    "in_stock": ValueType.BOOL,
    "embedding": ValueType.FLOAT_LIST,
}


@pytest.mark.parametrize(
    ("filters", "expected"),
    [
        (
            ComparisonFilter(type="eq", key="category", value="news"),
            models.Filter(
                must=[
                    _field_condition("category", match=models.MatchValue(value="news"))
                ]
            ),
        ),
        (
            ComparisonFilter(
                type="eq",
                key="doc_uuid",
                value=uuid.UUID("12345678-1234-5678-1234-567812345678"),
            ),
            models.Filter(
                must=[
                    _field_condition(
                        "doc_uuid",
                        match=models.MatchValue(
                            value="12345678-1234-5678-1234-567812345678"
                        ),
                    )
                ]
            ),
        ),
        (
            ComparisonFilter(type="eq", key="in_stock", value=True),
            models.Filter(
                must=[_field_condition("in_stock", match=models.MatchValue(value=True))]
            ),
        ),
        (
            ComparisonFilter(type="eq", key="price", value=9),
            models.Filter(
                must=[_field_condition("price", range=models.Range(gte=9.0, lte=9.0))]
            ),
        ),
        (
            ComparisonFilter(type="eq", key="score", value=0.1),
            models.Filter(
                must=[
                    _field_condition(
                        "score",
                        range=models.Range(
                            gte=0.10000000149011612, lte=0.10000000149011612
                        ),
                    )
                ]
            ),
        ),
        (
            ComparisonFilter(type="eq", key="year", value=2024.0),
            models.Filter(
                must=[
                    _field_condition("year", range=models.Range(gte=2024.0, lte=2024.0))
                ]
            ),
        ),
        (
            ComparisonFilter(type="eq", key="year", value=2024.5),
            models.Filter(
                must=[
                    _field_condition("year", range=models.Range(gte=2024.5, lte=2024.5))
                ]
            ),
        ),
        (
            ComparisonFilter(type="ne", key="year", value=2024),
            models.Filter(
                must_not=[_field_condition("year", match=models.MatchValue(value=2024))]
            ),
        ),
        (
            ComparisonFilter(type="gte", key="price", value=10),
            models.Filter(
                must=[_field_condition("price", range=models.Range(gte=10.0))]
            ),
        ),
        (
            ComparisonFilter(
                type="lt", key="published", value=datetime(2024, 1, 1, tzinfo=UTC)
            ),
            models.Filter(
                must=[_field_condition("published", range=models.Range(lt=1704067200))]
            ),
        ),
        (
            ComparisonFilter(type="lt", key="published", value=datetime(2024, 1, 1)),
            models.Filter(
                must=[_field_condition("published", range=models.Range(lt=1704067200))]
            ),
        ),
        (
            ComparisonFilter(type="eq", key="tags", value="sale"),
            models.Filter(
                must=[_field_condition("tags", match=models.MatchValue(value="sale"))]
            ),
        ),
        (
            ComparisonFilter(type="in", key="category", value=["news", "sports"]),
            models.Filter(
                must=[
                    _field_condition(
                        "category", match=models.MatchAny(any=["news", "sports"])
                    )
                ]
            ),
        ),
        (
            ComparisonFilter(type="in", key="category", value=[]),
            models.Filter(
                must=[_field_condition("category", match=models.MatchAny(any=[]))]
            ),
        ),
        (
            ComparisonFilter(type="nin", key="year", value=[2023, 2024]),
            models.Filter(
                must_not=[
                    _field_condition("year", match=models.MatchAny(any=[2023, 2024]))
                ]
            ),
        ),
        (
            ComparisonFilter(type="in", key="price", value=[1.5, 2]),
            models.Filter(
                should=[
                    _field_condition("price", range=models.Range(gte=1.5, lte=1.5)),
                    _field_condition("price", range=models.Range(gte=2.0, lte=2.0)),
                ]
            ),
        ),
        (
            ComparisonFilter(type="in", key="in_stock", value=[True]),
            models.Filter(
                should=[
                    _field_condition("in_stock", match=models.MatchValue(value=True))
                ]
            ),
        ),
        (
            CompoundFilter(
                type="and",
                filters=[
                    ComparisonFilter(type="eq", key="category", value="news"),
                    CompoundFilter(
                        type="or",
                        filters=[
                            ComparisonFilter(type="gt", key="year", value=2020),
                            ComparisonFilter(type="eq", key="in_stock", value=True),
                        ],
                    ),
                ],
            ),
            models.Filter(
                must=[
                    _field_condition("category", match=models.MatchValue(value="news")),
                    models.Filter(
                        should=[
                            _field_condition("year", range=models.Range(gt=2020)),
                            _field_condition(
                                "in_stock", match=models.MatchValue(value=True)
                            ),
                        ]
                    ),
                ]
            ),
        ),
        (
            CompoundFilter(
                type="and",
                filters=[
                    CompoundFilter(type="or", filters=[]),
                    ComparisonFilter(type="eq", key="year", value=2024),
                ],
            ),
            models.Filter(
                must=[_field_condition("year", match=models.MatchValue(value=2024))]
            ),
        ),
        (CompoundFilter(type="or", filters=[]), None),
        (None, None),
    ],
)
def test_filter_translator_builds_qdrant_filter(filters, expected) -> None:
    assert QdrantFilterTranslator(FIELD_TYPES).translate(filters) == expected


@pytest.mark.parametrize(
    ("filters", "message"),
    [
        (ComparisonFilter(type="eq", key="missing", value="x"), "not a feature"),
        (ComparisonFilter(type="eq", key="embedding", value=1.0), "cannot be filtered"),
        (ComparisonFilter(type="in", key="category", value="news"), "list value"),
        (ComparisonFilter(type="gt", key="category", value="news"), "numeric"),
        (ComparisonFilter(type="gt", key="in_stock", value=True), "numeric"),
        (ComparisonFilter(type="eq", key="category", value=5), "does not match"),
        (ComparisonFilter(type="eq", key="category", value=None), "does not match"),
        (ComparisonFilter(type="eq", key="year", value="2024"), "does not match"),
        (ComparisonFilter(type="eq", key="year", value=True), "does not match"),
        (ComparisonFilter(type="eq", key="in_stock", value=1), "does not match"),
        (ComparisonFilter(type="eq", key="price", value=datetime(2024, 1, 1)), "type"),
        (ComparisonFilter(type="in", key="year", value=[1, "2"]), "does not match"),
    ],
)
def test_filter_translator_rejects_invalid_filters(filters, message) -> None:
    with pytest.raises(ValueError, match=message):
        QdrantFilterTranslator(FIELD_TYPES).translate(filters)


def _document_field_types():
    return {"text_field": ValueType.STRING, "item_id": ValueType.INT64}


def _empty_search_client() -> MagicMock:
    mock_client = MagicMock()
    mock_client.query_points.return_value = MagicMock(points=[])
    return mock_client


def test_retrieve_online_documents_v2_dense_search_applies_filters() -> None:
    store = QdrantOnlineStore()
    mock_client = _empty_search_client()
    filters = ComparisonFilter(type="eq", key="text_field", value="hello")

    with patch.object(store, "_get_client", return_value=mock_client):
        store.retrieve_online_documents_v2(
            config=_make_repo_config(),
            table=_make_document_fv(),
            requested_features=["text_field"],
            embedding=[0.1, 0.2, 0.3],
            top_k=1,
            filters=filters,
        )

    query_filter = mock_client.query_points.call_args.kwargs["query_filter"]
    assert query_filter == models.Filter(
        must=[
            models.FieldCondition(
                key="feature_name", match=models.MatchValue(value="embedding")
            ),
            QdrantFilterTranslator(_document_field_types()).translate(filters),
        ]
    )


def test_retrieve_online_documents_v2_text_search_applies_filters() -> None:
    store = QdrantOnlineStore()
    mock_client = _empty_search_client()
    filters = ComparisonFilter(type="eq", key="text_field", value="hello")

    with patch.object(store, "_get_client", return_value=mock_client):
        store.retrieve_online_documents_v2(
            config=_make_repo_config(text_search_enabled=True),
            table=_make_document_fv(),
            requested_features=["text_field"],
            embedding=None,
            top_k=1,
            query_string="hello",
            filters=filters,
        )

    query_kwargs = mock_client.query_points.call_args.kwargs
    assert query_kwargs["query_filter"] == QdrantFilterTranslator(
        _document_field_types()
    ).translate(filters)


def test_retrieve_online_documents_v2_hybrid_search_applies_filters() -> None:
    store = QdrantOnlineStore()
    mock_client = _empty_search_client()
    filters = ComparisonFilter(type="eq", key="text_field", value="hello")
    metadata_filter = QdrantFilterTranslator(_document_field_types()).translate(filters)

    with patch.object(store, "_get_client", return_value=mock_client):
        store.retrieve_online_documents_v2(
            config=_make_repo_config(text_search_enabled=True),
            table=_make_document_fv(),
            requested_features=["text_field"],
            embedding=[0.1, 0.2, 0.3],
            top_k=1,
            query_string="hello",
            filters=filters,
        )

    dense_prefetch, sparse_prefetch = mock_client.query_points.call_args.kwargs[
        "prefetch"
    ]
    assert metadata_filter in dense_prefetch.filter.must
    assert sparse_prefetch.filter == metadata_filter


def test_online_write_batch_adds_filter_payload_to_vector_points() -> None:
    config = _make_repo_config()
    table = _make_document_fv()
    store = QdrantOnlineStore()
    mock_client = MagicMock()
    values = {
        "embedding": ValueProto(float_list_val=FloatListProto(val=[0.1, 0.2, 0.3])),
        "text_field": ValueProto(string_val="hello"),
    }

    with patch.object(store, "_get_client", return_value=mock_client):
        store.online_write_batch(
            config,
            table,
            [(_entity_key(7), values, datetime(2024, 1, 1), None)],
            progress=None,
        )

    points = mock_client.upload_points.call_args.kwargs["points"]
    payloads = {point.payload["feature_name"]: point.payload for point in points}
    assert payloads["embedding"]["features"] == {"item_id": 7, "text_field": "hello"}
    assert "features" not in payloads["text_field"]
    mock_client.retrieve.assert_not_called()
    mock_client.batch_update_points.assert_not_called()


def _filtered_item_ids(store, config, table, category: str) -> list:
    results = store.retrieve_online_documents_v2(
        config=config,
        table=table,
        requested_features=["category"],
        embedding=[0.1, 0.2, 0.3],
        top_k=5,
        filters=ComparisonFilter(type="eq", key="category", value=category),
    )
    return [entity.entity_values[0].int64_val for _, entity, _ in results]


def test_filter_payload_follows_feature_updates() -> None:
    config = _make_repo_config()
    item = Entity(name="item_id", join_keys=["item_id"], value_type=ValueType.INT64)
    table = FeatureView(
        name="documents",
        entities=[item],
        schema=[
            Field(
                name="embedding",
                dtype=Array(Float32),
                vector_index=True,
                vector_length=3,
            ),
            Field(name="category", dtype=String),
        ],
        source=FileSource(path="fake.parquet", timestamp_field="event_timestamp"),
    )
    store = QdrantOnlineStore()
    embedding = ValueProto(float_list_val=FloatListProto(val=[0.1, 0.2, 0.3]))

    def write(item_id: int, values: dict, day: int) -> None:
        store.online_write_batch(
            config,
            table,
            [(_entity_key(item_id), values, datetime(2024, 1, day), None)],
            progress=None,
        )

    with patch.object(store, "_get_client", return_value=QdrantClient(":memory:")):
        store.create_collection(config, table)
        write(
            1, {"embedding": embedding, "category": ValueProto(string_val="public")}, 1
        )
        write(1, {"category": ValueProto(string_val="private")}, 2)
        write(2, {"category": ValueProto(string_val="public")}, 1)
        write(2, {"embedding": embedding}, 2)

        assert _filtered_item_ids(store, config, table, "public") == [2]
        assert _filtered_item_ids(store, config, table, "private") == [1]


def test_create_collection_adds_payload_indexes() -> None:
    config = _make_repo_config(payload_indexes=["text_field"])
    store = QdrantOnlineStore()
    mock_client = MagicMock()

    with patch.object(store, "_get_client", return_value=mock_client):
        store.create_collection(config, _make_document_fv())

    indexes = {
        call.kwargs["field_name"]: call.kwargs["field_schema"]
        for call in mock_client.create_payload_index.call_args_list
    }
    assert indexes["features.text_field"] == models.PayloadSchemaType.KEYWORD


def test_create_collection_skips_payload_indexes_the_feature_view_lacks() -> None:
    config = _make_repo_config(payload_indexes=["text_field", "missing"])
    store = QdrantOnlineStore()
    mock_client = MagicMock()

    with patch.object(store, "_get_client", return_value=mock_client):
        store.create_collection(config, _make_document_fv())

    indexed = [
        call.kwargs["field_name"]
        for call in mock_client.create_payload_index.call_args_list
    ]
    assert indexed == ["entity_key", "feature_name", "features.text_field"]


def test_create_collection_rejects_payload_index_on_unfilterable_feature() -> None:
    config = _make_repo_config(payload_indexes=["embedding"])
    store = QdrantOnlineStore()
    mock_client = MagicMock()

    with patch.object(store, "_get_client", return_value=mock_client):
        with pytest.raises(ValueError, match="cannot be filtered"):
            store.create_collection(config, _make_document_fv())
    mock_client.create_collection.assert_not_called()


def test_retrieve_online_documents_v2_requires_text_search_for_query_string():
    config = _make_repo_config(text_search_enabled=False)
    table = _make_document_fv()
    store = QdrantOnlineStore()

    with pytest.raises(ValueError, match="text_search_enabled"):
        store.retrieve_online_documents_v2(
            config=config,
            table=table,
            requested_features=["text_field"],
            embedding=None,
            top_k=1,
            query_string="hello",
        )


def test_retrieve_online_documents_v2_hybrid_uses_rrf_prefetch():
    config = _make_repo_config(text_search_enabled=True)
    table = _make_document_fv()
    store = QdrantOnlineStore()
    entity_key_bin = serialize_entity_key(
        _entity_key(2), entity_key_serialization_version=3
    )

    hit_point = MagicMock()
    hit_point.payload = {
        "entity_key": base64.b64encode(entity_key_bin).decode("ascii"),
        "feature_name": "embedding",
        "feature_value": "",
        "timestamp": "2024-01-01T12:00:00.000000",
    }
    hit_point.score = 0.75

    mock_client = MagicMock()
    mock_client.query_points.return_value = MagicMock(points=[hit_point])
    mock_client.scroll.return_value = ([], None)

    with patch.object(store, "_get_client", return_value=mock_client):
        store.retrieve_online_documents_v2(
            config=config,
            table=table,
            requested_features=["text_field"],
            embedding=[0.1, 0.2, 0.3],
            top_k=2,
            query_string="hello",
        )

    from qdrant_client import models

    query_kwargs = mock_client.query_points.call_args.kwargs
    assert len(query_kwargs["prefetch"]) == 2
    assert isinstance(query_kwargs["query"], models.FusionQuery)
    assert query_kwargs["limit"] == 4


def test_retrieve_online_documents_v2_hybrid_dedupes_entities_and_keeps_best_scores():
    config = _make_repo_config(text_search_enabled=True)
    table = _make_document_fv()
    store = QdrantOnlineStore()
    entity_key_a = serialize_entity_key(
        _entity_key(1), entity_key_serialization_version=3
    )
    entity_key_b = serialize_entity_key(
        _entity_key(2), entity_key_serialization_version=3
    )

    def _hit_point(entity_key_bin: bytes, feature_name: str, score: float):
        point = MagicMock()
        point.payload = {
            "entity_key": base64.b64encode(entity_key_bin).decode("ascii"),
            "feature_name": feature_name,
            "feature_value": "",
            "timestamp": "2024-01-01T12:00:00.000000",
        }
        point.score = score
        return point

    # Entity A appears twice (embedding then text_field with lower score).
    # Entity B appears once. With limit=top_k only one unique entity might
    # survive; with dedup + truncate we expect both up to top_k=2.
    points = [
        _hit_point(entity_key_a, "embedding", 0.9),
        _hit_point(entity_key_a, "text_field", 0.7),
        _hit_point(entity_key_b, "embedding", 0.8),
    ]

    mock_client = MagicMock()
    mock_client.query_points.return_value = MagicMock(points=points)
    mock_client.scroll.return_value = ([], None)

    with patch.object(store, "_get_client", return_value=mock_client):
        results = store.retrieve_online_documents_v2(
            config=config,
            table=table,
            requested_features=["text_field"],
            embedding=[0.1, 0.2, 0.3],
            top_k=2,
            query_string="hello",
        )

    assert len(results) == 2
    _, entity_a, features_a = results[0]
    _, entity_b, features_b = results[1]
    assert entity_a is not None
    assert entity_b is not None
    assert entity_a.entity_values[0].int64_val == 1
    assert entity_b.entity_values[0].int64_val == 2
    assert features_a is not None
    assert features_b is not None
    # In hybrid mode, distance holds the fused RRF score (first/best per entity).
    # text_rank is not populated because RRF doesn't preserve individual sub-scores.
    assert features_a["distance"].float_val == pytest.approx(0.9)
    assert "text_rank" not in features_a
    assert features_b["distance"].float_val == pytest.approx(0.8)


def test_online_write_batch_uses_document_for_sparse_vectors():
    from qdrant_client import models

    config = _make_repo_config(text_search_enabled=True)
    table = _make_document_fv()
    store = QdrantOnlineStore()
    entity_key = _entity_key(1)
    text_proto = ValueProto(string_val="hello world")
    embedding_proto = ValueProto(float_list_val=FloatListProto(val=[0.1, 0.2, 0.3]))

    mock_client = MagicMock()
    with patch.object(store, "_get_client", return_value=mock_client):
        store.online_write_batch(
            config=config,
            table=table,
            data=[
                (
                    entity_key,
                    {
                        "text_field": text_proto,
                        "embedding": embedding_proto,
                    },
                    datetime(2024, 1, 1, 12, 0, 0),
                    None,
                )
            ],
            progress=None,
        )

    points = mock_client.upload_points.call_args.kwargs["points"]
    text_point = next(p for p in points if p.payload["feature_name"] == "text_field")
    sparse_vector = text_point.vector["sparse"]
    assert isinstance(sparse_vector, models.Document)
    assert sparse_vector.text == "hello world"
    assert sparse_vector.model == "Qdrant/bm25"


def test_online_write_batch_uploads_document_points_separately():
    config = _make_repo_config(text_search_enabled=True)
    store = QdrantOnlineStore()
    mock_client = MagicMock()
    values = {
        "embedding": ValueProto(float_list_val=FloatListProto(val=[0.1, 0.2, 0.3])),
        "text_field": ValueProto(string_val="hello"),
    }

    with patch.object(store, "_get_client", return_value=mock_client):
        store.online_write_batch(
            config,
            _make_document_fv(),
            [(_entity_key(1), values, datetime(2024, 1, 1), None)],
            progress=None,
        )

    uploads = [
        [point.payload["feature_name"] for point in call.kwargs["points"]]
        for call in mock_client.upload_points.call_args_list
    ]
    assert uploads == [["embedding"], ["text_field"]]


def test_scroll_entity_features_groups_points():
    store = QdrantOnlineStore()
    entity_key_bin = serialize_entity_key(
        _entity_key(3), entity_key_serialization_version=3
    )
    import base64

    text_proto = ValueProto(string_val="chunk")
    encoded = base64.b64encode(text_proto.SerializeToString()).decode("utf-8")

    point = MagicMock()
    point.payload = {
        "entity_key": base64.b64encode(entity_key_bin).decode("ascii"),
        "feature_name": "text_field",
        "feature_value": encoded,
    }
    mock_client = MagicMock()
    mock_client.scroll.return_value = ([point], None)

    rows = store._scroll_entity_features(
        mock_client,
        "documents",
        [entity_key_bin],
        ["text_field"],
    )

    assert entity_key_bin in rows
    assert rows[entity_key_bin][1]["text_field"].string_val == "chunk"


def test_update_creates_only_missing_collections() -> None:
    config = _make_repo_config()
    store = QdrantOnlineStore()
    existing = _make_document_fv()
    missing = FeatureView(
        name="new_documents",
        entities=[Entity(name="item_id", join_keys=["item_id"])],
        schema=existing.schema,
        source=existing.batch_source,
    )
    mock_client = MagicMock()
    mock_client.collection_exists.side_effect = lambda collection_name: (
        collection_name == "test_project.documents"
    )

    with patch.object(store, "_get_client", return_value=mock_client):
        store.update(config, [], [existing, missing], [], [], partial=False)

    created = [
        call.kwargs["collection_name"]
        for call in mock_client.create_collection.call_args_list
    ]
    assert created == ["test_project.new_documents"]


def test_online_read_returns_rows_in_entity_key_order() -> None:
    config = _make_repo_config()
    store = QdrantOnlineStore()
    found_key = serialize_entity_key(_entity_key(1), entity_key_serialization_version=3)
    encoded_key = base64.b64encode(found_key).decode("ascii")
    text_proto = ValueProto(string_val="hello")

    def point(feature_name: str, timestamp: str) -> MagicMock:
        record = MagicMock()
        record.payload = {
            "entity_key": encoded_key,
            "feature_name": feature_name,
            "feature_value": base64.b64encode(text_proto.SerializeToString()).decode(
                "ascii"
            ),
            "timestamp": timestamp,
        }
        return record

    mock_client = MagicMock()
    mock_client.scroll.return_value = (
        [
            point("text_field", "2024-01-01T12:00:00"),
            point("embedding", "2024-01-02T12:00:00"),
        ],
        None,
    )

    with patch.object(store, "_get_client", return_value=mock_client):
        results = store.online_read(
            config,
            _make_document_fv(),
            [_entity_key(2), _entity_key(1)],
            requested_features=["text_field", "embedding"],
        )

    assert results[0] == (None, None)
    timestamp, features = results[1]
    assert timestamp == datetime(2024, 1, 2, 12, 0, 0)
    assert features is not None
    assert features["text_field"].string_val == "hello"
    assert set(features) == {"text_field", "embedding"}
    scroll_kwargs = mock_client.scroll.call_args.kwargs
    assert scroll_kwargs["collection_name"] == "test_project.documents"


def test_online_write_batch_uses_stable_point_ids_and_latest_rows() -> None:
    config = _make_repo_config()
    store = QdrantOnlineStore()
    mock_client = MagicMock()
    newer = {"text_field": ValueProto(string_val="newer")}
    older = {"text_field": ValueProto(string_val="older")}

    with patch.object(store, "_get_client", return_value=mock_client):
        store.online_write_batch(
            config,
            _make_document_fv(),
            [
                (_entity_key(1), newer, datetime(2024, 1, 2), None),
                (_entity_key(1), older, datetime(2024, 1, 1), None),
            ],
            progress=None,
        )
        first_points = mock_client.upload_points.call_args.kwargs["points"]
        store.online_write_batch(
            config,
            _make_document_fv(),
            [(_entity_key(1), older, datetime(2024, 1, 1), None)],
            progress=None,
        )
        second_points = mock_client.upload_points.call_args.kwargs["points"]

    assert len(first_points) == 1
    assert _decode_feature_value(
        first_points[0].payload["feature_value"]
    ).string_val == ("newer")
    assert first_points[0].id == second_points[0].id


def test_online_write_batch_uses_only_the_vector_index_feature_as_vector() -> None:
    config = _make_repo_config()
    item = Entity(name="item_id", join_keys=["item_id"], value_type=ValueType.INT64)
    table = FeatureView(
        name="documents",
        entities=[item],
        schema=[
            Field(name="embedding", dtype=Array(Float32), vector_index=True),
            Field(name="scores", dtype=Array(Float32)),
            Field(name="tag_ids", dtype=Array(Int64)),
            Field(name="item_id", dtype=Int64),
        ],
        source=FileSource(path="fake.parquet", timestamp_field="event_timestamp"),
    )
    store = QdrantOnlineStore()
    mock_client = MagicMock()
    values = {
        "embedding": ValueProto(float_list_val=FloatListProto(val=[0.5, 0.5])),
        "scores": ValueProto(float_list_val=FloatListProto(val=[0.1, 0.9])),
        "tag_ids": ValueProto(int64_list_val=Int64ListProto(val=[3, 4])),
    }

    with patch.object(store, "_get_client", return_value=mock_client):
        store.online_write_batch(
            config,
            table,
            [(_entity_key(1), values, datetime(2024, 1, 1), None)],
            progress=None,
        )

    points = mock_client.upload_points.call_args.kwargs["points"]
    vectors = {point.payload["feature_name"]: point.vector for point in points}
    assert vectors == {"embedding": {"": [0.5, 0.5]}, "scores": {}, "tag_ids": {}}


def test_online_write_batch_reports_progress() -> None:
    store = QdrantOnlineStore()
    progress = MagicMock()
    rows = [
        (
            _entity_key(i),
            {"text_field": ValueProto(string_val="x")},
            datetime(2024, 1, 1),
            None,
        )
        for i in range(3)
    ]

    with patch.object(store, "_get_client", return_value=MagicMock()):
        store.online_write_batch(
            _make_repo_config(), _make_document_fv(), rows, progress=progress
        )

    progress.assert_called_once_with(3)


def test_update_adds_payload_indexes_to_existing_collections() -> None:
    config = _make_repo_config(payload_indexes=["text_field"])
    store = QdrantOnlineStore()
    mock_client = MagicMock()
    mock_client.collection_exists.return_value = True

    with patch.object(store, "_get_client", return_value=mock_client):
        store.update(config, [], [_make_document_fv()], [], [], partial=False)

    mock_client.create_collection.assert_not_called()
    mock_client.create_payload_index.assert_called_once_with(
        collection_name="test_project.documents",
        field_name="features.text_field",
        field_schema=models.PayloadSchemaType.KEYWORD,
    )


def _make_project(project: str, view: str = "documents"):
    """A project's config and its only feature view."""
    config = _make_repo_config()
    config.project = project
    table = FeatureView(
        name=view,
        entities=[Entity(name="item_id", join_keys=["item_id"])],
        schema=[
            Field(
                name="embedding",
                dtype=Array(Float32),
                vector_index=True,
                vector_length=3,
            ),
            Field(name="text_field", dtype=String),
        ],
        source=FileSource(path="fake.parquet", timestamp_field="event_timestamp"),
    )
    return config, table


def _write_document(store, config, table, text: str) -> None:
    values = {
        "embedding": ValueProto(float_list_val=FloatListProto(val=[0.1, 0.2, 0.3])),
        "text_field": ValueProto(string_val=text),
    }
    store.online_write_batch(
        config,
        table,
        [(_entity_key(1), values, datetime(2024, 1, 1), None)],
        progress=None,
    )


def _read_documents(store, config, table) -> tuple:
    """What online_read and both document searches return for the project."""
    query = [0.1, 0.2, 0.3]
    _, features = store.online_read(config, table, [_entity_key(1)], ["text_field"])[0]
    v1 = store.retrieve_online_documents(config, table, ["text_field"], query, 5)
    v2 = store.retrieve_online_documents_v2(config, table, ["text_field"], query, 5)
    return (
        features["text_field"].string_val if features else None,
        len(v1),
        [values["text_field"].string_val for _, _, values in v2 if values],
    )


@pytest.mark.parametrize("removal", ["teardown", "update"])
@pytest.mark.parametrize(
    "project_a, project_b",
    [
        (("team_a", "documents"), ("team_b", "documents")),
        # Both would be a_b_c if the names were joined with an underscore.
        (("a_b", "c"), ("a", "b_c")),
    ],
)
def test_projects_on_one_server_do_not_share_data(
    project_a, project_b, removal: str
) -> None:
    config_a, table_a = _make_project(*project_a)
    config_b, table_b = _make_project(*project_b)
    store = QdrantOnlineStore()

    with patch.object(store, "_get_client", return_value=QdrantClient(":memory:")):
        store.update(config_a, [], [table_a], [], [], partial=False)
        store.update(config_b, [], [table_b], [], [], partial=False)
        _write_document(store, config_a, table_a, "from project a")
        documents_a = _read_documents(store, config_a, table_a)
        assert documents_a[0] == "from project a"
        assert documents_a[1] > 0
        assert documents_a[2] == ["from project a"]
        assert _read_documents(store, config_b, table_b) == (None, 0, [])

        _write_document(store, config_b, table_b, "from project b")
        if removal == "teardown":
            store.teardown(config_b, [table_b], [])
        else:
            store.update(config_b, [table_b], [], [], [], partial=False)

        assert _read_documents(store, config_a, table_a) == documents_a


def test_update_warns_about_collection_named_without_project(caplog) -> None:
    team_a, table = _make_project("team_a")
    store = QdrantOnlineStore()
    client = QdrantClient(":memory:")
    client.create_collection(
        "documents",
        vectors_config=models.VectorParams(size=3, distance=models.Distance.COSINE),
    )

    with patch.object(store, "_get_client", return_value=client):
        store.update(team_a, [], [table], [], [], partial=False)
        assert "no longer reads the collection 'documents'" in caplog.text

        caplog.clear()
        store.update(team_a, [], [table], [], [], partial=False)
        assert "no longer reads" not in caplog.text

    assert client.collection_exists("documents")
    assert client.collection_exists("team_a.documents")
