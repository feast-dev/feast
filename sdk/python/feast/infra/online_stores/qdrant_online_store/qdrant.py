from __future__ import absolute_import

import base64
import logging
import struct
import uuid
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple, Union

from qdrant_client import QdrantClient, models

from feast import Entity, FeatureView, RepoConfig
from feast.filter_models import (
    ComparisonFilter,
    CompoundFilter,
    FilterTranslator,
    FilterType,
)
from feast.infra.key_encoding_utils import (
    deserialize_entity_key,
    serialize_entity_key,
)
from feast.infra.online_stores.online_store import OnlineStore
from feast.infra.online_stores.vector_store import VectorStoreConfig
from feast.protos.feast.types.EntityKey_pb2 import EntityKey as EntityKeyProto
from feast.protos.feast.types.Value_pb2 import Value as ValueProto
from feast.repo_config import FeastConfigBaseModel
from feast.types import PrimitiveFeastType
from feast.utils import (
    _build_retrieve_online_document_record,
    _get_feature_view_vector_field_metadata,
    to_naive_utc,
)
from feast.value_type import ValueType

SCROLL_SIZE = 1000

# Point IDs derive from the entity key and feature name, so a rewrite replaces the point.
POINT_ID_NAMESPACE = uuid.UUID("3c1a6f0e-8b7d-4c52-9f0a-2d6e5b4a7c91")

FILTER_PAYLOAD_KEY = "features"

_FeatureWrite = Tuple[ValueProto, datetime, Optional[datetime]]

FILTER_SCHEMAS = {
    getattr(ValueType, base + suffix): schema
    for base, schema in (
        ("STRING", models.PayloadSchemaType.KEYWORD),
        ("UUID", models.PayloadSchemaType.KEYWORD),
        ("TIME_UUID", models.PayloadSchemaType.KEYWORD),
        ("INT32", models.PayloadSchemaType.INTEGER),
        ("INT64", models.PayloadSchemaType.INTEGER),
        ("UNIX_TIMESTAMP", models.PayloadSchemaType.INTEGER),
        ("BOOL", models.PayloadSchemaType.BOOL),
    )
    for suffix in ("", "_LIST", "_SET")
}
FILTER_SCHEMAS[ValueType.FLOAT] = models.PayloadSchemaType.FLOAT
FILTER_SCHEMAS[ValueType.DOUBLE] = models.PayloadSchemaType.FLOAT

_FILTER_PROTO_KINDS = {
    f"{value_type.name.lower()}_val" for value_type in FILTER_SCHEMAS
}

DISTANCE_MAPPING = {
    "cosine": models.Distance.COSINE,
    "l2": models.Distance.EUCLID,
    "dot": models.Distance.DOT,
    "l1": models.Distance.MANHATTAN,
}


class QdrantOnlineStoreConfig(FeastConfigBaseModel, VectorStoreConfig):
    """
    Configuration for the Qdrant online store.
    """

    type: str = "qdrant"

    location: Optional[str] = None
    url: Optional[str] = None
    port: Optional[int] = 6333
    grpc_port: int = 6334
    prefer_grpc: bool = False
    https: Optional[bool] = None
    api_key: Optional[str] = None
    prefix: Optional[str] = None
    timeout: Optional[int] = None
    host: Optional[str] = None
    path: Optional[str] = None

    # The name of the vector to use.
    # Defaults to the single, unnamed vector
    # Reference: https://qdrant.tech/documentation/concepts/vectors/#named-vectors
    vector_name: str = ""
    # The number of point to write in a single request
    write_batch_size: Optional[int] = 64
    # Await for the upload results to be applied on the server side.
    # If `true`, each request will explicitly wait for the confirmation of completion. Might be slower.
    # If `false`, each reequest will return immediately after receiving an acknowledgement.
    upload_wait: bool = True
    vector_enabled: Optional[bool] = True
    # Opt-in hybrid keyword search via Qdrant sparse vectors + RRF fusion.
    text_search_enabled: Optional[bool] = False
    sparse_vector_name: str = "sparse"
    sparse_embedding_model: str = "Qdrant/bm25"
    # STRING feature to index for sparse/hybrid search. Defaults to the first string feature.
    text_feature: Optional[str] = None
    # Features and join keys to index for filtering, in each feature view that has them.
    payload_indexes: List[str] = []


def _dense_vector_using(config: QdrantOnlineStoreConfig) -> Optional[str]:
    return config.vector_name or None


def _entity_key_bytes_from_payload(raw: Any) -> Optional[bytes]:
    if raw is None:
        return None
    if isinstance(raw, bytes):
        return raw
    if isinstance(raw, str):
        try:
            return base64.b64decode(raw, validate=True)
        except Exception:
            return raw.encode("utf-8")
    return None


def _parse_timestamp(raw: Any) -> Optional[datetime]:
    if raw is None:
        return None
    if isinstance(raw, datetime):
        return raw
    if isinstance(raw, str):
        for fmt in ("%Y-%m-%dT%H:%M:%S.%f", "%Y-%m-%dT%H:%M:%S"):
            try:
                return datetime.strptime(raw, fmt)
            except ValueError:
                continue
        raise ValueError(f"Unsupported timestamp format: {raw!r}")
    return None


def _decode_feature_value(encoded_value: Any) -> ValueProto:
    value_proto = ValueProto()
    if isinstance(encoded_value, str):
        value_proto.ParseFromString(base64.b64decode(encoded_value))
    elif isinstance(encoded_value, bytes):
        value_proto.ParseFromString(encoded_value)
    return value_proto


def _string_from_value_proto(value: ValueProto) -> Optional[str]:
    if value.HasField("string_val"):
        return value.string_val
    return None


def _get_string_feature_names(table: FeatureView) -> List[str]:
    return [
        field.name
        for field in table.features
        if isinstance(field.dtype, PrimitiveFeastType)
        and field.dtype.to_value_type() == ValueType.STRING
    ]


def _resolve_text_feature(
    table: FeatureView, config: QdrantOnlineStoreConfig
) -> Optional[str]:
    if config.text_feature:
        return config.text_feature
    string_fields = _get_string_feature_names(table)
    return string_fields[0] if string_fields else None


def _dense_vector(value: ValueProto) -> Optional[List[float]]:
    kind = value.WhichOneof("val")
    if kind in ("float_list_val", "double_list_val"):
        return list(getattr(value, kind).val) or None
    return None


def _dense_features(table: FeatureView) -> List[str]:
    # Without a vector_index feature, every float list feature is a dense vector.
    vector_field = _get_feature_view_vector_field_metadata(table)
    if vector_field is not None:
        return [vector_field.name]
    return [
        field.name
        for field in table.features
        if field.dtype.to_value_type() in (ValueType.FLOAT_LIST, ValueType.DOUBLE_LIST)
    ]


def _collection_name(config: RepoConfig, table: FeatureView) -> str:
    """The collection holding ``table`` in ``config.project``.

    Scoped by project, so projects that share a Qdrant deployment don't read or delete
    each other's data. Project names can't contain a dot, so the first one always ends
    the project. With an underscore, project ``a_b`` with view ``c`` and project ``a``
    with view ``b_c`` would share a collection.
    """
    return f"{config.project}.{table.name}"


def _point_id(entity_key_payload: str, feature_name: str) -> str:
    return str(uuid.uuid5(POINT_ID_NAMESPACE, f"{entity_key_payload}:{feature_name}"))


def _filter_value_from_proto(value: ValueProto) -> Any:
    kind = value.WhichOneof("val")
    if kind not in _FILTER_PROTO_KINDS:
        return None
    raw = getattr(value, kind)
    return list(raw.val) if hasattr(raw, "val") else raw


def _filter_payload(
    entity_key: EntityKeyProto, values: Dict[str, ValueProto]
) -> Dict[str, Any]:
    fields = {**dict(zip(entity_key.join_keys, entity_key.entity_values)), **values}
    payload = {name: _filter_value_from_proto(value) for name, value in fields.items()}
    return {name: value for name, value in payload.items() if value is not None}


def _filter_field_types(table: FeatureView) -> Dict[str, ValueType]:
    return {
        field.name: field.dtype.to_value_type()
        for field in [*table.entity_columns, *table.features]
    }


def _filter_type(field_types: Dict[str, ValueType], name: str) -> ValueType:
    value_type = field_types.get(name)
    if value_type is None:
        raise ValueError(f"'{name}' is not a feature or join key in the schema.")
    if value_type not in FILTER_SCHEMAS:
        raise ValueError(
            f"'{name}' has type {value_type.name}, which cannot be filtered."
        )
    return value_type


def _filter_operand(key: str, value_type: ValueType, value: Any) -> Any:
    schema = FILTER_SCHEMAS[value_type]
    if schema == models.PayloadSchemaType.INTEGER and isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return int(value.timestamp())
    if schema == models.PayloadSchemaType.KEYWORD and isinstance(value, uuid.UUID):
        return str(value)
    if schema == models.PayloadSchemaType.KEYWORD:
        valid = isinstance(value, str)
    elif schema == models.PayloadSchemaType.BOOL:
        valid = isinstance(value, bool)
    else:
        valid = isinstance(value, (int, float)) and not isinstance(value, bool)
    if not valid:
        raise ValueError(f"Filter value {value!r} does not match the type of '{key}'.")
    if value_type == ValueType.FLOAT:
        # Compare at the Float32 precision that the feature value was written with.
        return struct.unpack("f", struct.pack("f", value))[0]
    if schema == models.PayloadSchemaType.FLOAT:
        return float(value)
    return value


def _payload_index_schemas(
    table: FeatureView, online_store_config: QdrantOnlineStoreConfig
) -> Dict[str, models.PayloadSchemaType]:
    field_types = _filter_field_types(table)
    return {
        name: FILTER_SCHEMAS[_filter_type(field_types, name)]
        for name in online_store_config.payload_indexes
        if name in field_types
    }


def _create_payload_indexes(
    client: QdrantClient,
    collection_name: str,
    schemas: Dict[str, models.PayloadSchemaType],
) -> None:
    for name, schema in schemas.items():
        client.create_payload_index(
            collection_name=collection_name,
            field_name=f"{FILTER_PAYLOAD_KEY}.{name}",
            field_schema=schema,
        )


class QdrantFilterTranslator(FilterTranslator):
    def __init__(self, field_types: Dict[str, ValueType]):
        self.field_types = field_types

    def translate(self, filters: FilterType) -> Optional[models.Filter]:
        if filters is None:
            return None
        condition = self._dispatch(filters)
        if condition is None or isinstance(condition, models.Filter):
            return condition
        return models.Filter(must=[condition])

    def translate_comparison(self, f: ComparisonFilter) -> models.Condition:
        value_type = _filter_type(self.field_types, f.key)
        key = f"{FILTER_PAYLOAD_KEY}.{f.key}"
        if f.type in ("in", "nin"):
            if not isinstance(f.value, list):
                raise ValueError(
                    f"'{f.type}' filter requires a list value, got {type(f.value)}"
                )
            values = [_filter_operand(f.key, value_type, v) for v in f.value]
            condition = self._match_any(key, values)
            if f.type == "nin":
                return models.Filter(must_not=[condition])
            return condition

        value = _filter_operand(f.key, value_type, f.value)
        if f.type == "eq":
            return self._match(key, value)
        if f.type == "ne":
            return models.Filter(must_not=[self._match(key, value)])
        if f.type in ("gt", "gte", "lt", "lte"):
            if isinstance(value, (str, bool)):
                raise ValueError(
                    f"'{f.type}' filter needs a numeric field, not '{f.key}'."
                )
            return models.FieldCondition(
                key=key, range=models.Range.model_validate({f.type: value})
            )
        raise ValueError(f"Unsupported comparison operator: {f.type}")

    def translate_compound(self, f: CompoundFilter) -> Optional[models.Filter]:
        conditions = [
            condition
            for condition in map(self._dispatch, f.filters)
            if condition is not None
        ]
        if not conditions:
            return None
        if f.type == "and":
            return models.Filter(must=conditions)
        return models.Filter(should=conditions)

    @staticmethod
    def _match(key: str, value: Any) -> models.Condition:
        if isinstance(value, (str, int)):
            return models.FieldCondition(key=key, match=models.MatchValue(value=value))
        # Qdrant has no exact match for floats.
        return models.FieldCondition(key=key, range=models.Range(gte=value, lte=value))

    @classmethod
    def _match_any(cls, key: str, values: List[Any]) -> models.Condition:
        if all(isinstance(v, str) for v in values) or all(
            type(v) is int for v in values
        ):
            return models.FieldCondition(key=key, match=models.MatchAny(any=values))
        return models.Filter(should=[cls._match(key, v) for v in values])


class QdrantOnlineStore(OnlineStore):
    _client: Optional[QdrantClient] = None

    def _get_client(self, config: RepoConfig) -> QdrantClient:
        if self._client:
            return self._client
        online_store_config = config.online_store
        assert isinstance(online_store_config, QdrantOnlineStoreConfig), (
            "Invalid type for online store config"
        )

        assert online_store_config.similarity and (
            online_store_config.similarity.lower() in DISTANCE_MAPPING
        ), f"Unsupported distance metric {online_store_config.similarity}"

        self._client = QdrantClient(
            location=online_store_config.location,
            url=online_store_config.url,
            port=online_store_config.port,
            grpc_port=online_store_config.grpc_port,
            prefer_grpc=online_store_config.prefer_grpc,
            https=online_store_config.https,
            api_key=online_store_config.api_key,
            prefix=online_store_config.prefix,
            timeout=online_store_config.timeout,
            host=online_store_config.host,
            path=online_store_config.path,
        )
        return self._client

    def online_write_batch(
        self,
        config: RepoConfig,
        table: FeatureView,
        data: List[
            Tuple[EntityKeyProto, Dict[str, ValueProto], datetime, Optional[datetime]]
        ],
        progress: Optional[Callable[[int], Any]],
    ) -> None:
        online_store_config = config.online_store
        assert isinstance(online_store_config, QdrantOnlineStoreConfig)
        client = self._get_client(config)

        dense_features = _dense_features(table)
        text_feature = (
            _resolve_text_feature(table, online_store_config)
            if online_store_config.text_search_enabled
            else None
        )
        vector_features = dense_features + ([text_feature] if text_feature else [])

        rows: Dict[str, Tuple[EntityKeyProto, Dict[str, _FeatureWrite]]] = {}
        for entity_key, values, timestamp, created_ts in data:
            entity_key_bin = serialize_entity_key(
                entity_key,
                entity_key_serialization_version=config.entity_key_serialization_version,
            )
            entity_key_payload = base64.b64encode(entity_key_bin).decode("ascii")
            timestamp = to_naive_utc(timestamp)
            if created_ts is not None:
                created_ts = to_naive_utc(created_ts)
            features = rows.setdefault(entity_key_payload, (entity_key, {}))[1]
            for feature_name, value in values.items():
                previous = features.get(feature_name)
                if previous is None or timestamp >= previous[1]:
                    features[feature_name] = (value, timestamp, created_ts)

        collection_name = _collection_name(config, table)
        filter_payloads = self._filter_payloads(
            client, collection_name, table, rows, vector_features
        )

        # upload_points checks only the first point for documents to embed.
        points: List[models.PointStruct] = []
        document_points: List[models.PointStruct] = []
        stale_filters: List[models.UpdateOperation] = []
        for entity_key_payload, (_, features) in rows.items():
            filter_payload = filter_payloads.get(entity_key_payload)
            for feature_name, (value, timestamp, created_ts) in features.items():
                encoded_value = base64.b64encode(value.SerializeToString()).decode(
                    "utf-8"
                )
                vector: Dict[str, Any] = {}
                if feature_name in dense_features:
                    dense_vector = _dense_vector(value)
                    if dense_vector is not None:
                        vector[online_store_config.vector_name] = dense_vector
                if feature_name == text_feature:
                    text_content = _string_from_value_proto(value)
                    if text_content:
                        vector[online_store_config.sparse_vector_name] = (
                            models.Document(
                                text=text_content,
                                model=online_store_config.sparse_embedding_model,
                            )
                        )

                payload: Dict[str, Any] = {
                    "entity_key": entity_key_payload,
                    "feature_name": feature_name,
                    "feature_value": encoded_value,
                    "timestamp": timestamp,
                    "created_ts": created_ts,
                }
                if vector and filter_payload is not None:
                    payload[FILTER_PAYLOAD_KEY] = filter_payload
                point = models.PointStruct(
                    id=_point_id(entity_key_payload, feature_name),
                    payload=payload,
                    vector=vector,
                )
                if online_store_config.sparse_vector_name in vector:
                    document_points.append(point)
                else:
                    points.append(point)

            stale_ids: List[models.ExtendedPointId] = [
                _point_id(entity_key_payload, name)
                for name in vector_features
                if name not in features
            ]
            if filter_payload is not None and stale_ids:
                stale_filters.append(
                    models.SetPayloadOperation(
                        set_payload=models.SetPayload(
                            payload={FILTER_PAYLOAD_KEY: filter_payload},
                            filter=models.Filter(
                                must=[models.HasIdCondition(has_id=stale_ids)]
                            ),
                        )
                    )
                )

        for batch in (points, document_points):
            if batch:
                client.upload_points(
                    collection_name=collection_name,
                    batch_size=online_store_config.write_batch_size or 64,
                    points=batch,
                    wait=online_store_config.upload_wait,
                )
        if stale_filters:
            client.batch_update_points(
                collection_name=collection_name,
                update_operations=stale_filters,
                wait=online_store_config.upload_wait,
            )
        if progress:
            progress(len(data))

    def online_read(
        self,
        config: RepoConfig,
        table: FeatureView,
        entity_keys: List[EntityKeyProto],
        requested_features: Optional[List[str]] = None,
    ) -> List[Tuple[Optional[datetime], Optional[Dict[str, ValueProto]]]]:
        entity_keys_bin = [
            serialize_entity_key(
                entity_key,
                entity_key_serialization_version=config.entity_key_serialization_version,
            )
            for entity_key in entity_keys
        ]
        rows = self._scroll_entity_features(
            self._get_client(config),
            _collection_name(config, table),
            entity_keys_bin,
            requested_features,
        )
        results: List[Tuple[Optional[datetime], Optional[Dict[str, ValueProto]]]] = []
        for entity_key_bin in entity_keys_bin:
            row = rows.get(entity_key_bin)
            results.append(row if row is not None else (None, None))
        return results

    def create_collection(self, config: RepoConfig, table: FeatureView):
        """
        Create a collection in Qdrant for the given table.
        Args:
            config: Feast repo configuration object.
            table: FeatureView table for which the index needs to be created.
        """
        online_store_config = config.online_store
        assert isinstance(online_store_config, QdrantOnlineStoreConfig)
        payload_indexes = _payload_index_schemas(table, online_store_config)

        vector_field_length = getattr(
            _get_feature_view_vector_field_metadata(table), "vector_length", 512
        )
        similarity = online_store_config.similarity or "cosine"

        client: QdrantClient = self._get_client(config)
        collection_name = _collection_name(config, table)

        create_kwargs: Dict[str, Any] = {
            "collection_name": collection_name,
            "vectors_config": {
                online_store_config.vector_name: models.VectorParams(
                    size=vector_field_length,
                    distance=DISTANCE_MAPPING[similarity.lower()],
                )
            },
        }
        if online_store_config.text_search_enabled:
            create_kwargs["sparse_vectors_config"] = {
                online_store_config.sparse_vector_name: models.SparseVectorParams(
                    modifier=models.Modifier.IDF
                )
            }

        client.create_collection(**create_kwargs)
        client.create_payload_index(
            collection_name=collection_name,
            field_name="entity_key",
            field_schema=models.PayloadSchemaType.KEYWORD,
        )
        client.create_payload_index(
            collection_name=collection_name,
            field_name="feature_name",
            field_schema=models.PayloadSchemaType.KEYWORD,
        )
        _create_payload_indexes(client, collection_name, payload_indexes)

    def update(
        self,
        config: RepoConfig,
        tables_to_delete: Sequence[FeatureView],
        tables_to_keep: Sequence[FeatureView],
        entities_to_delete: Sequence[Entity],
        entities_to_keep: Sequence[Entity],
        partial: bool,
    ):
        online_store_config = config.online_store
        assert isinstance(online_store_config, QdrantOnlineStoreConfig)
        client = self._get_client(config)
        for table in tables_to_delete:
            client.delete_collection(collection_name=_collection_name(config, table))
        for table in tables_to_keep:
            collection_name = _collection_name(config, table)
            if client.collection_exists(collection_name=collection_name):
                _create_payload_indexes(
                    client,
                    collection_name,
                    _payload_index_schemas(table, online_store_config),
                )
            else:
                if client.collection_exists(collection_name=table.name):
                    logging.warning(
                        f"Feast now names Qdrant collections by project and no longer "
                        f"reads the collection '{table.name}'. Materialize feature view "
                        f"'{table.name}' to fill '{collection_name}'."
                    )
                self.create_collection(config, table)

    def teardown(
        self,
        config: RepoConfig,
        tables: Sequence[FeatureView],
        entities: Sequence[Entity],
    ):
        project = config.project
        try:
            client = self._get_client(config)
            for table in tables:
                client.delete_collection(
                    collection_name=_collection_name(config, table)
                )
        except Exception as e:
            logging.exception(f"Error deleting collection in project {project}: {e}")
            raise

    def _vector_field_name(self, table: FeatureView) -> str:
        vector_metadata = _get_feature_view_vector_field_metadata(table)
        if vector_metadata is None:
            raise ValueError(
                f"Feature view '{table.name}' has no fields with vector_index=True."
            )
        return vector_metadata.name

    def _filter_payloads(
        self,
        client: QdrantClient,
        collection_name: str,
        table: FeatureView,
        rows: Dict[str, Tuple[EntityKeyProto, Dict[str, _FeatureWrite]]],
        vector_features: List[str],
    ) -> Dict[str, Dict[str, Any]]:
        """Filter payloads for the vector points of entities the batch changes."""
        if not vector_features:
            return {}
        filter_features = [
            field.name
            for field in table.features
            if field.dtype.to_value_type() in FILTER_SCHEMAS
        ]
        changed = set(vector_features) | set(filter_features)
        values = {
            entity_key_payload: {name: write[0] for name, write in features.items()}
            for entity_key_payload, (_, features) in rows.items()
            if not changed.isdisjoint(features)
        }
        missing = [
            _point_id(entity_key_payload, name)
            for entity_key_payload, current in values.items()
            for name in filter_features
            if name not in current
        ]
        if missing:
            for record in client.retrieve(
                collection_name=collection_name,
                ids=missing,
                with_payload=["entity_key", "feature_name", "feature_value"],
            ):
                payload = record.payload or {}
                values[payload["entity_key"]][payload["feature_name"]] = (
                    _decode_feature_value(payload["feature_value"])
                )
        return {
            entity_key_payload: _filter_payload(rows[entity_key_payload][0], current)
            for entity_key_payload, current in values.items()
        }

    def _scroll_entity_features(
        self,
        client: QdrantClient,
        collection_name: str,
        entity_keys: List[bytes],
        feature_names: Optional[List[str]],
    ) -> Dict[bytes, Tuple[Optional[datetime], Dict[str, ValueProto]]]:
        if not entity_keys:
            return {}

        conditions: List[models.Condition] = [
            models.FieldCondition(
                key="entity_key",
                match=models.MatchAny(
                    any=[
                        base64.b64encode(entity_key).decode("ascii")
                        for entity_key in set(entity_keys)
                    ]
                ),
            )
        ]
        if feature_names is not None:
            conditions.append(
                models.FieldCondition(
                    key="feature_name",
                    match=models.MatchAny(any=list(feature_names)),
                )
            )

        rows: Dict[bytes, Tuple[Optional[datetime], Dict[str, ValueProto]]] = {}
        next_offset = None
        stop_scrolling = False
        while not stop_scrolling:
            records, next_offset = client.scroll(
                collection_name=collection_name,
                limit=SCROLL_SIZE,
                offset=next_offset,
                with_payload=True,
                scroll_filter=models.Filter(must=conditions),
            )
            stop_scrolling = next_offset is None
            for point in records:
                payload = point.payload or {}
                entity_key_bin = _entity_key_bytes_from_payload(
                    payload.get("entity_key")
                )
                feature_name = payload.get("feature_name")
                feature_value = payload.get("feature_value")
                if (
                    entity_key_bin is None
                    or not isinstance(feature_name, str)
                    or feature_value is None
                ):
                    continue
                timestamp = _parse_timestamp(payload.get("timestamp"))
                row_timestamp, features = rows.get(entity_key_bin, (None, {}))
                features[feature_name] = _decode_feature_value(feature_value)
                if row_timestamp is None or (
                    timestamp is not None and timestamp > row_timestamp
                ):
                    row_timestamp = timestamp
                rows[entity_key_bin] = (row_timestamp, features)
        return rows

    def _build_v2_result(
        self,
        entity_key_bin: bytes,
        payload: Dict[str, Any],
        requested_features: List[str],
        features_by_entity: Dict[bytes, Dict[str, ValueProto]],
        distance: Optional[float],
        text_rank: Optional[float],
        entity_key_serialization_version: int,
    ) -> Tuple[
        Optional[datetime],
        Optional[EntityKeyProto],
        Optional[Dict[str, ValueProto]],
    ]:
        entity_key_proto = deserialize_entity_key(
            entity_key_bin,
            entity_key_serialization_version=entity_key_serialization_version,
        )
        timestamp = _parse_timestamp(payload.get("timestamp"))
        feature_dict = dict(features_by_entity.get(entity_key_bin, {}))
        for feature_name in requested_features:
            feature_dict.setdefault(feature_name, ValueProto())
        if distance is not None:
            feature_dict["distance"] = ValueProto(float_val=float(distance))
        if text_rank is not None:
            feature_dict["text_rank"] = ValueProto(float_val=float(text_rank))
        return timestamp, entity_key_proto, feature_dict

    def retrieve_online_documents_v2(
        self,
        config: RepoConfig,
        table: FeatureView,
        requested_features: List[str],
        embedding: Optional[List[float]],
        top_k: int,
        distance_metric: Optional[str] = None,
        query_string: Optional[str] = None,
        filters: Optional[Union[ComparisonFilter, CompoundFilter]] = None,
        include_feature_view_version_metadata: bool = False,
    ) -> List[
        Tuple[
            Optional[datetime],
            Optional[EntityKeyProto],
            Optional[Dict[str, ValueProto]],
        ]
    ]:
        """Retrieve documents from Qdrant with all requested features per entity.

        Qdrant stores one point per feature, so this method searches on the
        vector (and/or sparse) field and then joins the remaining features via
        a scroll query keyed on entity_key.

        Three search modes are supported:

        * **Dense only** (``embedding`` provided, no ``query_string``): standard
          nearest-neighbour search on the named dense vector.
        * **Sparse / text only** (``query_string`` provided, no ``embedding``):
          BM25 keyword search on the sparse vector field.
        * **Hybrid** (both ``embedding`` *and* ``query_string``): two prefetch
          queries (dense + sparse) fused via Reciprocal Rank Fusion (RRF).
          The returned ``distance`` value is the **fused RRF rank score**, not a
          raw cosine similarity or BM25 relevance.  ``text_rank`` is not
          populated in hybrid mode because individual sub-scores are unavailable
          after fusion.

        Args:
            config: Feast repo configuration.
            table: The FeatureView whose collection to search.
            requested_features: Feature names to return for each hit entity.
            embedding: Dense query vector (required unless ``query_string`` given).
            top_k: Maximum number of unique entities to return.
            distance_metric: Not used. Qdrant uses the metric set on the
                collection (``online_store.similarity``).
            query_string: Text query for sparse / hybrid search (requires
                ``text_search_enabled: true`` in the online store config).
            filters: Metadata filters on the feature view's scalar features.
                Keys name features. Only results that match are returned.
            include_feature_view_version_metadata: Reserved for future use.

        Returns:
            A list of ``(timestamp, entity_key_proto, feature_dict)`` tuples
            ordered by descending relevance.  ``feature_dict`` includes a
            ``distance`` entry (float) and, for text-only search, a
            ``text_rank`` entry.
        """
        online_store_config = config.online_store
        assert isinstance(online_store_config, QdrantOnlineStoreConfig)

        if embedding is None and query_string is None:
            raise ValueError("Either embedding or query_string must be provided")

        if embedding is not None and not online_store_config.vector_enabled:
            raise ValueError("Vector search is not enabled in the online store config")

        if query_string is not None and not online_store_config.text_search_enabled:
            raise ValueError(
                "Text search requires text_search_enabled: true in the Qdrant "
                "online store config. Recreate the collection with feast apply after "
                "enabling it."
            )

        client = self._get_client(config)
        collection_name = _collection_name(config, table)
        vector_field_name = self._vector_field_name(table)
        dense_using = _dense_vector_using(online_store_config)
        metadata_filter = QdrantFilterTranslator(_filter_field_types(table)).translate(
            filters
        )
        vector_feature_conditions: List[models.Condition] = [
            models.FieldCondition(
                key="feature_name",
                match=models.MatchValue(value=vector_field_name),
            )
        ]
        if metadata_filter is not None:
            vector_feature_conditions.append(metadata_filter)
        vector_feature_filter = models.Filter(must=vector_feature_conditions)

        sparse_score_by_entity: Dict[bytes, float] = {}
        dense_score_by_entity: Dict[bytes, float] = {}
        fused_score_by_entity: Dict[bytes, float] = {}
        hit_order: List[bytes] = []
        hit_payload_by_entity: Dict[bytes, Dict[str, Any]] = {}

        if embedding is not None and query_string is not None:
            prefetches = [
                models.Prefetch(
                    query=embedding,
                    using=dense_using,
                    filter=vector_feature_filter,
                    limit=top_k,
                ),
                models.Prefetch(
                    query=models.Document(
                        text=query_string,
                        model=online_store_config.sparse_embedding_model,
                    ),
                    using=online_store_config.sparse_vector_name,
                    filter=metadata_filter,
                    limit=top_k,
                ),
            ]
            # Qdrant stores one point per feature. In RRF fusion the same
            # entity can appear twice — once from the embedding point and once
            # from the text_field point. We request top_k * 2 points so that
            # after deduplication we still have up to top_k unique entities.
            # This factor assumes exactly 2 point types participate in fusion
            # (the dense embedding and the sparse text_field).
            response = client.query_points(
                collection_name=collection_name,
                prefetch=prefetches,
                query=models.FusionQuery(fusion=models.Fusion.RRF),
                limit=top_k * 2,
                with_payload=True,
            )
            points = response.points
        elif embedding is not None:
            response = client.query_points(
                collection_name=collection_name,
                query=embedding,
                query_filter=vector_feature_filter,
                limit=top_k,
                with_payload=True,
                using=dense_using,
            )
            points = response.points
        else:
            assert query_string is not None
            response = client.query_points(
                collection_name=collection_name,
                query=models.Document(
                    text=query_string,
                    model=online_store_config.sparse_embedding_model,
                ),
                using=online_store_config.sparse_vector_name,
                query_filter=metadata_filter,
                limit=top_k,
                with_payload=True,
            )
            points = response.points

        is_hybrid = embedding is not None and query_string is not None

        for point in points:
            payload = point.payload or {}
            entity_key_bin = _entity_key_bytes_from_payload(payload.get("entity_key"))
            if entity_key_bin is None:
                continue
            if entity_key_bin not in hit_order:
                hit_order.append(entity_key_bin)
            hit_payload_by_entity.setdefault(entity_key_bin, payload)
            if point.score is not None:
                score = float(point.score)
                if is_hybrid:
                    # RRF fusion produces a single fused rank score per point,
                    # not the original cosine/BM25 sub-scores. Keep the first
                    # (highest) fused score per entity.
                    fused_score_by_entity.setdefault(entity_key_bin, score)
                else:
                    if embedding is not None:
                        dense_score_by_entity.setdefault(entity_key_bin, score)
                    if query_string is not None:
                        sparse_score_by_entity.setdefault(entity_key_bin, score)

        hit_order = hit_order[:top_k]

        if not hit_order:
            return []

        rows = self._scroll_entity_features(
            client, collection_name, hit_order, requested_features
        )
        features_by_entity = {key: features for key, (_, features) in rows.items()}

        results: List[
            Tuple[
                Optional[datetime],
                Optional[EntityKeyProto],
                Optional[Dict[str, ValueProto]],
            ]
        ] = []
        for entity_key_bin in hit_order:
            payload = hit_payload_by_entity[entity_key_bin]
            if is_hybrid:
                distance = fused_score_by_entity.get(entity_key_bin)
                text_rank = None
            else:
                distance = dense_score_by_entity.get(entity_key_bin)
                text_rank = (
                    sparse_score_by_entity.get(entity_key_bin)
                    if query_string is not None
                    else None
                )
            results.append(
                self._build_v2_result(
                    entity_key_bin,
                    payload,
                    requested_features,
                    features_by_entity,
                    distance,
                    text_rank,
                    config.entity_key_serialization_version,
                )
            )
        return results

    def retrieve_online_documents(
        self,
        config: RepoConfig,
        table: FeatureView,
        requested_features: List[str],
        embedding: List[float],
        top_k: int,
        distance_metric: Optional[str] = "cosine",
    ) -> List[
        Tuple[
            Optional[datetime],
            Optional[EntityKeyProto],
            Optional[ValueProto],
            Optional[ValueProto],
            Optional[ValueProto],
        ]
    ]:
        result: List[
            Tuple[
                Optional[datetime],
                Optional[EntityKeyProto],
                Optional[ValueProto],
                Optional[ValueProto],
                Optional[ValueProto],
            ]
        ] = []

        if distance_metric and distance_metric.lower() not in DISTANCE_MAPPING:
            raise ValueError(f"Unsupported distance metric: {distance_metric}")
        points = (
            self._get_client(config)
            .query_points(
                collection_name=_collection_name(config, table),
                query=embedding,
                limit=top_k,
                with_payload=True,
                with_vectors=True,
                using=config.online_store.vector_name or None,
            )
            .points
        )
        for point in points:
            payload = point.payload or {}
            entity_key_bin = _entity_key_bytes_from_payload(payload.get("entity_key"))
            if entity_key_bin is None:
                continue
            feature_value = str(payload.get("feature_value"))
            timestamp = _parse_timestamp(payload.get("timestamp"))
            if timestamp is None:
                continue
            distance = point.score
            vector_value = str(
                point.vector[config.online_store.vector_name]
                if isinstance(point.vector, Dict)
                else point.vector
            )

            result.append(
                _build_retrieve_online_document_record(
                    entity_key_bin,
                    base64.b64decode(feature_value),
                    vector_value,
                    distance,
                    timestamp,
                    config.entity_key_serialization_version,
                )
            )
        return result
