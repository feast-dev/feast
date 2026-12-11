"""
Serving bridge: answer online reads for tiling-enabled stream feature views
by merging tiles at request time instead of reading a materialized window.

:func:`read_tiled_feature_view` returns rows in the exact shape
``OnlineStore.online_read`` produces -- ``(event_timestamp, {feature: Value})``
per entity -- so the online read path can swap it in for the normal read and
leave response assembly, on-demand transforms and TTL handling untouched.

The value served equals what the offline tiling pipeline computes for the same
``(entity, now)``: the online/offline skew the consistency check measures is
removed by construction.
"""

from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Sequence, Tuple

from feast.aggregation import Aggregation
from feast.aggregation.tiling.tile_store import (
    FeastOnlineTileStore,
    read_online_window,
)

if TYPE_CHECKING:
    from feast.infra.online_stores.online_store import OnlineStore
    from feast.protos.feast.types.EntityKey_pb2 import EntityKey as EntityKeyProto
    from feast.protos.feast.types.Value_pb2 import Value as ValueProto
    from feast.repo_config import RepoConfig
    from feast.stream_feature_view import StreamFeatureView

_DEFAULT_HOP = timedelta(minutes=5)


def is_tiled_feature_view(table: Any) -> bool:
    """True for a stream feature view with tiling enabled and windowed aggs.

    Duck-typed so the online store package needs no import of
    :class:`StreamFeatureView`.
    """
    return bool(getattr(table, "enable_tiling", False)) and bool(
        getattr(table, "aggregations", None)
    )


def read_tiled_feature_view(
    online_store: "OnlineStore",
    config: "RepoConfig",
    feature_view: "StreamFeatureView",
    requested_features: Sequence[str],
    entity_key_protos: Sequence["EntityKeyProto"],
    as_of: Optional[datetime] = None,
) -> List[Tuple[Optional[datetime], Optional[Dict[str, "ValueProto"]]]]:
    """Serve ``requested_features`` for a tiled stream feature view.

    Returns one ``(event_timestamp, feature_dict)`` per entity in
    ``entity_key_protos`` order (``feature_dict`` is ``None`` when the entity
    has no tile inside any requested window), matching
    ``OnlineStore.online_read``.
    """
    from feast.type_map import (
        feast_value_type_to_python_type,
        python_values_to_proto_values,
    )

    if not entity_key_protos:
        return []

    as_of_dt = as_of or datetime.now(timezone.utc)
    as_of_ms = int(as_of_dt.timestamp() * 1000)

    group_by_keys = list(entity_key_protos[0].join_keys)
    entity_rows: List[Dict[str, Any]] = []
    key_tuples: List[Tuple[Any, ...]] = []
    for entity_key in entity_key_protos:
        decoded = {
            join_key: feast_value_type_to_python_type(value)
            for join_key, value in zip(entity_key.join_keys, entity_key.entity_values)
        }
        entity_rows.append({key: decoded[key] for key in group_by_keys})
        key_tuples.append(tuple(decoded[key] for key in group_by_keys))

    hop_size = feature_view.tiling_hop_size or _DEFAULT_HOP
    timestamp_col = getattr(feature_view, "timestamp_field", None) or "event_timestamp"
    requested = set(requested_features)

    # Tiles are named per window, so merge one window at a time.
    aggregations_by_window: Dict[timedelta, List[Aggregation]] = {}
    for aggregation in feature_view.aggregations:
        window = aggregation.time_window
        if window is None:
            continue
        if aggregation.resolved_name(window) in requested:
            aggregations_by_window.setdefault(window, []).append(aggregation)

    store = FeastOnlineTileStore(online_store, config, feature_view, hop_size)
    merged: Dict[Tuple[Any, ...], Dict[str, Any]] = {}
    for window, aggregations in aggregations_by_window.items():
        windowed = read_online_window(
            store,
            "",  # identity comes from the bound feature view
            aggregations,
            group_by_keys,
            timestamp_col,
            window,
            entity_rows,
            as_of_ms,
        )
        for record in windowed.to_dict("records"):
            key = tuple(record[join_key] for join_key in group_by_keys)
            bucket = merged.setdefault(key, {})
            for aggregation in aggregations:
                feature_name = aggregation.resolved_name(window)
                if feature_name in requested:
                    bucket[feature_name] = record[feature_name]

    read_rows: List[Tuple[Optional[datetime], Optional[Dict[str, "ValueProto"]]]] = []
    for key in key_tuples:
        features = merged.get(key)
        if not features:
            read_rows.append((None, None))
            continue
        values = {
            feature_name: python_values_to_proto_values([features[feature_name]])[0]
            for feature_name in requested_features
            if feature_name in features
        }
        read_rows.append((as_of_dt, values) if values else (None, None))

    return read_rows
