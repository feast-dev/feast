"""
Online tile store: persist per-hop tiles and read them back for a window.

This is the storage half of the online tiling path. :func:`build_online_tiles`
produces per-``(entity, hop)`` tiles; a tile store persists them keyed by
``(entity, tile_end)`` so the online read path can later load the tiles that
fall inside a window and merge them (:func:`merge_tiles_for_window`) into the
served value.

Tiles are upserted on ``(entity, tile_end)``: re-materializing a hop as more
events for it arrive overwrites that hop's row rather than double counting, so
a streaming writer and a backfill can both target the same store safely.

:class:`FeastOnlineTileStore` stores tiles in *any* Feast online store through
the existing ``online_write_batch`` / ``online_read`` interface, so no
per-store code is needed. :class:`OnlineTileStore` is the abstraction; a store
with efficient range scans could add a specialized implementation later.
"""

from abc import ABC, abstractmethod
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Sequence, Tuple

import numpy as np
import pandas as pd

if TYPE_CHECKING:
    from feast.feature_view import FeatureView
    from feast.infra.online_stores.online_store import OnlineStore
    from feast.protos.feast.types.EntityKey_pb2 import EntityKey as EntityKeyProto
    from feast.protos.feast.types.Value_pb2 import Value as ValueProto
    from feast.repo_config import RepoConfig

from feast.aggregation import Aggregation
from feast.aggregation.tiling.online import (
    TILE_END,
    TILE_START,
    build_online_tiles,
    merge_tiles_for_window,
)

_RESERVED = {TILE_START, TILE_END}


def _native(value: Any) -> Any:
    """Convert numpy scalars to plain Python values."""
    if isinstance(value, np.generic):
        return value.item()
    return value


def _ir_columns(group_by_keys: Sequence[str], columns: Sequence[str]) -> List[str]:
    reserved = set(group_by_keys) | _RESERVED
    return [column for column in columns if column not in reserved]


class OnlineTileStore(ABC):
    """Stores per-hop tiles keyed by ``(entity, tile_end)`` for windowed reads."""

    @abstractmethod
    def write_tiles(
        self,
        table: str,
        group_by_keys: Sequence[str],
        tiles: pd.DataFrame,
    ) -> None:
        """Upsert per-hop tiles (as produced by :func:`build_online_tiles`)."""

    @abstractmethod
    def read_tiles(
        self,
        table: str,
        group_by_keys: Sequence[str],
        entity_rows: Sequence[Dict[str, Any]],
        window_start_ms: int,
        as_of_ms: int,
    ) -> pd.DataFrame:
        """Return tiles for ``entity_rows`` whose ``_tile_end`` is in
        ``(window_start_ms, as_of_ms]``, shaped like :func:`build_online_tiles`
        output so :func:`merge_tiles_for_window` can consume it directly."""


class FeastOnlineTileStore(OnlineTileStore):
    """Generic tile store backed by **any** Feast online store.

    Each ``(entity, hop)`` is encoded as a distinct ``EntityKeyProto`` -- the
    real join keys plus a synthetic ``__tile_end`` key -- and the hop's
    intermediate representations are stored as feature values via the online
    store's own ``online_write_batch``. Reads compute the bounded set of hop
    boundaries covering the window (``window_size / hop_size`` of them, known
    exactly because hops are fixed and aligned) and fetch them with a single
    ``online_read`` batch of point lookups.

    This needs no range scan, so it works unchanged on Redis, DynamoDB,
    Bigtable, Postgres, SQLite and every other store that implements the
    ``OnlineStore`` interface -- one adapter, all backends.

    The store is bound to one tiling-enabled feature view at construction, so
    the ``table`` argument of the :class:`OnlineTileStore` methods is ignored
    (identity comes from ``feature_view``).
    """

    def __init__(
        self,
        online_store: "OnlineStore",
        config: "RepoConfig",
        feature_view: "FeatureView",
        hop_size: timedelta,
        tile_end_join_key: str = "__tile_end",
    ) -> None:
        self._online_store = online_store
        self._config = config
        self._feature_view = feature_view
        self._hop_size_ms = int(hop_size.total_seconds() * 1000)
        self._tile_end_join_key = tile_end_join_key

    def _entity_key(
        self, group_by_keys: Sequence[str], entity_values: Sequence[Any], tile_end: int
    ) -> "EntityKeyProto":
        from feast.protos.feast.types.EntityKey_pb2 import EntityKey as EntityKeyProto
        from feast.type_map import python_values_to_proto_values

        join_keys = list(group_by_keys) + [self._tile_end_join_key]
        raw_values = [_native(value) for value in entity_values] + [int(tile_end)]
        # One conversion per value: the join keys and the hop key may differ in
        # type, and python_values_to_proto_values infers a single type per call.
        proto_values = [
            python_values_to_proto_values([value])[0] for value in raw_values
        ]
        return EntityKeyProto(join_keys=join_keys, entity_values=proto_values)

    def write_tiles(
        self,
        table: str,
        group_by_keys: Sequence[str],
        tiles: pd.DataFrame,
    ) -> None:
        if tiles.empty:
            return

        from feast.type_map import python_values_to_proto_values

        ir_columns = _ir_columns(group_by_keys, list(tiles.columns))
        data: List[
            Tuple[
                "EntityKeyProto", Dict[str, "ValueProto"], datetime, Optional[datetime]
            ]
        ] = []
        for row in tiles.to_dict("records"):
            tile_end = int(row[TILE_END])
            entity_key = self._entity_key(
                group_by_keys, [row[key] for key in group_by_keys], tile_end
            )
            values = {
                column: python_values_to_proto_values([float(row[column])])[0]
                for column in ir_columns
            }
            event_ts = datetime.fromtimestamp(tile_end / 1000.0, tz=timezone.utc)
            data.append((entity_key, values, event_ts, None))

        self._online_store.online_write_batch(
            self._config, self._feature_view, data, None
        )

    def _hop_ends_in_window(self, window_start_ms: int, as_of_ms: int) -> List[int]:
        hop = self._hop_size_ms
        first = (window_start_ms // hop) * hop + hop  # smallest hop end > start
        last = (as_of_ms // hop) * hop  # largest hop end <= as_of
        if first > last:
            return []
        return list(range(first, last + hop, hop))

    def read_tiles(
        self,
        table: str,
        group_by_keys: Sequence[str],
        entity_rows: Sequence[Dict[str, Any]],
        window_start_ms: int,
        as_of_ms: int,
    ) -> pd.DataFrame:
        if not entity_rows:
            return pd.DataFrame()

        tile_ends = self._hop_ends_in_window(window_start_ms, as_of_ms)
        if not tile_ends:
            return pd.DataFrame()

        from feast.type_map import feast_value_type_to_python_type

        entity_keys = []
        lookups = []  # (entity_row, tile_end) parallel to entity_keys
        for entity_row in entity_rows:
            entity_values = [entity_row[key] for key in group_by_keys]
            for tile_end in tile_ends:
                entity_keys.append(
                    self._entity_key(group_by_keys, entity_values, tile_end)
                )
                lookups.append((entity_row, tile_end))

        results = self._online_store.online_read(
            self._config, self._feature_view, entity_keys, None
        )

        rows: List[Dict[str, Any]] = []
        for (entity_row, tile_end), (_, values) in zip(lookups, results):
            if not values:
                continue  # hop has no tile for this entity
            record: Dict[str, Any] = {
                key: _native(entity_row[key]) for key in group_by_keys
            }
            record[TILE_START] = tile_end - self._hop_size_ms
            record[TILE_END] = tile_end
            for feature_name, proto_value in values.items():
                record[feature_name] = feast_value_type_to_python_type(proto_value)
            rows.append(record)

        return pd.DataFrame(rows)


def write_online_tiles(
    store: OnlineTileStore,
    table: str,
    events: pd.DataFrame,
    aggregations: List[Aggregation],
    group_by_keys: List[str],
    timestamp_col: str,
    window_size: timedelta,
    hop_size: timedelta,
) -> pd.DataFrame:
    """Build per-hop tiles from ``events`` and upsert them to ``store``.

    Returns the tiles that were written (useful for inspection/tests).
    """
    tiles = build_online_tiles(
        events, aggregations, group_by_keys, timestamp_col, window_size, hop_size
    )
    store.write_tiles(table, group_by_keys, tiles)
    return tiles


def read_online_window(
    store: OnlineTileStore,
    table: str,
    aggregations: List[Aggregation],
    group_by_keys: List[str],
    timestamp_col: str,
    window_size: timedelta,
    entity_rows: Sequence[Dict[str, Any]],
    as_of_ms: int,
) -> pd.DataFrame:
    """Read the window's tiles for ``entity_rows`` and merge them into values.

    One row per requested entity that has a tile inside ``(as_of - window,
    as_of]``; the value equals what the offline tiling pipeline would compute
    for the same ``(entity, as_of)``.
    """
    window_start_ms = as_of_ms - int(window_size.total_seconds() * 1000)
    tiles = store.read_tiles(
        table, group_by_keys, entity_rows, window_start_ms, as_of_ms
    )
    return merge_tiles_for_window(
        tiles, aggregations, group_by_keys, timestamp_col, window_size, as_of_ms
    )
