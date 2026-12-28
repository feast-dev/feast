"""
Online tile store: persist per-hop tiles and read them back for a window.

This is the storage half of the online tiling path. :func:`build_online_tiles`
produces per-``(entity, hop)`` tiles; a tile store persists them keyed by
``(entity, tile_end)`` so the online read path can later load the tiles that
fall inside a window and merge them (:func:`merge_tiles_for_window`) into the
served value.

Tiles are keyed on ``(entity, tile_end)``. A later write that lands more events
in a hop is merged into the stored tile rather than replacing it, so events
accumulate across writes and a streaming writer and a backfill can both target
the same store. The read-combine-write is a single operation
(:meth:`OnlineTileStore.combine_and_write_tiles`) so that it is not split by a
concurrent writer; :class:`FeastOnlineTileStore` documents what the generic
adapter guarantees in-process and what it requires across processes.

:class:`FeastOnlineTileStore` stores tiles in *any* Feast online store through
the existing ``online_write_batch`` / ``online_read`` interface, so no
per-store code is needed. :class:`OnlineTileStore` is the abstraction; a store
with efficient range scans could add a specialized implementation later.
"""

import asyncio
import threading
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
    TILE_GEN,
    TILE_START,
    build_online_tiles,
    collapse_batch_tiles,
    combine_tiles,
    ir_combine_ops,
    keep_latest_generation,
    merge_tiles_for_window,
)

#: Synthetic join key that marks an entity key as an online tile and holds its hop end.
TILE_END_JOIN_KEY = "__tile_end"

_RESERVED = {TILE_START, TILE_END}


def _native(value: Any) -> Any:
    """Convert numpy scalars to plain Python values."""
    if isinstance(value, np.generic):
        return value.item()
    return value


def _ir_columns(group_by_keys: Sequence[str], columns: Sequence[str]) -> List[str]:
    reserved = set(group_by_keys) | _RESERVED
    return [column for column in columns if column not in reserved]


# Process-wide write locks keyed on tile identity (project, view). A fresh
# adapter is built per public write (``produce_tiles_for_feature_view`` makes a
# new store each call), so a per-instance lock would not serialize concurrent
# ``write_to_online_store`` requests. Sharing a lock across adapters that target
# the same tiles makes their read-combine-writes serialize within the process.
_WRITE_LOCKS: Dict[Tuple[Any, ...], "threading.Lock"] = {}
_WRITE_LOCKS_GUARD = threading.Lock()


def _shared_write_lock(key: Tuple[Any, ...]) -> "threading.Lock":
    """Return the process-wide write lock for the tile set identified by ``key``."""
    with _WRITE_LOCKS_GUARD:
        lock = _WRITE_LOCKS.get(key)
        if lock is None:
            lock = threading.Lock()
            _WRITE_LOCKS[key] = lock
        return lock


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
        tile_columns: Optional[Sequence[str]] = None,
    ) -> pd.DataFrame:
        """Return tiles for ``entity_rows`` whose ``_tile_end`` is in
        ``(window_start_ms, as_of_ms]``, shaped like :func:`build_online_tiles`
        output so :func:`merge_tiles_for_window` can consume it directly.

        ``tile_columns`` names the intermediate IR fields the tiles are stored
        under (e.g. ``_tail_<name>``); stores that fetch only the requested
        fields (Redis) need it, or they would read the view's declared features
        and miss the tiles entirely.

        This is the range-scan seam: the portable :class:`FeastOnlineTileStore`
        enumerates the window's hop-boundary keys and point-looks-them-up, but a
        backend with native range scans (a Bigtable row-range read, a SQL
        ``_tile_end BETWEEN`` query) should override this to fetch only the tiles
        that exist -- after collapse the batch namespace holds O(1 + tail) of
        them, so a scan avoids the O(window / hop) empty point lookups."""

    async def read_tiles_async(
        self,
        table: str,
        group_by_keys: Sequence[str],
        entity_rows: Sequence[Dict[str, Any]],
        window_start_ms: int,
        as_of_ms: int,
        tile_columns: Optional[Sequence[str]] = None,
    ) -> pd.DataFrame:
        """Async variant of :meth:`read_tiles`.

        The default offloads the blocking sync read to a thread so it does not
        stall the event loop; a store backed by a native async client should
        override this to await that client directly.
        """
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(
            None,
            lambda: self.read_tiles(
                table,
                group_by_keys,
                entity_rows,
                window_start_ms,
                as_of_ms,
                tile_columns,
            ),
        )

    @abstractmethod
    def read_existing_tiles(
        self,
        table: str,
        group_by_keys: Sequence[str],
        tiles: pd.DataFrame,
    ) -> pd.DataFrame:
        """Return any stored tiles for the exact ``(entity, _tile_end)`` pairs in
        ``tiles``, shaped like :func:`build_online_tiles` output. Used to merge a
        new write into the tiles already stored for the same hops."""

    def combine_and_write_tiles(
        self,
        table: str,
        group_by_keys: Sequence[str],
        tiles: pd.DataFrame,
        aggregations: Sequence[Aggregation],
        window_size: Optional[timedelta],
    ) -> pd.DataFrame:
        """Merge ``tiles`` into the tiles already stored for the same hops and
        persist the result, as **one** combine-and-write unit.

        This is the seam that keeps same-hop accumulation correct under
        concurrent writers: the read of the existing tile, the IR combine and
        the write must not be split by another writer touching the same hop, or
        two writers can each read the same prior tile and overwrite each other's
        merge (starting empty, concurrent pushes of ``10`` and ``7`` could leave
        ``7`` instead of ``17``).

        The base implementation composes :meth:`read_existing_tiles`,
        :func:`combine_tiles` and :meth:`write_tiles`; it is *not* atomic on its
        own -- a subclass is responsible for serializing it (see
        :class:`FeastOnlineTileStore`) or for overriding it with a native atomic
        read-modify-write (e.g. a Redis/Lua or SQL upsert). Returns the tiles
        that were written.
        """
        if tiles.empty:
            return tiles
        existing = self.read_existing_tiles(table, group_by_keys, tiles)
        merged = combine_tiles(
            existing, tiles, list(aggregations), list(group_by_keys), window_size
        )
        self.write_tiles(table, group_by_keys, merged)
        return merged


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

    Concurrent writers: a fresh adapter is built per public write request, so
    :meth:`combine_and_write_tiles` holds a **process-wide** lock keyed on the
    tile identity ``(project, view)`` (not a per-instance lock), so that two
    ``write_to_online_store`` / ``push`` calls landing in the same hop -- each
    with its own adapter -- still serialize their read-combine-write and
    accumulate instead of overwriting each other. The generic
    ``online_write_batch`` interface exposes no cross-store atomic
    read-modify-write, so *across processes* correctness still requires
    single-writer-per-tile ownership -- the usual streaming model where each
    entity key is owned by one partition/consumer -- or a backend that
    overrides :meth:`combine_and_write_tiles` with a native atomic upsert.
    """

    def __init__(
        self,
        online_store: "OnlineStore",
        config: "RepoConfig",
        feature_view: "FeatureView",
        hop_size: timedelta,
        tile_end_join_key: str = TILE_END_JOIN_KEY,
        namespace: str = "",
    ) -> None:
        self._online_store = online_store
        self._config = config
        self._feature_view = feature_view
        self._hop_size_ms = int(hop_size.total_seconds() * 1000)
        self._tile_end_join_key = tile_end_join_key
        # Keeps batch-seeded and streaming-pushed tiles in disjoint keyspaces of
        # the same online store (a batch and a streaming dataset), so serving can
        # read both and apply the batch-end cutoff at read time.
        self._namespace = namespace
        self._tile_ns_join_key = "__tile_ns"
        # Shared across every adapter targeting the same (project, view,
        # namespace), so separate public write requests serialize even though
        # each builds its own adapter. See the class docstring.
        self._write_lock = _shared_write_lock(
            (
                getattr(config, "project", None),
                getattr(feature_view, "name", None),
                namespace,
            )
        )

    def _entity_key(
        self, group_by_keys: Sequence[str], entity_values: Sequence[Any], tile_end: int
    ) -> "EntityKeyProto":
        from feast.protos.feast.types.EntityKey_pb2 import EntityKey as EntityKeyProto
        from feast.type_map import python_values_to_proto_values

        join_keys = list(group_by_keys) + [self._tile_end_join_key]
        raw_values: List[Any] = [_native(value) for value in entity_values] + [
            int(tile_end)
        ]
        if self._namespace:
            join_keys = join_keys + [self._tile_ns_join_key]
            raw_values = raw_values + [self._namespace]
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
            # Skip NaN IRs so a row carrying the union of several windows' columns
            # writes only the columns that window actually produced at this hop;
            # a row-replacing store (DynamoDB) then keeps every window's value.
            values = {
                column: python_values_to_proto_values([float(row[column])])[0]
                for column in ir_columns
                if pd.notna(row[column])
            }
            event_ts = datetime.fromtimestamp(tile_end / 1000.0, tz=timezone.utc)
            data.append((entity_key, values, event_ts, None))

        self._online_store.online_write_batch(
            self._config, self._feature_view, data, None
        )

    def _rows_from_results(
        self,
        group_by_keys: Sequence[str],
        lookups: Sequence[Tuple[Dict[str, Any], int]],
        results: Sequence[Tuple[Any, Optional[Dict[str, "ValueProto"]]]],
    ) -> pd.DataFrame:
        """Rebuild a :func:`build_online_tiles`-shaped frame from point reads.

        ``lookups`` pairs each queried ``(entity_row, tile_end)`` with the
        matching ``online_read`` result; entities with no stored tile are
        dropped.
        """
        from feast.type_map import feast_value_type_to_python_type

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

    def read_existing_tiles(
        self,
        table: str,
        group_by_keys: Sequence[str],
        tiles: pd.DataFrame,
    ) -> pd.DataFrame:
        if tiles.empty:
            return pd.DataFrame()

        entity_keys = []
        lookups: List[Tuple[Dict[str, Any], int]] = []
        for row in tiles.to_dict("records"):
            tile_end = int(row[TILE_END])
            entity_values = [row[key] for key in group_by_keys]
            entity_keys.append(self._entity_key(group_by_keys, entity_values, tile_end))
            lookups.append((row, tile_end))

        # The tiles carry the IR columns they were written under; request those
        # so stores that read only the named fields (Redis) return the stored
        # tile instead of the view's declared features.
        tile_columns = _ir_columns(group_by_keys, list(tiles.columns))
        results = self._online_store.online_read(
            self._config, self._feature_view, entity_keys, tile_columns or None
        )
        return self._rows_from_results(group_by_keys, lookups, results)

    def combine_and_write_tiles(
        self,
        table: str,
        group_by_keys: Sequence[str],
        tiles: pd.DataFrame,
        aggregations: Sequence[Aggregation],
        window_size: Optional[timedelta],
    ) -> pd.DataFrame:
        # Serialize the read-combine-write so two writers in this process
        # cannot both read the same prior tile and overwrite each other's
        # merge. See the class docstring for the cross-process contract.
        with self._write_lock:
            return super().combine_and_write_tiles(
                table, group_by_keys, tiles, aggregations, window_size
            )

    def _hop_ends_in_window(self, window_start_ms: int, as_of_ms: int) -> List[int]:
        hop = self._hop_size_ms
        first = (window_start_ms // hop) * hop + hop  # smallest hop end > start
        last = (as_of_ms // hop) * hop  # largest hop end <= as_of
        if first > last:
            return []
        return list(range(first, last + hop, hop))

    def _window_lookups(
        self,
        group_by_keys: Sequence[str],
        entity_rows: Sequence[Dict[str, Any]],
        window_start_ms: int,
        as_of_ms: int,
    ) -> Optional[Tuple[List["EntityKeyProto"], List[Tuple[Dict[str, Any], int]]]]:
        """Point-lookup keys for every ``(entity, hop end)`` inside the window.

        Returns the entity keys to read and the ``(entity_row, tile_end)``
        lookups to pair with the results, or ``None`` when there is nothing to
        read (no entities, or no hop ends in the window). Shared by the sync and
        async reads so they issue the identical set of point lookups.
        """
        if not entity_rows:
            return None

        tile_ends = self._hop_ends_in_window(window_start_ms, as_of_ms)
        if not tile_ends:
            return None

        entity_keys: List["EntityKeyProto"] = []
        lookups: List[Tuple[Dict[str, Any], int]] = []
        for entity_row in entity_rows:
            entity_values = [entity_row[key] for key in group_by_keys]
            for tile_end in tile_ends:
                entity_keys.append(
                    self._entity_key(group_by_keys, entity_values, tile_end)
                )
                lookups.append((entity_row, tile_end))
        return entity_keys, lookups

    def read_tiles(
        self,
        table: str,
        group_by_keys: Sequence[str],
        entity_rows: Sequence[Dict[str, Any]],
        window_start_ms: int,
        as_of_ms: int,
        tile_columns: Optional[Sequence[str]] = None,
    ) -> pd.DataFrame:
        prepared = self._window_lookups(
            group_by_keys, entity_rows, window_start_ms, as_of_ms
        )
        if prepared is None:
            return pd.DataFrame()
        entity_keys, lookups = prepared

        results = self._online_store.online_read(
            self._config,
            self._feature_view,
            entity_keys,
            list(tile_columns) if tile_columns else None,
        )
        return self._rows_from_results(group_by_keys, lookups, results)

    async def read_tiles_async(
        self,
        table: str,
        group_by_keys: Sequence[str],
        entity_rows: Sequence[Dict[str, Any]],
        window_start_ms: int,
        as_of_ms: int,
        tile_columns: Optional[Sequence[str]] = None,
    ) -> pd.DataFrame:
        prepared = self._window_lookups(
            group_by_keys, entity_rows, window_start_ms, as_of_ms
        )
        if prepared is None:
            return pd.DataFrame()
        entity_keys, lookups = prepared

        results = await self._online_store.online_read_async(
            self._config,
            self._feature_view,
            entity_keys,
            list(tile_columns) if tile_columns else None,
        )
        return self._rows_from_results(group_by_keys, lookups, results)


def write_online_tiles(
    store: OnlineTileStore,
    table: str,
    events: pd.DataFrame,
    aggregations: List[Aggregation],
    group_by_keys: List[str],
    timestamp_col: str,
    window_size: Optional[timedelta],
    hop_size: timedelta,
    replace: bool = False,
    batch_end_ms: Optional[int] = None,
    tail_buffer_ms: Optional[int] = None,
) -> pd.DataFrame:
    """Build per-hop tiles from ``events`` and write them to ``store``.

    A tile is one row of the store, and some stores (DynamoDB) replace the whole
    row on a write. Aggregations over different windows must therefore be written
    together, with ``window_size=None``, not one window after another.

    With ``replace=False`` (streaming accumulation), any events already stored
    for a hop are preserved: the new tile is merged with the stored one
    (:func:`combine_tiles`) before writing, so two writes that land events in
    the same hop accumulate instead of the later one replacing the earlier. The
    merge and write go through the store's single
    :meth:`OnlineTileStore.combine_and_write_tiles` operation so concurrent
    writers do not split it.

    With ``replace=True`` (batch seeding), the freshly built tile **overwrites**
    any stored tile for the same ``(entity, hop)``. Batch materialize tiles an
    entity's whole interval in one group, so each hop's IR is already complete.

    When ``batch_end_ms`` and ``tail_buffer_ms`` are given (batch seeding), the
    per-hop tiles are first reduced to one collapsed IR plus fine tail hops
    (:func:`collapse_batch_tiles`), so a large window stores O(1 + tail/hop)
    tiles instead of O(window/hop). Collapse keys each tile by content -- the
    collapsed row's ``_tile_end`` tracks the latest hop present -- so a later
    materialize over an overlapping range lands its tiles at *different* keys and
    does not overwrite the prior snapshot. To keep re-materialize from
    double-counting, every batch tile is stamped with ``batch_end_ms`` as its
    snapshot generation (:data:`TILE_GEN`); the batch read serves only the latest
    generation per entity, retiring the superseded snapshot at read time. Returns
    the tiles that were written.
    """
    if replace:
        tiles = build_batch_tiles(
            events,
            aggregations,
            group_by_keys,
            timestamp_col,
            window_size,
            hop_size,
            batch_end_ms,
            tail_buffer_ms,
        )
        if tiles.empty:
            return tiles
        store.write_tiles(table, group_by_keys, tiles)
        return tiles
    tiles = build_online_tiles(
        events, aggregations, group_by_keys, timestamp_col, window_size, hop_size
    )
    if tiles.empty:
        return tiles
    return store.combine_and_write_tiles(
        table, group_by_keys, tiles, aggregations, window_size
    )


def build_batch_tiles(
    events: pd.DataFrame,
    aggregations: List[Aggregation],
    group_by_keys: List[str],
    timestamp_col: str,
    window_size: Optional[timedelta],
    hop_size: timedelta,
    batch_end_ms: Optional[int] = None,
    tail_buffer_ms: Optional[int] = None,
) -> pd.DataFrame:
    """Build one window's batch-seeding tiles, ready to write (never writes).

    Produces the per-hop IRs, optionally reduced to one collapsed IR plus fine
    tail hops (:func:`collapse_batch_tiles`) and stamped with the snapshot
    generation (:data:`TILE_GEN`). The batch seeding path calls this per window
    and unions the results so a single row-replacing write keeps every window's
    columns; :func:`write_online_tiles` uses it for the single-window write.
    """
    tiles = build_online_tiles(
        events, aggregations, group_by_keys, timestamp_col, window_size, hop_size
    )
    if tiles.empty:
        return tiles
    if batch_end_ms is not None and tail_buffer_ms is not None:
        # Collapse keys tiles against a window-relative boundary, so the batch
        # seeding path always passes a concrete window (one per window).
        assert window_size is not None, "batch collapse requires a window"
        tiles = collapse_batch_tiles(
            tiles,
            aggregations,
            group_by_keys,
            window_size,
            batch_end_ms,
            tail_buffer_ms,
            hop_size,
        )
        if tiles.empty:
            return tiles
    if batch_end_ms is not None:
        tiles = tiles.copy()
        tiles[TILE_GEN] = float(batch_end_ms)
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
    tile_columns = list(ir_combine_ops(aggregations, window_size).keys()) + [TILE_GEN]
    tiles = store.read_tiles(
        table, group_by_keys, entity_rows, window_start_ms, as_of_ms, tile_columns
    )
    tiles = keep_latest_generation(tiles, group_by_keys)
    return merge_tiles_for_window(
        tiles, aggregations, group_by_keys, timestamp_col, window_size, as_of_ms
    )


async def read_online_window_async(
    store: OnlineTileStore,
    table: str,
    aggregations: List[Aggregation],
    group_by_keys: List[str],
    timestamp_col: str,
    window_size: timedelta,
    entity_rows: Sequence[Dict[str, Any]],
    as_of_ms: int,
) -> pd.DataFrame:
    """Async variant of :func:`read_online_window`.

    Reads the window's tiles via :meth:`OnlineTileStore.read_tiles_async` and
    merges them identically, so the served value matches the sync path.
    """
    window_start_ms = as_of_ms - int(window_size.total_seconds() * 1000)
    tile_columns = list(ir_combine_ops(aggregations, window_size).keys()) + [TILE_GEN]
    tiles = await store.read_tiles_async(
        table, group_by_keys, entity_rows, window_start_ms, as_of_ms, tile_columns
    )
    tiles = keep_latest_generation(tiles, group_by_keys)
    return merge_tiles_for_window(
        tiles, aggregations, group_by_keys, timestamp_col, window_size, as_of_ms
    )


def read_window_tiles(
    store: OnlineTileStore,
    table: str,
    aggregations: List[Aggregation],
    group_by_keys: List[str],
    window_size: timedelta,
    entity_rows: Sequence[Dict[str, Any]],
    as_of_ms: int,
) -> pd.DataFrame:
    """Return the raw per-hop tiles for the window, **without** merging.

    Used by the lambda read path, which reads tiles from the batch and streaming
    namespaces separately, combines them (:func:`combine_namespace_tiles`) and
    then merges once with :func:`merge_tiles_for_window`. Batch tiles are reduced
    to the latest snapshot generation per entity (:func:`keep_latest_generation`)
    so a refreshed materialize retires the one it supersedes; streaming tiles
    carry no generation stamp and pass through unchanged.
    """
    window_start_ms = as_of_ms - int(window_size.total_seconds() * 1000)
    tile_columns = list(ir_combine_ops(aggregations, window_size).keys()) + [TILE_GEN]
    tiles = store.read_tiles(
        table, group_by_keys, entity_rows, window_start_ms, as_of_ms, tile_columns
    )
    return keep_latest_generation(tiles, group_by_keys)


async def read_window_tiles_async(
    store: OnlineTileStore,
    table: str,
    aggregations: List[Aggregation],
    group_by_keys: List[str],
    window_size: timedelta,
    entity_rows: Sequence[Dict[str, Any]],
    as_of_ms: int,
) -> pd.DataFrame:
    """Async variant of :func:`read_window_tiles`."""
    window_start_ms = as_of_ms - int(window_size.total_seconds() * 1000)
    tile_columns = list(ir_combine_ops(aggregations, window_size).keys()) + [TILE_GEN]
    tiles = await store.read_tiles_async(
        table, group_by_keys, entity_rows, window_start_ms, as_of_ms, tile_columns
    )
    return keep_latest_generation(tiles, group_by_keys)


def combine_namespace_tiles(
    batch_tiles: pd.DataFrame,
    streaming_tiles: pd.DataFrame,
    group_by_keys: Sequence[str],
    watermark_ms: Optional[int],
) -> pd.DataFrame:
    """Concatenate batch tiles with watermark-filtered streaming tiles.

    Streaming contributes only hops whose ``_tile_end`` is **after** the batch
    cutoff, applied **per entity**: the cutoff is the maximum batch ``_tile_end``
    actually present for that entity, falling back to the declared
    ``watermark_ms`` for an entity with no batch tiles in the window. Using the
    batch tiles' own high water mark -- not the declared watermark -- removes the
    boundary-hop double-count (a hop straddling the watermark is owned by
    whichever namespace actually holds it) and is robust to a batch job that
    sealed more or less than its nominal interval (rollback safety).

    With ``watermark_ms`` ``None`` (never materialized) every streaming tile is
    kept and batch is empty.
    """
    has_batch = batch_tiles is not None and not batch_tiles.empty
    has_stream = streaming_tiles is not None and not streaming_tiles.empty

    if not has_stream:
        return batch_tiles if has_batch else pd.DataFrame()

    keys = list(group_by_keys)
    default_cutoff = watermark_ms if watermark_ms is not None else -1

    if has_batch and keys:
        cutoff = (
            batch_tiles.groupby(keys)[TILE_END].max().rename("__cutoff").reset_index()
        )
        merged = streaming_tiles.merge(cutoff, on=keys, how="left")
        merged["__cutoff"] = merged["__cutoff"].fillna(default_cutoff)
        kept = merged[merged[TILE_END] > merged["__cutoff"]].drop(columns="__cutoff")
    elif has_batch:
        # No grouping columns: one global cutoff from the batch high water mark.
        kept = streaming_tiles[streaming_tiles[TILE_END] > batch_tiles[TILE_END].max()]
    elif watermark_ms is not None:
        kept = streaming_tiles[streaming_tiles[TILE_END] > watermark_ms]
    else:
        kept = streaming_tiles

    frames: List[pd.DataFrame] = []
    if has_batch:
        frames.append(batch_tiles)
    if not kept.empty:
        frames.append(kept)
    if not frames:
        return pd.DataFrame()
    if len(frames) == 1:
        return frames[0]
    return pd.concat(frames, ignore_index=True)
