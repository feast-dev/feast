"""
Produce online tiles from raw events, on the write and materialize paths.

Incoming rows are raw events (the aggregation source columns), not windowed
features. These helpers tile them per hop and write the per-hop intermediate
representations to the online tile store, so the serving hook
(:mod:`feast.aggregation.tiling.serving`) can merge them back into
window-consistent values at request time.

Tiles are keyed by ``(entity, hop)`` within a namespace:

- **Streaming** (:func:`produce_tiles_for_feature_view`, called from ``push`` /
  ``write_to_online_store``) writes the ``streaming`` namespace and *accumulates*
  into each hop (:func:`combine_tiles`), so separate writes add up. Delivery is
  at-least-once: the same event delivered twice is counted twice, so exactly-once
  semantics require upstream de-duplication, which is out of scope here. Every
  window's IR goes into one tile per hop, so a store that replaces the whole row
  on write (DynamoDB) keeps all windows' columns.
- **Batch** (materialize, via the compute engines) writes the ``batch`` namespace
  as a complete snapshot per entity, stamped with the materialize ``batch_end_ms``
  as its generation. An entity's whole interval is tiled in one group, so each
  hop's IR is complete. A re-materialize is not an in-place overwrite -- collapse
  keys tiles by content, so a refreshed snapshot lands at different keys -- so
  serving reads only the latest generation per entity and ignores the one it
  supersedes (see :func:`keep_latest_generation`).

Serving reads both namespaces and applies the batch watermark to the streaming
side, so batch and streaming never collide (the lambda merge).
"""

from datetime import timedelta
from typing import TYPE_CHECKING, Dict, List, Optional, Sequence

import pandas as pd

from feast.aggregation import Aggregation
from feast.aggregation.tiling.metadata import (
    BATCH_NAMESPACE,
    STREAMING_NAMESPACE,
    resolve_tiling_timestamp_field,
)
from feast.aggregation.tiling.online import TILE_END
from feast.aggregation.tiling.tile_store import (
    FeastOnlineTileStore,
    build_batch_tiles,
    write_online_tiles,
)

if TYPE_CHECKING:
    from feast.feature_view import FeatureView
    from feast.infra.online_stores.online_store import OnlineStore
    from feast.repo_config import RepoConfig

_DEFAULT_HOP = timedelta(minutes=5)

# How long after a batch materialize the collapsed IR stays valid; a fresh
# materialize must land within this of the last one (default 2 days). Tail hops
# cover this trailing span at hop granularity.
DEFAULT_TAIL_BUFFER = timedelta(days=2)


def seed_online_tiles(
    online_store: "OnlineStore",
    config: "RepoConfig",
    feature_view: "FeatureView",
    events: pd.DataFrame,
    *,
    namespace: str,
    replace: bool,
    group_by_keys: Optional[Sequence[str]] = None,
    timestamp_col: Optional[str] = None,
    batch_end_ms: Optional[int] = None,
    tail_buffer_ms: Optional[int] = None,
) -> None:
    """Build per-hop tiles from ``events`` and write them to ``namespace``.

    ``events`` must carry the aggregation source columns, the grouping columns,
    and the timestamp column. ``build_online_tiles`` groups by the grouping
    columns internally, so ``events`` may be a single entity group (a distributed
    engine partition) or many entities (the driver-side streaming/Flink path).

    ``group_by_keys`` and ``timestamp_col`` default to the view's join keys and
    resolved timestamp field; the compute engines pass the exact column names
    their aggregation path uses, so seeded tiles match the frame's schema.

    The streaming path writes every window's IR into one tile per hop
    (``window_size=None`` names each aggregation after its own window), so a store
    that replaces the whole row on write (DynamoDB) keeps all windows' columns.
    The batch path collapses tiles against a window-relative boundary, which needs
    a concrete window, so it tiles one window at a time and then unions the
    windows' tiles into one row per ``(entity, hop)`` before a single write, so a
    row-replacing store keeps all windows' columns there too.
    ``batch_end_ms``/``tail_buffer_ms`` (batch seeding only) enable the
    collapsed-IR + tail-hop reduction. See :func:`write_online_tiles` for the
    ``replace`` contract.
    """
    if events is None or events.empty:
        return

    hop_size = feature_view.tiling_hop_size or _DEFAULT_HOP
    keys = list(group_by_keys) if group_by_keys else list(feature_view.join_keys)
    timestamp = timestamp_col or resolve_tiling_timestamp_field(feature_view)

    aggregations = [
        aggregation
        for aggregation in getattr(feature_view, "aggregations", None) or []
        if aggregation.time_window is not None
    ]
    if not aggregations:
        return

    store = FeastOnlineTileStore(
        online_store, config, feature_view, hop_size, namespace=namespace
    )

    if not replace:
        write_online_tiles(
            store,
            "",  # identity comes from the bound feature view
            events,
            aggregations,
            keys,
            timestamp,
            None,  # each aggregation keeps its own window
            hop_size,
            replace=False,
        )
        return

    aggregations_by_window: Dict[timedelta, List[Aggregation]] = {}
    for aggregation in aggregations:
        window = aggregation.time_window
        if window is not None:
            aggregations_by_window.setdefault(window, []).append(aggregation)

    # Collapse keys each window's tiles against its own window-relative boundary,
    # so tile one window at a time. Different windows' collapsed rows land at the
    # same (entity, hop) key with columns named apart, so union them into one
    # frame and write once: a store that replaces the whole row on write
    # (DynamoDB) then keeps every window's columns instead of the last write
    # clobbering the earlier ones.
    window_frames: List[pd.DataFrame] = []
    for window, window_aggregations in aggregations_by_window.items():
        tiles = build_batch_tiles(
            events,
            window_aggregations,
            keys,
            timestamp,
            window,
            hop_size,
            batch_end_ms,
            tail_buffer_ms,
        )
        if not tiles.empty:
            window_frames.append(tiles)

    merged = _union_window_tiles(window_frames, keys)
    if not merged.empty:
        store.write_tiles("", keys, merged)


def _union_window_tiles(
    frames: List[pd.DataFrame], group_by_keys: Sequence[str]
) -> pd.DataFrame:
    """Union per-window batch tiles on ``(entity, _tile_end)``.

    Each window contributes its own IR columns; collapsed rows for different
    windows share the ``(entity, hop)`` key, so one row per key carrying every
    window's columns lets a single write preserve them all. ``GroupBy.first``
    takes the first non-null per column, so a window that has no tile at a hop
    leaves its columns NaN there and :meth:`FeastOnlineTileStore.write_tiles`
    skips them.
    """
    if not frames:
        return pd.DataFrame()
    if len(frames) == 1:
        return frames[0]
    combined = pd.concat(frames, ignore_index=True)
    key_cols = list(group_by_keys) + [TILE_END]
    return combined.groupby(key_cols, as_index=False, sort=False).first()


def produce_tiles_for_feature_view(
    online_store: "OnlineStore",
    config: "RepoConfig",
    feature_view: "FeatureView",
    events: pd.DataFrame,
) -> None:
    """Accumulate ``events`` into the streaming tile namespace (push/write path).

    Thin wrapper over :func:`seed_online_tiles`; the watermark cutoff is applied
    at serving, so the streaming producer needs no watermark awareness.
    """
    seed_online_tiles(
        online_store,
        config,
        feature_view,
        events,
        namespace=STREAMING_NAMESPACE,
        replace=False,
    )


def seed_batch_tiles_for_feature_view(
    online_store: "OnlineStore",
    config: "RepoConfig",
    feature_view: "FeatureView",
    events: pd.DataFrame,
    *,
    group_by_keys: Optional[Sequence[str]] = None,
    timestamp_col: Optional[str] = None,
    batch_end_ms: Optional[int] = None,
    tail_buffer: Optional[timedelta] = None,
) -> None:
    """Seed the batch tile namespace with a fresh snapshot built from ``events``.

    Called by the compute engines at materialize time (per entity group on the
    distributed engines, or over the whole collected frame on Flink).
    ``group_by_keys``/``timestamp_col`` carry the engine's own column names so
    seeding matches the frame produced by its aggregation path.

    ``batch_end_ms`` (the materialize interval end) enables the collapsed-IR +
    tail-hop reduction and stamps the snapshot's generation, so a later
    re-materialize retires this one at read time rather than adding to it; without
    it the full per-hop tiles are written unstamped (still correct, just heavier
    for large windows). ``tail_buffer`` defaults to :data:`DEFAULT_TAIL_BUFFER`.
    """
    tail_buffer_ms = (
        int((tail_buffer or DEFAULT_TAIL_BUFFER).total_seconds() * 1000)
        if batch_end_ms is not None
        else None
    )
    seed_online_tiles(
        online_store,
        config,
        feature_view,
        events,
        namespace=BATCH_NAMESPACE,
        replace=True,
        group_by_keys=group_by_keys,
        timestamp_col=timestamp_col,
        batch_end_ms=batch_end_ms,
        tail_buffer_ms=tail_buffer_ms,
    )
