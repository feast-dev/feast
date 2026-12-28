"""Feature-view metadata helpers for the online tiling path.

Two small resolvers shared by the tile producer, the compute-engine seeding
nodes and the serving merge:

- :func:`resolve_tiling_timestamp_field` finds the event-time column. A stream
  feature view carries ``timestamp_field`` directly; a batch/base feature view
  does not -- its timestamp lives on the data source -- so we fall back there.
- :func:`batch_tile_watermark` is the batch-end high-water mark: what batch
  materialize has sealed, used at serving to decide which streaming tiles to
  merge on top.
"""

from typing import TYPE_CHECKING, Optional

if TYPE_CHECKING:
    from feast.feature_view import FeatureView

_DEFAULT_TIMESTAMP_FIELD = "event_timestamp"

# Disjoint keyspaces in the online tile store: batch materialize seeds
# BATCH_NAMESPACE, push/stream writes STREAMING_NAMESPACE, and serving merges
# both.
BATCH_NAMESPACE = "batch"
STREAMING_NAMESPACE = "streaming"


def resolve_tiling_timestamp_field(feature_view: "FeatureView") -> str:
    """Return the event-time column to tile ``feature_view`` on.

    Prefers the view's own ``timestamp_field`` (stream views set it), then the
    batch source's, then the generic source's; defaults to ``event_timestamp``.
    """
    own = getattr(feature_view, "timestamp_field", None)
    if own:
        return own
    for source_attr in ("batch_source", "source"):
        source = getattr(feature_view, source_attr, None)
        source_ts = getattr(source, "timestamp_field", None)
        if source_ts:
            return source_ts
    return _DEFAULT_TIMESTAMP_FIELD


def view_seeds_online_tiles(feature_view: "FeatureView") -> bool:
    """True when a batch materialize of ``feature_view`` should seed IR tiles.

    A windowed, tiling-enabled, online view seeds per-hop IR tiles into the
    ``batch`` namespace instead of writing finalized windows under the ordinary
    entity key, so serving can merge batch and streaming tiles (lambda). The
    compute-engine builders use this to route the online materialize branch and
    their write nodes use it to skip the ordinary online write.
    """
    return (
        bool(getattr(feature_view, "enable_tiling", False))
        and bool(getattr(feature_view, "aggregations", None))
        and bool(getattr(feature_view, "online", False))
    )


def batch_tile_watermark(feature_view: "FeatureView") -> Optional[int]:
    """Return the batch watermark in epoch milliseconds, or ``None``.

    The watermark is the latest end of any materialization interval -- batch
    owns tiles up to it, so at serving only streaming tiles after it are merged
    on top. ``None`` means the view was never materialized (pure streaming), so
    no cutoff applies and every streaming tile is served.
    """
    intervals = getattr(feature_view, "materialization_intervals", None)
    if not intervals:
        return None
    latest_end = max(end for _, end in intervals)
    return int(latest_end.timestamp() * 1000)
