"""
Produce online tiles from raw events on the write path.

When events are written to a tiling-enabled stream feature view (via ``push``
or ``write_to_online_store``), the incoming rows are raw events, not windowed
features. :func:`produce_tiles_for_feature_view` tiles them per aggregation
window and upserts the tiles to the online store, so the serving hook
(:mod:`feast.aggregation.tiling.serving`) can merge them back into
window-consistent values at request time.

Tiles are keyed by ``(entity, hop)``. A later write that lands more events in a
hop is *merged* into the stored tile (its intermediate representations are
combined), so events accumulate across separate writes rather than the latest
write replacing the earlier one. Delivery is at-least-once: the same event
delivered twice is counted twice, so exactly-once semantics require upstream
de-duplication (or an event key), which is out of scope here.
"""

from datetime import timedelta
from typing import TYPE_CHECKING, Dict, List

import pandas as pd

from feast.aggregation import Aggregation
from feast.aggregation.tiling.tile_store import (
    FeastOnlineTileStore,
    write_online_tiles,
)

if TYPE_CHECKING:
    from feast.infra.online_stores.online_store import OnlineStore
    from feast.repo_config import RepoConfig
    from feast.stream_feature_view import StreamFeatureView

_DEFAULT_HOP = timedelta(minutes=5)


def produce_tiles_for_feature_view(
    online_store: "OnlineStore",
    config: "RepoConfig",
    feature_view: "StreamFeatureView",
    events: pd.DataFrame,
) -> None:
    """Build per-hop tiles from ``events`` and upsert them to the online store.

    ``events`` must carry the aggregation source columns, the feature view's
    join keys, and its timestamp field. Aggregations are tiled one window at a
    time (tiles are named per window), all sharing the feature view's hop size.
    """
    if events is None or events.empty:
        return

    hop_size = feature_view.tiling_hop_size or _DEFAULT_HOP
    group_by_keys = list(feature_view.join_keys)
    timestamp_col = feature_view.timestamp_field

    aggregations_by_window: Dict[timedelta, List[Aggregation]] = {}
    for aggregation in feature_view.aggregations:
        window = aggregation.time_window
        if window is not None:
            aggregations_by_window.setdefault(window, []).append(aggregation)

    store = FeastOnlineTileStore(online_store, config, feature_view, hop_size)
    for window, aggregations in aggregations_by_window.items():
        write_online_tiles(
            store,
            "",  # identity comes from the bound feature view
            events,
            aggregations,
            group_by_keys,
            timestamp_col,
            window,
            hop_size,
        )
