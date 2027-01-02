"""Core step-3 lambda merge: batch-seeded tiles + streaming tiles, merged at
read time with the batch watermark cutoff.

These exercise the merge in pure pandas via the online tile store and
``read_tiled_feature_view`` -- no Spark/Ray/Flink needed -- so the correctness
invariant (served window == aggregation over every in-window event, with the
watermark deciding which namespace owns each hop) is validated independently of
the compute engines.
"""

from datetime import datetime, timedelta, timezone

import pandas as pd
import pytest

from feast import BatchFeatureView, Entity, FeatureStore, Field, FileSource
from feast.aggregation import Aggregation
from feast.aggregation.tiling.metadata import (
    batch_tile_watermark,
    resolve_tiling_timestamp_field,
)
from feast.aggregation.tiling.online import (
    REVERSAL_COLUMN,
    TILE_END,
    build_online_tiles,
    collapse_batch_tiles,
    merge_tiles_for_window,
)
from feast.aggregation.tiling.producer import (
    produce_tiles_for_feature_view,
    seed_batch_tiles_for_feature_view,
)
from feast.aggregation.tiling.serving import read_tiled_feature_view
from feast.aggregation.tiling.tile_store import combine_namespace_tiles
from feast.infra.online_stores.sqlite import SqliteOnlineStore, SqliteOnlineStoreConfig
from feast.protos.feast.types.EntityKey_pb2 import EntityKey as EntityKeyProto
from feast.repo_config import RepoConfig
from feast.type_map import python_values_to_proto_values
from feast.types import Float64

WINDOW = timedelta(hours=1)
HOP = timedelta(minutes=15)
TS = "event_timestamp"


def _hop_aligned_now() -> datetime:
    """A :00/:15/:30/:45 instant, so hop boundaries land cleanly for the test."""
    now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    return now - timedelta(minutes=now.minute % 15)


def _build_batch_fv(tmp_path):
    config = RepoConfig(
        project="tiling_lambda",
        registry=str(tmp_path / "registry.db"),
        provider="local",
        entity_key_serialization_version=3,
        online_store=SqliteOnlineStoreConfig(path=str(tmp_path / "online.db")),
    )
    fs = FeatureStore(config=config)

    batch_path = str(tmp_path / "events.parquet")
    import pandas as pd

    pd.DataFrame(
        {"driver_id": [1], "amount": [0.0], TS: [datetime.now(timezone.utc)]}
    ).to_parquet(batch_path)

    driver = Entity(name="driver", join_keys=["driver_id"])
    bfv = BatchFeatureView(
        name="driver_lambda",
        entities=[driver],
        ttl=timedelta(days=3650),
        online=True,
        mode="spark",
        schema=[
            Field(name="sum_amount_3600s", dtype=Float64),
            Field(name="avg_amount_3600s", dtype=Float64),
        ],
        aggregations=[
            Aggregation(column="amount", function="sum", time_window=WINDOW),
            Aggregation(column="amount", function="avg", time_window=WINDOW),
        ],
        enable_tiling=True,
        tiling_hop_size=HOP,
        source=FileSource(path=batch_path, timestamp_field=TS),
    )
    fs.apply([driver, bfv])
    return fs, bfv


def _events(rows):
    import pandas as pd

    return pd.DataFrame(rows)


def _entity_keys(driver_ids):
    return [
        EntityKeyProto(
            join_keys=["driver_id"],
            entity_values=[python_values_to_proto_values([d])[0]],
        )
        for d in driver_ids
    ]


def _served(fs, bfv, as_of, feature="sum_amount_3600s", driver_id=1):
    rows = read_tiled_feature_view(
        SqliteOnlineStore(),
        fs.config,
        bfv,
        [feature],
        _entity_keys([driver_id]),
        as_of,
    )
    _, values = rows[0]
    if not values or feature not in values:
        return None
    return values[feature].double_val


def test_lambda_merge_batch_plus_streaming_equals_full_aggregation(tmp_path):
    # Batch seeds older hops, streaming writes newer hops, the watermark sits
    # between them; the served window must equal the aggregation over every
    # in-window event across both namespaces.
    fs, bfv = _build_batch_fv(tmp_path)
    now = _hop_aligned_now()
    store = SqliteOnlineStore()

    # Batch owns hops ending at or before now-30m.
    batch_events = _events(
        [
            {"driver_id": 1, "amount": 10.0, TS: now - timedelta(minutes=50)},
            {"driver_id": 1, "amount": 20.0, TS: now - timedelta(minutes=40)},
        ]
    )
    seed_batch_tiles_for_feature_view(store, fs.config, bfv, batch_events)

    # Streaming owns hops after the watermark.
    stream_events = _events(
        [
            {"driver_id": 1, "amount": 5.0, TS: now - timedelta(minutes=20)},
            {"driver_id": 1, "amount": 8.0, TS: now - timedelta(minutes=10)},
        ]
    )
    produce_tiles_for_feature_view(store, fs.config, bfv, stream_events)

    # Watermark = batch high-water (end of the materialized interval).
    bfv.materialization_intervals = [
        (now - timedelta(hours=2), now - timedelta(minutes=30))
    ]

    assert _served(fs, bfv, now) == pytest.approx(43.0)  # 10 + 20 + 5 + 8
    assert _served(fs, bfv, now, "avg_amount_3600s") == pytest.approx(43.0 / 4)


def test_watermark_excludes_pre_watermark_streaming_tiles(tmp_path):
    # A streaming tile in a hop the batch layer owns (<= watermark) must be
    # dropped at read, so batch stays authoritative there and the stray event is
    # not double-counted on top of the batch value.
    fs, bfv = _build_batch_fv(tmp_path)
    now = _hop_aligned_now()
    store = SqliteOnlineStore()

    # Batch: authoritative value in the pre-watermark hop ending at now-30m.
    seed_batch_tiles_for_feature_view(
        store,
        fs.config,
        bfv,
        _events([{"driver_id": 1, "amount": 100.0, TS: now - timedelta(minutes=40)}]),
    )
    # Streaming: a stray event in that same pre-watermark hop (must be dropped)
    # plus a legitimate post-watermark event.
    produce_tiles_for_feature_view(
        store,
        fs.config,
        bfv,
        _events(
            [
                {"driver_id": 1, "amount": 999.0, TS: now - timedelta(minutes=40)},
                {"driver_id": 1, "amount": 5.0, TS: now - timedelta(minutes=10)},
            ]
        ),
    )
    bfv.materialization_intervals = [
        (now - timedelta(hours=2), now - timedelta(minutes=30))
    ]

    # 100 (batch) + 5 (post-watermark streaming); 999 excluded by the cutoff.
    assert _served(fs, bfv, now) == pytest.approx(105.0)


def test_batch_seed_replace_is_idempotent(tmp_path):
    # Re-seeding the same batch events overwrites the hop IR instead of adding to
    # it, so a repeated materialize does not double the value.
    fs, bfv = _build_batch_fv(tmp_path)
    now = _hop_aligned_now()
    store = SqliteOnlineStore()
    events = _events(
        [{"driver_id": 1, "amount": 100.0, TS: now - timedelta(minutes=40)}]
    )

    seed_batch_tiles_for_feature_view(store, fs.config, bfv, events)
    seed_batch_tiles_for_feature_view(store, fs.config, bfv, events)

    bfv.materialization_intervals = [
        (now - timedelta(hours=2), now - timedelta(minutes=30))
    ]
    assert _served(fs, bfv, now) == pytest.approx(100.0)


def test_streaming_only_view_has_no_watermark_cutoff(tmp_path):
    # With no materialization (watermark None), every streaming tile is served
    # and the batch namespace is never read -- today's pure-streaming behavior.
    fs, bfv = _build_batch_fv(tmp_path)
    now = _hop_aligned_now()
    store = SqliteOnlineStore()

    produce_tiles_for_feature_view(
        store,
        fs.config,
        bfv,
        _events(
            [
                {"driver_id": 1, "amount": 3.0, TS: now - timedelta(minutes=50)},
                {"driver_id": 1, "amount": 4.0, TS: now - timedelta(minutes=10)},
            ]
        ),
    )
    assert not bfv.materialization_intervals
    assert _served(fs, bfv, now) == pytest.approx(7.0)


def test_resolve_tiling_timestamp_field_batch_vs_stream():
    from feast.data_format import AvroFormat
    from feast.data_source import KafkaSource

    driver = Entity(name="driver", join_keys=["driver_id"])
    bfv = BatchFeatureView(
        name="b",
        entities=[driver],
        online=True,
        mode="spark",
        aggregations=[Aggregation(column="amount", function="sum", time_window=WINDOW)],
        enable_tiling=True,
        tiling_hop_size=HOP,
        source=FileSource(path="x.parquet", timestamp_field="ts_from_source"),
    )
    # Batch view has no timestamp_field attribute: resolve from the source.
    assert resolve_tiling_timestamp_field(bfv) == "ts_from_source"

    from feast.stream_feature_view import StreamFeatureView

    sfv = StreamFeatureView(
        name="s",
        entities=[driver],
        online=True,
        schema=[Field(name="sum_amount_3600s", dtype=Float64)],
        aggregations=[Aggregation(column="amount", function="sum", time_window=WINDOW)],
        timestamp_field="ts_on_view",
        enable_tiling=True,
        tiling_hop_size=HOP,
        source=KafkaSource(
            name="k",
            timestamp_field="ts_on_source",
            kafka_bootstrap_servers="",
            message_format=AvroFormat(""),
            topic="t",
            batch_source=FileSource(path="x.parquet", timestamp_field="ts_on_source"),
        ),
    )
    # Stream view carries its own timestamp_field, which wins over the source.
    assert resolve_tiling_timestamp_field(sfv) == "ts_on_view"


def test_batch_tile_watermark_from_intervals():
    driver = Entity(name="driver", join_keys=["driver_id"])
    bfv = BatchFeatureView(
        name="b",
        entities=[driver],
        online=True,
        mode="spark",
        aggregations=[Aggregation(column="amount", function="sum", time_window=WINDOW)],
        enable_tiling=True,
        tiling_hop_size=HOP,
        source=FileSource(path="x.parquet", timestamp_field=TS),
    )
    assert batch_tile_watermark(bfv) is None

    start = datetime(2024, 1, 1, tzinfo=timezone.utc)
    end = datetime(2024, 1, 2, tzinfo=timezone.utc)
    later = datetime(2024, 1, 3, tzinfo=timezone.utc)
    bfv.materialization_intervals = [(start, end), (end, later)]
    assert batch_tile_watermark(bfv) == int(later.timestamp() * 1000)


def _tiles(rows):
    return pd.DataFrame(rows)


def test_combine_cutoff_is_per_entity_batch_high_water_mark():
    # Entity 1's batch sealed past the declared watermark (100 -> 200): its
    # streaming is cut at the actual batch max (200), not the declared watermark
    # (rollback safety). Entity 2 has no batch tiles, so it falls back to the
    # declared watermark. The cutoff is strictly greater-than, so a streaming
    # hop exactly at the cutoff is dropped (the batch owns it).
    batch = _tiles({"driver_id": [1, 1], TILE_END: [100, 200], "ir": [1.0, 2.0]})
    streaming = _tiles(
        {
            "driver_id": [1, 1, 2, 2],
            TILE_END: [200, 300, 40, 160],
            "ir": [9.0, 3.0, 8.0, 4.0],
        }
    )
    out = combine_namespace_tiles(batch, streaming, ["driver_id"], watermark_ms=100)
    kept = {(int(r["driver_id"]), int(r[TILE_END])) for _, r in out.iterrows()}
    # Batch rows always kept; entity 1 streaming only >200; entity 2 only >100.
    assert kept == {(1, 100), (1, 200), (1, 300), (2, 160)}


def test_combine_without_batch_uses_declared_watermark():
    streaming = _tiles({"driver_id": [1, 1], TILE_END: [50, 150], "ir": [1.0, 2.0]})
    out = combine_namespace_tiles(
        pd.DataFrame(), streaming, ["driver_id"], watermark_ms=100
    )
    assert {int(r[TILE_END]) for _, r in out.iterrows()} == {150}


def test_combine_without_watermark_keeps_all_streaming():
    streaming = _tiles({"driver_id": [1, 1], TILE_END: [50, 150], "ir": [1.0, 2.0]})
    out = combine_namespace_tiles(
        pd.DataFrame(), streaming, ["driver_id"], watermark_ms=None
    )
    assert {int(r[TILE_END]) for _, r in out.iterrows()} == {50, 150}


# ── Phase 3: collapsed IR + tail hops ──────────────────────────────────────


def test_collapse_reduces_tile_count_and_preserves_total():
    now = _hop_aligned_now()
    batch_end_ms = int(now.timestamp() * 1000)
    events = _events(
        [
            {"driver_id": 1, "amount": 1.0, TS: now - timedelta(minutes=50)},
            {"driver_id": 1, "amount": 2.0, TS: now - timedelta(minutes=35)},
            {"driver_id": 1, "amount": 3.0, TS: now - timedelta(minutes=20)},
            {"driver_id": 1, "amount": 4.0, TS: now - timedelta(minutes=5)},
        ]
    )
    aggs = [Aggregation(column="amount", function="sum", time_window=WINDOW)]
    tiles = build_online_tiles(events, aggs, ["driver_id"], TS, WINDOW, HOP)
    assert len(tiles) == 4  # one hop per event

    tail_buffer_ms = int(timedelta(minutes=30).total_seconds() * 1000)
    collapsed = collapse_batch_tiles(
        tiles, aggs, ["driver_id"], WINDOW, batch_end_ms, tail_buffer_ms, HOP
    )
    # 2 tail hops kept + 1 collapsed middle row (down from 4).
    assert len(collapsed) == 3
    tail_cols = [c for c in collapsed.columns if c.startswith("_tail_")]
    assert collapsed[tail_cols].to_numpy().sum() == pytest.approx(10.0)


def test_collapsed_tile_end_is_hop_aligned_when_batch_end_is_not():
    # batch_end need not land on a hop boundary; the collapsed tile must still be
    # keyed on one so the hop-enumerating reader can find it.
    now = _hop_aligned_now()
    hop_ms = int(HOP.total_seconds() * 1000)
    batch_end_ms = int(now.timestamp() * 1000) + 123_000  # +2m3s, unaligned
    events = _events(
        [
            {"driver_id": 1, "amount": 10.0, TS: now - timedelta(minutes=20)},
            {"driver_id": 1, "amount": 8.0, TS: now - timedelta(minutes=5)},
        ]
    )
    aggs = [Aggregation(column="amount", function="sum", time_window=WINDOW)]
    tiles = build_online_tiles(events, aggs, ["driver_id"], TS, WINDOW, HOP)
    tail_buffer_ms = int(timedelta(minutes=30).total_seconds() * 1000)
    collapsed = collapse_batch_tiles(
        tiles, aggs, ["driver_id"], WINDOW, batch_end_ms, tail_buffer_ms, HOP
    )
    assert (collapsed[TILE_END] % hop_ms == 0).all()
    assert int(collapsed[TILE_END].max()) <= batch_end_ms


def test_collapse_coarsens_tail_hops_for_large_window():
    # A window >= 12 days uses 1-day tail hops (the resolution ladder), so a wide
    # tail buffer stores a handful of coarse tail tiles, not one per base hop.
    window = timedelta(days=13)
    hop = timedelta(hours=1)
    # Midnight UTC so a 1-day coarse bucket lands on a clean boundary.
    now = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    batch_end_ms = int(now.timestamp() * 1000)
    # Three events in distinct hourly hops but all inside the same UTC day, deep
    # in the window's tail (a 4-day tail buffer keeps that day as tail).
    events = _events(
        [
            {"driver_id": 1, "amount": 1.0, TS: now - timedelta(days=12, hours=1)},
            {"driver_id": 1, "amount": 2.0, TS: now - timedelta(days=12, hours=2)},
            {"driver_id": 1, "amount": 4.0, TS: now - timedelta(days=12, hours=3)},
        ]
    )
    aggs = [Aggregation(column="amount", function="sum", time_window=window)]
    tiles = build_online_tiles(events, aggs, ["driver_id"], TS, window, hop)
    assert len(tiles) == 3  # three distinct hourly hops

    tail_buffer_ms = int(timedelta(days=4).total_seconds() * 1000)
    collapsed = collapse_batch_tiles(
        tiles, aggs, ["driver_id"], window, batch_end_ms, tail_buffer_ms, hop
    )
    # The three hourly hops coarsen into one 1-day tail tile, total preserved.
    assert len(collapsed) == 1
    tail_cols = [c for c in collapsed.columns if c.startswith("_tail_")]
    assert collapsed[tail_cols].to_numpy().sum() == pytest.approx(7.0)
    day_ms = int(timedelta(days=1).total_seconds() * 1000)
    assert (collapsed[TILE_END] % day_ms == 0).all()


def test_collapsed_batch_serves_full_window(tmp_path):
    fs, bfv = _build_batch_fv(tmp_path)
    now = _hop_aligned_now()
    store = SqliteOnlineStore()
    events = _events(
        [
            {"driver_id": 1, "amount": 10.0, TS: now - timedelta(minutes=50)},
            {"driver_id": 1, "amount": 20.0, TS: now - timedelta(minutes=35)},
            {"driver_id": 1, "amount": 5.0, TS: now - timedelta(minutes=20)},
            {"driver_id": 1, "amount": 8.0, TS: now - timedelta(minutes=5)},
        ]
    )
    seed_batch_tiles_for_feature_view(
        store,
        fs.config,
        bfv,
        events,
        batch_end_ms=int(now.timestamp() * 1000),
        tail_buffer=timedelta(minutes=30),
    )
    bfv.materialization_intervals = [(now - timedelta(hours=2), now)]
    # Collapsed middle + tail hops reconstruct the full 1h window.
    assert _served(fs, bfv, now) == pytest.approx(43.0)
    assert _served(fs, bfv, now, "avg_amount_3600s") == pytest.approx(43.0 / 4)


def test_collapsed_batch_plus_streaming_within_tail_buffer(tmp_path):
    fs, bfv = _build_batch_fv(tmp_path)
    now = _hop_aligned_now()
    store = SqliteOnlineStore()
    seed_batch_tiles_for_feature_view(
        store,
        fs.config,
        bfv,
        _events(
            [
                {"driver_id": 1, "amount": 20.0, TS: now - timedelta(minutes=35)},
                {"driver_id": 1, "amount": 5.0, TS: now - timedelta(minutes=20)},
                {"driver_id": 1, "amount": 8.0, TS: now - timedelta(minutes=5)},
            ]
        ),
        batch_end_ms=int(now.timestamp() * 1000),
        tail_buffer=timedelta(minutes=30),
    )
    produce_tiles_for_feature_view(
        store,
        fs.config,
        bfv,
        _events([{"driver_id": 1, "amount": 100.0, TS: now + timedelta(minutes=5)}]),
    )
    bfv.materialization_intervals = [(now - timedelta(hours=2), now)]
    # Query one hop past batch_end (inside the 30m tail buffer); window
    # (now-45m, now+15m] keeps all three batch events plus the streaming event.
    as_of = now + timedelta(minutes=15)
    assert _served(fs, bfv, as_of) == pytest.approx(133.0)


# ── Phase 4: reversal / late data ──────────────────────────────────────────


def _reversible_aggs():
    return [
        Aggregation(column="amount", function="sum", time_window=WINDOW),
        Aggregation(column="amount", function="count", time_window=WINDOW),
        Aggregation(column="amount", function="avg", time_window=WINDOW),
    ]


def test_reversal_rows_subtract_for_additive_aggregations():
    now = _hop_aligned_now()
    aggs = _reversible_aggs()
    events = _events(
        [
            {
                "driver_id": 1,
                "amount": 10.0,
                TS: now - timedelta(minutes=5),
                REVERSAL_COLUMN: False,
            },
            {
                "driver_id": 1,
                "amount": 20.0,
                TS: now - timedelta(minutes=5),
                REVERSAL_COLUMN: False,
            },
            # Retract the 20.0 event (a correction / "before" image).
            {
                "driver_id": 1,
                "amount": 20.0,
                TS: now - timedelta(minutes=5),
                REVERSAL_COLUMN: True,
            },
        ]
    )
    tiles = build_online_tiles(events, aggs, ["driver_id"], TS, WINDOW, HOP)
    merged = merge_tiles_for_window(
        tiles, aggs, ["driver_id"], TS, WINDOW, int(now.timestamp() * 1000)
    )
    row = merged.iloc[0]
    assert row[aggs[0].resolved_name(WINDOW)] == pytest.approx(10.0)  # sum
    assert row[aggs[1].resolved_name(WINDOW)] == pytest.approx(1.0)  # count
    assert row[aggs[2].resolved_name(WINDOW)] == pytest.approx(10.0)  # avg


def test_reversal_accumulates_across_separate_tile_builds():
    # A retraction arriving in a later micro-batch nets out via the additive
    # same-hop combine, just like a fresh event would accumulate.
    from feast.aggregation.tiling.online import combine_tiles

    now = _hop_aligned_now()
    aggs = _reversible_aggs()
    inserts = build_online_tiles(
        _events(
            [
                {
                    "driver_id": 1,
                    "amount": 10.0,
                    TS: now - timedelta(minutes=5),
                    REVERSAL_COLUMN: False,
                },
                {
                    "driver_id": 1,
                    "amount": 20.0,
                    TS: now - timedelta(minutes=5),
                    REVERSAL_COLUMN: False,
                },
            ]
        ),
        aggs,
        ["driver_id"],
        TS,
        WINDOW,
        HOP,
    )
    retraction = build_online_tiles(
        _events(
            [
                {
                    "driver_id": 1,
                    "amount": 20.0,
                    TS: now - timedelta(minutes=5),
                    REVERSAL_COLUMN: True,
                },
            ]
        ),
        aggs,
        ["driver_id"],
        TS,
        WINDOW,
        HOP,
    )
    combined = combine_tiles(inserts, retraction, aggs, ["driver_id"], WINDOW)
    merged = merge_tiles_for_window(
        combined, aggs, ["driver_id"], TS, WINDOW, int(now.timestamp() * 1000)
    )
    assert merged.iloc[0][aggs[0].resolved_name(WINDOW)] == pytest.approx(10.0)


def test_reversal_not_supported_for_max():
    now = _hop_aligned_now()
    aggs = [Aggregation(column="amount", function="max", time_window=WINDOW)]
    events = _events([{"driver_id": 1, "amount": 10.0, TS: now, REVERSAL_COLUMN: True}])
    with pytest.raises(ValueError, match="cannot be reversed"):
        build_online_tiles(events, aggs, ["driver_id"], TS, WINDOW, HOP)


def test_out_of_order_events_in_one_build_land_in_their_own_hops():
    # Late/out-of-order events within a build are bucketed by their own hop, so
    # a later-listed older event still contributes to its (earlier) hop and the
    # window merge sums both. (Cross-micro-batch accumulation into distinct hops
    # is covered end to end in test_online_tiling_serving.)
    now = _hop_aligned_now()
    aggs = [Aggregation(column="amount", function="sum", time_window=WINDOW)]
    events = _events(
        [
            {"driver_id": 1, "amount": 5.0, TS: now - timedelta(minutes=5)},
            {"driver_id": 1, "amount": 7.0, TS: now - timedelta(minutes=40)},
        ]
    )
    tiles = build_online_tiles(events, aggs, ["driver_id"], TS, WINDOW, HOP)
    assert len(tiles) == 2  # two distinct hops
    merged = merge_tiles_for_window(
        tiles, aggs, ["driver_id"], TS, WINDOW, int(now.timestamp() * 1000)
    )
    assert merged.iloc[0][aggs[0].resolved_name(WINDOW)] == pytest.approx(12.0)
