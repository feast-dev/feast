# Tiling with Intermediate Representations in Feast

## Overview

**Tiling** is an optimization technique for **streaming time-windowed aggregations** that enables massively efficient feature computation by pre-aggregating data into smaller time intervals (tiles) and storing **Intermediate Representations (IRs)** for correct merging.

**Primary Use Case: Streaming**

Tiling provides **speedup** for streaming scenarios where features are updated frequently (every few minutes) from sources like Kafka, Kinesis, or PushSource.

**Key Benefits (Streaming):**
- **Faster**: Reuse 90%+ of tiles between updates instead of recomputing from scratch
- **Correct results**: IRs ensure mathematically accurate merging for all aggregation types
- **Memory efficient**: Only process new events, reuse previous tiles in memory
- **Real-time capable**: Handle high-throughput streaming with low latency
- **Incremental updates**: Compute 1 new tile instead of rescanning entire window

---

## The Problem: Why Intermediate Representations?

Traditional approaches to time-windowed aggregations either:
1. **Recompute from raw data** every time → Slow, expensive
2. **Store final aggregated values** per tile → Fast but often **incorrect** when merging

### The Merging Problem

You **cannot correctly merge** many common aggregations:

```
WRONG: avg(tile1, tile2) ≠ (avg_tile1 + avg_tile2) / 2

Example:
  tile1: [10, 20, 30] → avg = 20
  tile2: [100]        → avg = 100
  
  Correct merged avg: (10+20+30+100) / 4 = 40
  Wrong merged avg:   (20 + 100) / 2     = 60
```

**The same problem exists for:**
- Standard deviation (`std`)
- Variance (`var`)
- Median and percentiles
- Any "holistic" aggregation that requires knowledge of all values

---

## The Solution: Intermediate Representations (IRs)

Instead of storing **final aggregated values**, store **intermediate data** that preserves the mathematical properties needed for correct merging.

### Example: Average

**Traditional (Incorrect)**:
```
Tile 1: avg = 20
Tile 2: avg = 20
Merged avg = (20 + 20) / 2 = 20 - WRONG
```

**With IRs (Correct)**:
```
Tile 1: sum = 60, count = 3
Tile 2: sum = 100, count = 1
Merged: sum = 160, count = 4
Merged avg = 160 / 4 = 40 - CORRECT
```

---

## Aggregation Categories

### Algebraic Aggregations

These can be merged by applying the same aggregation function to tiles:

| Aggregation | Stored Value | Merge Strategy | Storage |
|-------------|--------------|----------------|---------|
| `sum` | sum | `sum(tile_sums)` | 1 column |
| `count` | count | `sum(tile_counts)` | 1 column |
| `max` | max | `max(tile_maxes)` | 1 column |
| `min` | min | `min(tile_mins)` | 1 column |

**No IRs needed** - the final value is the IR!

---

### Holistic Aggregations

These require storing multiple intermediate values:

#### Average (`avg`, `mean`)

**Stored IRs**: `sum`, `count`  
**Final computation**: `avg = sum / count`  
**Merge strategy**: Sum the sums and counts, then divide

**Storage**: 3 columns (final + 2 IRs)

---

#### Standard Deviation (`std`, `stddev`)

**Stored IRs**: `count`, `sum`, `sum_of_squares`  
**Final computation**: 
```python
variance = (sum_sq - sum²/count) / (count - δ)
std = sqrt(variance)
# δ = 1 for sample, 0 for population
```

**Merge strategy**: Sum all three IRs, then apply formula

**Storage**: 4 columns (final + 3 IRs)

---

#### Variance (`var`, `variance`)

**Stored IRs**: `count`, `sum`, `sum_of_squares`  
**Final computation**: Same as std but without `sqrt()`

**Storage**: 4 columns (final + 3 IRs)

---

## How Tiling Works

Tiling is optimized for **streaming scenarios** with frequent updates (e.g., every few minutes).

### 1. Continuous Tile Updates

```
Stream Events → Partition by Hop Intervals → Compute IRs → Store Windowed Aggregations
  |                  |                            |              |
  |                  |                            |              └─> Online Store (Redis, etc.)
  |                  |                            └─> avg_sum, avg_count, std_sum_sq, etc.
  |                  └─> 5-min hops: [00:00-00:05], [00:05-00:10], ...
  └─> customer_id=1: [txn1, txn2, txn3, ...]

Every 5 minutes:
- New events arrive
- Only 1 new tile computed (5 min of data)
- 11 previous tiles reused (in memory during streaming session)
- Final aggregation = merge 12 tiles (1 new + 11 reused)
```

**Why It's Fast:**
- **Without tiling:** Scan entire 1-hour window (1000+ events) every 5 minutes
- **With tiling:** Only process 5 minutes of new events, reuse previous tiles
- **Speedup:** Faster for streaming updates!

---

### 2. Streaming Update Efficiency

| Update | Without Tiling | With Tiling | Tile Reuse |
|--------|---------------|-------------|------------|
| T=00:00 | Compute 1hr | Compute 12 tiles | 0% reuse (initial) |
| T=00:05 | Compute 1hr (1000+ events) | Compute 1 tile + reuse 11 | 92% reuse |
| T=00:10 | Compute 1hr (1000+ events) | Compute 1 tile + reuse 11 | 92% reuse |
| T=00:15 | Compute 1hr (1000+ events) | Compute 1 tile + reuse 11 | 92% reuse |

**Key Benefit:** Tiles stay in memory during the streaming session, enabling massive reuse.

---

## Tiling Algorithm

### Sawtooth Window Tiling

1. **Partition events** into hop-sized intervals (e.g., 5 minutes)
2. **Compute cumulative tail aggregations** for each hop from the start of the materialization window
3. **Subtract tiles** to form windowed aggregations (current_tile - previous_tile)
4. **Store IRs** for correct merging of holistic aggregations
5. **At materialization**, store windowed aggregations in online store

**Benefits**:
- Efficient query-time performance (pre-computed windows)
- Minimal storage overhead (only hop-sized tiles)
- Mathematically correct for all aggregation types

---

## Configuration

### Recommended: StreamFeatureView (Streaming Scenarios)

Tiling provides **maximum benefit for streaming scenarios** with frequent updates:

```python
from feast import StreamFeatureView, Aggregation
from feast.data_source import PushSource, KafkaSource
from datetime import timedelta

# Example with Kafka streaming source
customer_features = StreamFeatureView(
    name="customer_transaction_features",
    entities=[customer],
    source=KafkaSource(
        name="transactions_stream",
        kafka_bootstrap_servers="localhost:9092",
        topic="transactions",
        timestamp_field="event_timestamp",
        batch_source=file_source,  # For historical data
    ),
    aggregations=[
        Aggregation(column="amount", function="sum", time_window=timedelta(hours=1), name="sum_amount_1h"),
        Aggregation(column="amount", function="avg", time_window=timedelta(hours=1), name="avg_amount_1h"),
        Aggregation(column="amount", function="std", time_window=timedelta(hours=1), name="std_amount_1h"),
    ],
    timestamp_field="event_timestamp",
    online=True,
    
    # Tiling configuration
    enable_tiling=True,  # speedup for streaming!
    tiling_hop_size=timedelta(minutes=5),  # Update frequency
)
```

**When to Enable:**
- Streaming data sources (Kafka, Kinesis, PushSource)
- Frequent updates (every few minutes)
- Real-time feature serving
- High-throughput event processing

---

### BatchFeatureView (Batch Scenarios)

Tiling is defined the same way on a `BatchFeatureView`, so a single feature
definition can declare windowed aggregations once and have them computed
consistently by the batch compute engines during `feast materialize`:

```python
from feast import BatchFeatureView, Aggregation
from feast.infra.offline_stores.file_source import FileSource
from datetime import timedelta

# BatchFeatureView takes the timestamp from its source, not a constructor kwarg.
file_source = FileSource(path="transactions.parquet", timestamp_field="event_timestamp")

customer_features = BatchFeatureView(
    name="customer_transaction_features",
    entities=[customer],
    source=file_source,
    mode="spark",
    aggregations=[
        Aggregation(column="amount", function="sum", time_window=timedelta(hours=1)),
        Aggregation(column="amount", function="avg", time_window=timedelta(hours=1)),
    ],
    online=True,

    # Tiling configuration (identical to StreamFeatureView)
    enable_tiling=True,
    tiling_hop_size=timedelta(minutes=5),
)
```

The `aggregations`, `enable_tiling`, and `tiling_hop_size` fields are persisted
on the feature view's registry spec, so they survive `feast apply`. The batch
compute engines (Spark, Ray, Flink) run the same shared pandas tiling pipeline
used for streaming, which keeps the materialized windowed values consistent with
online-served values.

#### Combining batch and streaming on one view

A single tiling-enabled **online** view can be fed from **both** batch and
streaming at the same time, and Feast serves one correct, up-to-date value that
combines them:

- **Batch backfill/refresh** — `feast materialize` loads the view from its batch
  source (e.g. a warehouse table or Parquet files) on whatever schedule you run
  it. Re-running materialize over the same range is safe; it refreshes rather
  than double-counts.
- **Streaming updates** — events arriving via `push` /
  `write_to_online_store`, or from a continuous Kafka stream (Spark or Flink),
  keep the most recent part of the window fresh in between materialize runs.

When you call `get_online_features`, Feast returns the aggregation over the full
time window, using the batch data up to the last materialize and the streaming
events after it — with no gap and no double-counting at the boundary. The value
matches what you'd get by recomputing the window offline, so training and serving
stay consistent.

**What you need to do:**

1. Define one tiling-enabled `BatchFeatureView` (or `StreamFeatureView`) with
   `online=True` and a batch source (plus a stream source if you're streaming).
2. Run `feast materialize` on a regular schedule to load/refresh history.
3. Send real-time events with `push` / `write_to_online_store`, or run the
   Spark/Flink stream processor against your Kafka topic.
4. Read with `get_online_features` as usual — the merge is automatic.

**Keep materialize running regularly.** Serving trusts the batch snapshot for up
to **2 days** after the last materialize (configurable internally). Schedule
materialize comfortably inside that window — for most users a daily run is plenty
— so the batch half of the window never goes stale. A view that has never been
materialized simply serves streaming data only.

**Corrections and late data.** Late or out-of-order events are placed in the
correct part of the window automatically, as long as they still fall inside it.
If your stream can emit retractions (a delete or "before" image of a prior
event), mark them with an `__is_reversal` column and Feast subtracts them for
additive aggregations (`sum`, `count`, `mean`, `variance`, `std`). `max`/`min`
cannot be un-done this way and will raise if you try.

**Efficiency.** For large windows, Feast stores a compact summary of the older,
settled part of the window plus fine-grained tiles only for the most recent span,
and uses coarser tiles for very long windows. This keeps storage and read cost
roughly constant as the window grows, instead of growing with it.

**Good fit when:**
- You materialize a batch source on a schedule **and** want real-time freshness
  on the same features.
- You want one feature definition shared by batch and streaming, with
  online/offline values guaranteed to match.

**Current limitations:**
- Streaming tiling runs per micro-batch on the driver rather than as fully
  distributed, keyed cluster state — fine for typical throughput, but not yet the
  highest-scale path.
- Streaming delivery is at-least-once, so if your source can deliver an event
  twice, de-duplicate upstream (or use the reversal mechanism) to avoid
  over-counting.
- If a materialize interval doesn't line up with the tiling hop boundaries, a
  single boundary hop can be counted from both sides; align materialize runs to
  hop boundaries to avoid it.

---

### Key Parameters

- `aggregations`: List of time-windowed aggregations to compute. Each `Aggregation` accepts:
  - `column`: source column to aggregate
  - `function`: aggregation function (`sum`, `avg`, `mean`, `min`, `max`, `count`, `std`)
  - `time_window`: duration of the aggregation window
  - `slide_interval`: hop/slide size (defaults to `time_window`)
  - `name` *(optional)*: output feature name. Defaults to `{function}_{column}` (e.g., `sum_amount`). Set this to use a custom name (e.g., `name="sum_amount_1h"`).
- `timestamp_field`: Column name for timestamps (required when aggregations are specified). On a `StreamFeatureView` it is a constructor argument; on a `BatchFeatureView` it is set on the data source (e.g. `FileSource(..., timestamp_field=...)`).
- `enable_tiling`: Enable tiling optimization (default: `False`)
  - Set to `True` for **streaming scenarios** (maximum speedup) or on a
    `BatchFeatureView` to compute windowed aggregations consistently at
    materialization time
- `tiling_hop_size`: Time interval between tiles (default: 5 minutes)
  - Smaller = more granular tiles, potentially higher memory during processing window
  - Larger = less granular tiles, potentially lower memory during processing window

### Compute Engine Requirements

- **Spark Compute Engine**: Fully supported for streaming and batch
- **Ray Compute Engine**: Fully supported for streaming and batch; tiled windows
  run distributed per entity (`groupby().map_groups()`). See the
  [Ray engine reference](../../reference/compute-engine/ray.md#windowed-aggregations-tiling).
- **Flink Compute Engine**: Supports time-windowed aggregations in two modes,
  selected by `windowing_mode` on the Flink engine config:
  - `tiling` (default): runs the shared pandas tiling (cumulative tile ->
    windowed -> dedup), identical to the Spark and Ray engines, so online and
    offline values stay consistent by construction. Requires no Flink time
    attribute and runs wherever PyFlink runs, but collects the data (not
    distributed).
  - `native`: computes each `time_window` with distributed Flink SQL. Since
    online and offline serving keep only the latest window per entity, each
    window is evaluated at a single cutoff -- the tiling horizon, the first hop
    boundary (`tiling_hop_size`, default 5 minutes) after the last event -- as a
    grouped aggregation over the trailing window. It emits one row per entity at
    that common cutoff, so an entity with no events in the window decays to the
    same value the tiling path produces. Being a plain grouped aggregation (no
    windowing TVF), it needs no rowtime/watermark time attribute.
- **Local Compute Engine**: Does NOT support time-windowed aggregations

---

## Architecture

Tiling in Feast uses a **simple, pure pandas architecture** that works with any compute engine:

### How It Works

```
┌─────────────────┐
│ Engine DataFrame│ (Spark/Ray/etc)
└────────┬────────┘
         │ Spark: groupBy(entity keys).applyInPandas(), on the executors
         │ Ray: .to_pandas()
         ▼
┌─────────────────┐
│ Pandas DataFrame│
└────────┬────────┘
         │ orchestrator.apply_sawtooth_window_tiling()
         ▼
┌─────────────────┐
│  Cumulative     │ (pandas with _tile_start, _tile_end, IRs)
│     Tiles       │
└────────┬────────┘
         │ tile_subtraction.convert_cumulative_to_windowed()
         ▼
┌─────────────────┐
│   Windowed      │ (pandas with final aggregations)
│ Aggregations    │
└────────┬────────┘
         │ Spark: applyInPandas() output schema / Ray: ray.from_pandas()
         ▼
┌─────────────────┐
│ Engine DataFrame│
└─────────────────┘
```

On Spark, the pandas steps run on the executors, one entity at a time, so the
input never has to fit in driver memory. Before tiling, Spark reads the earliest
and latest event timestamp of the input, and every entity is tiled over that
range of hops (the orchestrator's `hop_range` argument). This gives the same
result as tiling the whole input at once.


## Summary

Tiling with Intermediate Representations provides a powerful optimization for **streaming time-windowed aggregations** in Feast.
