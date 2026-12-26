# RFC: Apache Doris offline store integration using ConnectorX

**Status** — Proposed

**Author** — @Bing1996

**Discussion** — [Feast #7361](https://github.com/feast-dev/feast/issues/7361) · [Prototype](https://github.com/Bing1996/feast/pull/1)

## Decision requested

Should Feast accept a read-only Apache Doris offline store in `contrib` with
[ConnectorX](https://pypi.org/project/connectorx/0.4.6/) as an optional dependency
of `feast[doris]`?

I recommend ConnectorX for the first version. It can read query results directly
into Arrow over the MySQL endpoint that Doris already exposes. In a local test
with 500,000 rows, this path took 414 ms versus 2,621 ms for PyMySQL followed
by Arrow conversion. The trade-offs are a native dependency, limited wheel
coverage, and a column alias issue that needs a regression test before release.

## Motivation

Suppose a customer has three orders at 10:00 and places a fourth at 11:00.
A training example for 10:30 should see three orders. A materialization job
running after 11:00 should pick up the fourth. Teams that store these snapshots
in Doris should be able to use the same feature view for both jobs without
maintaining a second copy in Parquet or writing their own point-in-time joins.

This follows the community integration model in
[ADR-0009](ADR-0009-contribution-extensibility.md). The first release covers
historical retrieval, time-range reads, and materialization into an online store.
Offline writes, feature logging, and saved dataset persistence are out of scope.

## User experience

Configure the Doris frontend in `feature_store.yaml` with a read-only account.
The default query port is 9030.

```yaml
offline_store:
  type: doris
  host: doris-fe.example.org
  port: 9030
  database: training
  user: feast_reader
  password: "${DORIS_PASSWORD}"
```

Use a table or a named SQL query as the batch source for a feature view.

```python
from feast.infra.offline_stores.contrib.doris_offline_store.doris_source import (
    DorisSource,
)

purchases = DorisSource(
    table="customer_purchases",
    timestamp_field="event_time",
    created_timestamp_column="created_at",
)
```

Once the feature view is registered, callers use the existing Feast API.

```python
job = store.get_historical_features(
    entity_df="SELECT customer_id, event_timestamp FROM training_examples",
    features=["purchase_stats:order_count"],
    filter_by_created_timestamp=True,
)
training_data = job.to_arrow()
```

## How retrieval works

```text
Entity rows + feature references
             |
             v
DorisOfflineStore builds SQL
             |
             v
Doris joins and ranks eligible feature rows
             |
             v
ConnectorX reads the result into Arrow
             |
             v
DorisRetrievalJob restores request columns and runs local transforms
             |
             v
Arrow table or pandas DataFrame
```

For each input row, Doris matches the join keys and excludes events after
the prediction time. A positive TTL sets an inclusive lower bound. The latest
event wins, with creation time breaking ties. When the caller enables
`filter_by_created_timestamp`, a correction created at 11:00 is also excluded
from the 10:30 example, even if it describes a 10:00 event.

Each input row gets its own ID. Ranking each view separately preserves duplicate
requests and prevents matches across views from multiplying rows. A left join
keeps unmatched requests with null features. Event and creation times use UTC.

| Input | Execution |
| --- | --- |
| SQL query | Doris evaluates the entity query alongside the feature sources. This is the preferred path for large inputs. |
| pandas DataFrame | Feast embeds row IDs, keys, and timestamps in SQL and restores other columns locally. Statement size limits apply, and query logs may contain entity values. |
| Date range | Feast derives distinct key and timestamp pairs from the requested views. The views must share the same join keys. |

For materialization, a separate query selects the latest row per key in the
requested interval. Feast writes those rows to the configured online store.
Doris needs no staging tables or write privileges.

### Proposed functionality

| Python SDK operation | First release |
| --- | --- |
| `get_historical_features` | Point-in-time joins and date-range retrieval |
| `pull_latest_from_table_or_query` | Latest values for materialization |
| `pull_all_from_table_or_query` | All rows or a bounded time range |
| `DorisRetrievalJob` | `to_arrow()`, `to_df()`, `to_sql()`, and local on-demand transformations |
| `offline_write_batch`, `write_logged_features`, and `persist()` | Unsupported |

## Dependency and compatibility

- **Installation.** The prototype declares `connectorx>=0.4.4,<0.5` in the Doris
  extra and imports it when a read starts. A missing driver should produce an
  error naming `feast[doris]`. The store should fail explicitly if the driver
  is unavailable. Silently switching to PyMySQL could change type inference
  and memory use. Base installs and other stores keep their current dependencies.
  The prototype also includes Doris in the aggregate CI extra.
- **Distribution.** [ConnectorX 0.4.6 release files](https://pypi.org/project/connectorx/0.4.6/#files)
  include CPython 3.11–3.14 wheels for Linux (manylinux 2.28, x86-64 and ARM64),
  macOS (Intel and Apple silicon), and Windows x86-64. The CPython 3.13 Linux
  x86-64 wheel is about 55 MiB. Wheel availability alone does not establish
  compatibility. The prototype was tested on Linux x86-64 with Python 3.13.
- **Connection.** The driver uses the [MySQL text protocol](https://sfu-db.github.io/connector-x/databases/mysql.html)
  and `prefer_socket=false` to avoid a localhost probe for `@@socket` that Doris
  rejects. Credentials come from repository configuration. The connection URI
  must stay out of logs and registry metadata.
- **Registry.** `DorisSource` uses Feast's existing custom source format for the
  table or SQL query. No protobuf migration or change to the `OfflineStore`
  interface is needed. Source queries must be trusted and free of credentials.
- **Memory.** The full Arrow result must fit in client memory. Converting to
  pandas may require additional memory. The initial implementation uses neither
  streaming nor ConnectorX query partitioning.

## Alternatives and evidence

| Option | Trade-off |
| --- | --- |
| PyMySQL, directly or through SQLAlchemy | Feast already offers PyMySQL in its MySQL extra. It was faster for the smallest result. The tested path builds Python rows and converts them to Arrow. |
| [Doris Arrow Flight SQL](https://doris.apache.org/docs/4.x/connection-integration/arrow-flight-sql/) | Supports Arrow reads through a separate endpoint and an ADBC driver. It is worth evaluating where that service is available. We have no comparative timing for it. |
| External Feast plugin | Keeps the dependency outside Feast and leaves packaging, compatibility testing, and releases to a separate project. |

### Local SQL-to-Arrow timings

| Rows returned | ConnectorX 0.4.6 | PyMySQL 1.2.4 |
| ---: | ---: | ---: |
| 1,000 | 89 ms | 78 ms |
| 100,000 | 147 ms | 592 ms |
| 500,000 | 414 ms | 2,621 ms |

Both readers ran the same Feast-generated SQL against one local Doris 4.1.3
container. The client ran Python 3.13.5 and PyArrow 26.0.1 on Debian under
WSL 2 with an Intel Core i9-10850K. Each synthetic customer had two events
and one prediction time between them. The result contained an ID, a timestamp,
an integer count, and a floating-point amount.

Each cell is the median of six timed calls after one warm-up per reader and
size. The order alternated. Timings include connection setup, SQL execution,
fetching, and Arrow construction. The PyMySQL baseline used a buffered cursor,
`fetchall()`, and typed Arrow arrays. We excluded SQL generation, schema
discovery, and validation. All returned values matched after sorting by ID.
The [workload and reproduction steps](https://github.com/feast-dev/feast/issues/7361#local-benchmark)
describe a single-machine comparison. These numbers do not predict full
training job latency or peak memory use.

## Validation and rollout

The [prototype tests](https://github.com/Bing1996/feast/blob/e62bce4db4b7c5d0fbab2993a498c5efeae0d3ad/sdk/python/tests/integration/offline_store/test_doris_offline_store.py)
cover schema discovery, point-in-time retrieval, multi-view joins with string
keys, and materialization into SQLite. All four live tests and 43 targeted
unit tests passed. Before shipping the integration, I propose these checks.

1. **Protect column names.** ConnectorX 0.4.6 returned `number` for
   `SELECT number AS customer_id FROM numbers("number"="10")`. This can break
   join-key discovery. Add live tests for aliases on both entity and feature
   queries. Preserve the expected names or reject ambiguous results with a
   clear diagnostic before returning features.
2. **Verify the dependency range.** Test the minimum and latest allowed
   ConnectorX releases against the same Doris image. Raise the lower bound
   if the minimum fails. Check that a clean base installation can import
   Feast and use an unrelated store without ConnectorX.
3. **Exercise correctness in CI.** Run the Doris integration suite against
   a disposable container. Include TTL boundaries, late corrections, duplicate
   requests, null values, field mappings, and empty results. Keep performance
   measurements separate from pass/fail tests.
4. **Document deployment limits.** Publish the tested version matrix, supported
   types, and connection settings. Verify credential redaction and document
   how to configure encrypted connections before recommending production use.

## Questions for reviewers

- Does the direct Arrow path justify the optional native dependency, or would
  you prefer the existing PyMySQL extra for the first release?
- Should Doris tests run in a dedicated job so other CI jobs can skip the
  ConnectorX wheel?
- Which Doris and Python versions should the initial compatibility checks cover?
