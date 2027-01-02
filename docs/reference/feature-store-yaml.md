# feature\_store.yaml

## Overview

`feature_store.yaml` is a file that is placed at the root of the [Feature Repository](feature-repository.md). This file contains configuration about how the feature store runs. An example `feature_store.yaml` is shown below:

{% code title="feature\_store.yaml" %}
```yaml
project: loyal_spider
registry: data/registry.db
provider: local
online_store:
    type: sqlite
    path: data/online_store.db
```
{% endcode %}

## Fields in feature\_store.yaml

* **provider** \("local" or "gcp"\)  — Defines the environment in which Feast will execute data flows.
* **registry** \(a local or GCS filepath\) — Defines the location of the feature registry.
* **online\_store** — Configures the online store. This field will have various subfields depending on the type of online store. Each store's page under [Online stores](online-stores/README.md) lists its options, for example the Bigtable read settings that only the Go feature server uses ([Bigtable](online-stores/bigtable.md#go-feature-server)). The sqlite and datastore options are:
  * **type** \("sqlite" or "datastore"\) — Defines the type of online store.
  * **path** \(a local filepath\) — Parameter for the sqlite online store. Defines the path to the SQLite database file.
  * **project\_id**  — Optional parameter for the datastore online store. Sets the GCP project id used by Feast, if not set Feast will use the default GCP project id in the local environment.
* **project** — Defines a namespace for the entire feature store. Can be used to isolate multiple deployments in a single installation of Feast.

### dbt

The optional `dbt` block sets defaults for `feast dbt import`:

```yaml
dbt:
  default_ttl_days: 30
```

* **default_ttl_days** — Non-negative integer TTL in days for imported feature
  views. Defaults to **7**. An explicit `--ttl-days` takes precedence, including
  zero. The CLI warns for values outside 1–365 days.

The setting applies to direct imports and generated Python definitions. See
[dbt integration](../how-to-guides/dbt-integration.md#configuring-the-default-ttl)
for precedence and migration from the previous one-day default.

### feature_server

The `feature_server` block configures the Python Feature Server when it is used
to serve online features and handle `/push` requests. This section is optional
and only applies when running the Python feature server.

An example configuration:

```yaml
feature_server:
  type: local
  metrics: # Prometheus metrics configuration. Also achievable via `feast serve --metrics`.
    enabled: true             # Enable Prometheus metrics server on port 8000
    resource: true            # CPU / memory gauges
    request: true             # endpoint latency histograms & request counters
    online_features: true     # online feature retrieval counters + store read & ODFV transform timing
    push: true                # push request counters
    materialization: true     # materialization counters & duration histograms
    freshness: true           # per-feature-view freshness gauges
  offline_push_batching_enabled: true # Enables batching of offline writes processed by /push. Online writes are unaffected.
  offline_push_batching_batch_size: 100 # Maximum number of buffered rows before writing to the offline store.
  offline_push_batching_batch_interval_seconds: 5 # Maximum time rows may remain buffered before a forced flush.
```

### offline_server

The `offline_server` block configures the offline feature server (`feast
serve_offline`). This section is optional and only applies when running the
offline server.

```yaml
offline_server:
  enable_sql_entity_df: false # Allow clients to pass a SQL-string entity_df to get_historical_features.
```

* **enable_sql_entity_df** — When `false` (the default), the offline server
  rejects a SQL-string `entity_df` in `get_historical_features`. Such a query is
  executed by the offline store under its own credentials and is not restricted
  to the requested feature views' sources, so it is treated as a privileged
  capability. When set to `true`, a SQL-string `entity_df` is accepted, and its
  use additionally requires an admin-level (project `UPDATE`) permission at
  request time. This setting only affects the offline server; direct (in-process)
  offline store usage is unaffected.

### registry

The `registry` field can be a simple path string or an object with additional
configuration. When using the REST registry server, MCP support can be enabled:

```yaml
registry:
  registry_type: sql
  path: postgresql+psycopg://feast:feast@localhost:5432/feast #pragma: allowlist secret
  mcp:
    enabled: true
```

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `registry_type` | string | `file` | Registry backend (`file`, `sql`, etc.) |
| `path` | string | — | Connection string or file path |
| `schema_mode` | string | `auto` | SQL registry only. `auto`: create tables on startup; `verify`: check tables exist, error if missing; `skip`: no DDL or verification. See [SQL Registry docs](registries/sql.md#schema-management-schema_mode). |
| `mcp.enabled` | bool | `false` | Enable MCP (Model Context Protocol) on the REST registry server |
| `serve_features_while_materializing` | bool | `false` | Keep serving a feature view's last-materialized values while it is in the `MATERIALIZING` state, instead of rejecting online requests during materialization |
| `materialization_intervals_retention_mode` | string | `keep_all` | How `FeatureView.materialization_intervals` is bounded when a materialize run is recorded. `keep_all`: append every run; `coalesce`: merge contiguous/overlapping windows; `max_age_days`: keep windows within N days of the latest end; `max_count`: keep the most recent N windows. See below. |
| `materialization_intervals_retention_value` | int | — | N for `max_age_days` (days) and `max_count` (window count). Required and must be positive for those two modes; ignored otherwise. |

When `serve_features_while_materializing` is `true`, online serving continues for a
feature view while `feast materialize` runs against a shared registry (which
transitions the feature view to `MATERIALIZING`). This avoids serving interruptions
from routine incremental materialization; feature views serve their
last-materialized values until materialization completes. States that never had
online data (e.g. `CREATED`, `GENERATED`) remain gated.

When `registry.mcp.enabled` is `true`, the REST registry server exposes registry
metadata (entities, feature views, feature services) as MCP tool endpoints for
LLM agents. Requires `feast[mcp]` to be installed.

#### Materialization interval retention

Each `materialize`/`materialize-incremental` run appends a window to the feature
view's `materialization_intervals`. With frequent incremental runs this list grows
unbounded (tens of thousands of entries after weeks of 5-minute runs), which bloats
the serialized registry and slows the first `get_online_features` call after every
registry refresh, since the feature view is re-parsed from the registry proto.
`materialization_intervals_retention_mode` bounds that growth on write:

```yaml
registry:
  registry_type: sql
  path: postgresql+psycopg://feast:feast@localhost:5432/feast #pragma: allowlist secret
  materialization_intervals_retention_mode: max_age_days
  materialization_intervals_retention_value: 30
```

- `keep_all` (default): no change in behavior — every run is retained.
- `coalesce`: merge contiguous/overlapping windows (for gap-free incremental
  materialization this collapses to a single entry).
- `max_age_days`: keep only windows whose end is within `value` days of the latest end.
- `max_count`: keep only the most recent `value` windows.

Every mode preserves the latest end time, so `materialize-incremental` resumes from
the correct point regardless of mode and never re-materializes already-materialized
data. Retention is applied only when a materialize run is recorded, never on registry
reads or refreshes. Because the non-default modes drop or merge per-run entries, use
the OpenLineage lineage pages for full per-run materialization history rather than
this field.

## Providers

The `provider` field defines the environment in which Feast will execute data flows. As a result, it also determines the default values for other fields.

### Local

When using the local provider:

* Feast can read from **local Parquet data sources.**
* Feast performs historical feature retrieval \(point-in-time joins\) using **pandas.**
* Feast performs online feature serving from a **SQLite database.**

### **GCP**

When using the GCP provider:

* Feast can read data from **BigQuery data sources.**
* Feast performs historical feature retrieval \(point-in-time joins\) in **BigQuery.**
* Feast performs online feature serving from **Google Cloud Datastore.**

**Permissions**

<table>
  <thead>
    <tr>
      <th style="text-align:left"><b>Command</b>
      </th>
      <th style="text-align:left">Component</th>
      <th style="text-align:left">Permissions</th>
      <th style="text-align:left">Recommended Role</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <td style="text-align:left"><b>Apply</b>
      </td>
      <td style="text-align:left">BigQuery (source)</td>
      <td style="text-align:left">
        <p>bigquery.jobs.create</p>
        <p>bigquery.readsessions.create</p>
        <p>bigquery.readsessions.getData</p>
      </td>
      <td style="text-align:left">roles/bigquery.user</td>
    </tr>
    <tr>
      <td style="text-align:left"><b>Apply</b>
      </td>
      <td style="text-align:left">Datastore (destination)</td>
      <td style="text-align:left">
        <p>datastore.entities.allocateIds</p>
        <p>datastore.entities.create</p>
        <p>datastore.entities.delete</p>
        <p>datastore.entities.get</p>
        <p>datastore.entities.list</p>
        <p>datastore.entities.update</p>
      </td>
      <td style="text-align:left">roles/datastore.owner</td>
    </tr>
    <tr>
      <td style="text-align:left"><b>Materialize</b>
      </td>
      <td style="text-align:left">BigQuery (source)</td>
      <td style="text-align:left">bigquery.jobs.create</td>
      <td style="text-align:left">roles/bigquery.user</td>
    </tr>
    <tr>
      <td style="text-align:left"><b>Materialize</b>
      </td>
      <td style="text-align:left">Datastore (destination)</td>
      <td style="text-align:left">
        <p>datastore.entities.allocateIds</p>
        <p>datastore.entities.create</p>
        <p>datastore.entities.delete</p>
        <p>datastore.entities.get</p>
        <p>datastore.entities.list</p>
        <p>datastore.entities.update</p>
        <p>datastore.databases.get</p>
      </td>
      <td style="text-align:left">roles/datastore.owner</td>
    </tr>
    <tr>
      <td style="text-align:left"><b>Get Online Features</b>
      </td>
      <td style="text-align:left">Datastore</td>
      <td style="text-align:left">datastore.entities.get</td>
      <td style="text-align:left">roles/datastore.user</td>
    </tr>
    <tr>
      <td style="text-align:left"><b>Get Historical Features</b>
      </td>
      <td style="text-align:left">BigQuery (source)</td>
      <td style="text-align:left">
        <p>bigquery.datasets.get</p>
        <p>bigquery.tables.get</p>
        <p>bigquery.tables.create</p>
        <p>bigquery.tables.updateData</p>
        <p>bigquery.tables.update</p>
        <p>bigquery.tables.delete</p>
        <p>bigquery.tables.getData</p>
      </td>
      <td style="text-align:left">roles/bigquery.dataEditor</td>
    </tr>
  </tbody>
</table>

