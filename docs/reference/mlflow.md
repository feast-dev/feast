# MLflow Integration

Feast provides **native integration** with [MLflow](https://mlflow.org/) for automatic feature lineage tracking alongside ML experiments. When enabled, every feature retrieval is logged to the active MLflow run.

## Overview

- **Which features did this model use?** -- auto-logged on every `get_historical_features()` / `get_online_features()` call
- **Which feature service should I use to serve this model?** -- resolved from model URI via `store.mlflow.resolve_features()`
- **Can I reproduce the exact training data?** -- entity DataFrame saved as an MLflow artifact
- **Which models break if I change a feature view?** -- reverse index via the Feast UI `/api/mlflow-feature-usage` endpoint
- **When was the feature store last updated?** -- `feast apply` and `feast materialize` logged to a separate ops experiment

### Capabilities

| Capability | How |
|---|---|
| Auto-log feature metadata | Tags on every retrieval inside an active MLflow run |
| Entity DataFrame archival | `entity_df.parquet` artifact for full reproducibility |
| Model registration with lineage | `feast.feature_service` tag propagated to model versions |
| Training-to-prediction linkage | `store.mlflow.load_model()` links prediction runs back to training runs |
| Model-to-feature resolution | Map any model URI back to its Feast feature service |
| Operation audit trail | `feast apply` / `feast materialize` logged to `{project}-feast-ops` |
| `store.mlflow` API | Single entry point — zero `import mlflow`, zero client objects |
| Feast UI integration | Per-feature-view usage stats and registered model associations |

## Installation

MLflow is an optional dependency:

```bash
pip install feast[mlflow]
```

## Configuration

Add the `mlflow` section to your `feature_store.yaml`:

```yaml
project: my_project
registry: data/registry.db
provider: local
online_store:
  type: sqlite
  path: data/online_store.db

mlflow:
  enabled: true
  tracking_uri: http://127.0.0.1:5000   # optional, falls back to MLFLOW_TRACKING_URI env var
  auto_log: true                         # default
  auto_log_entity_df: false              # default
  entity_df_max_rows: 100000             # default
  log_operations: false                  # default
  ops_experiment_suffix: "-feast-ops"    # default
```

### Configuration options

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `enabled` | bool | `false` | Master switch for the entire integration |
| `tracking_uri` | string | *(none)* | MLflow tracking server URI. Falls back to `MLFLOW_TRACKING_URI` env var, then MLflow default (`./mlruns`) |
| `auto_log` | bool | `true` | Automatically log feature metadata on every retrieval when an active MLflow run exists |
| `auto_log_entity_df` | bool | `false` | Save the entity DataFrame as `entity_df.parquet` artifact on historical retrieval |
| `entity_df_max_rows` | int | `100000` | Skip entity DataFrame artifact upload for DataFrames exceeding this limit |
| `log_operations` | bool | `false` | Log `feast apply` and `feast materialize` to a separate MLflow experiment |
| `ops_experiment_suffix` | string | `"-feast-ops"` | Suffix appended to project name for the operations experiment |
| `enable_distributed_tracing` | bool | `false` | Record MLflow trace spans for feature reads, writes and MCP tool calls (see [Distributed tracing](#distributed-tracing)) |

### Tracking URI resolution

The tracking URI is resolved in this order:

1. `tracking_uri` field in `feature_store.yaml`
2. `MLFLOW_TRACKING_URI` environment variable
3. MLflow's default (`./mlruns` local directory)

This means you can omit `tracking_uri` from the YAML and set `MLFLOW_TRACKING_URI` in your environment instead, or it would be pulled from `./mlruns` automatically when both are not set.

## What gets logged

### Tags on retrieval runs

When `auto_log: true` and an active MLflow run exists, each `get_historical_features()` or `get_online_features()` call records:

| Tag | Example | Description |
|-----|---------|-------------|
| `feast.project` | `my_project` | Feast project name |
| `feast.retrieval_type` | `historical` / `online` | Type of feature retrieval |
| `feast.feature_service` | `driver_activity_v1` | Auto-resolved feature service name (if matched) |
| `feast.feature_views` | `driver_hourly_stats` | Comma-separated feature view names |
| `feast.feature_refs` | `driver_hourly_stats:conv_rate,...` | All feature references |
| `feast.entity_count` | `200` | Number of entities in the request |
| `feast.feature_count` | `5` | Number of features retrieved |

### Metrics

| Metric | Example | Description |
|--------|---------|-------------|
| `feast.job_submission_sec` | `0.4321` | Feature retrieval duration in seconds |

### Artifacts

When `auto_log_entity_df: true` and the entity DataFrame has fewer than `entity_df_max_rows` rows:

| Artifact | Description |
|----------|-------------|
| `entity_df.parquet` | Full entity DataFrame used in the retrieval |

When a model is logged via `store.mlflow.log_model()`:

| Artifact | Description |
|----------|-------------|
| `feast_features.json` | JSON list of the feature references the run retrieved. Only written when `log_model` is called without `features` |

### Entity DataFrame metadata

Regardless of `auto_log_entity_df`, the following metadata is logged when present:

| Tag / Param | When | Description |
|-------------|------|-------------|
| `feast.entity_df_type` | Always | `dataframe`, `sql`, or `range` |
| `feast.entity_df_rows` | DataFrame input | Row count |
| `feast.entity_df_columns` | DataFrame input | Column names |
| `feast.entity_df_query` | SQL input | The SQL query string |
| `feast.start_date` / `feast.end_date` | Range-based input | Date range |

### Operation logs

When `log_operations: true`, `feast apply` and `feast materialize` create self-contained runs in the `{project}{ops_experiment_suffix}` experiment (default: `my_project-feast-ops`):

**Apply runs:**

| Tag / Metric | Example |
|--------------|---------|
| `feast.operation` | `apply` |
| `feast.project` | `my_project` |
| `feast.feature_views_changed` | `driver_hourly_stats,order_stats` |
| `feast.feature_services_changed` | `driver_activity_v1` |
| `feast.entities_changed` | `driver,restaurant` |
| `feast.apply.feature_views_count` | `2` |
| `feast.apply.feature_services_count` | `1` |
| `feast.apply.entities_count` | `2` |

**Materialize runs:**

| Tag / Metric | Example |
|--------------|---------|
| `feast.operation` | `materialize` / `materialize_incremental` |
| `feast.project` | `my_project` |
| `feast.materialize.feature_views` | `driver_hourly_stats` |
| `feast.materialize.start_date` | `2024-01-01T00:00:00` |
| `feast.materialize.end_date` | `2024-01-02T00:00:00` |
| `feast.materialize.duration_sec` | `12.3456` |

## Usage

### Automatic logging (zero code)

With the configuration above, feature metadata is logged automatically whenever there is an active MLflow run. No explicit `import mlflow` is needed — just use `store.mlflow`:

```python
from feast import FeatureStore

store = FeatureStore(".")

with store.mlflow.start_run(run_name="my_training"):
    training_df = store.get_historical_features(
        features=store.get_feature_service("driver_activity_v1"),
        entity_df=entity_df,
    ).to_df()
    # The run is now tagged with feast.feature_refs, feast.feature_views, etc.

    model = train(training_df)
    store.mlflow.log_model(model, "model")
```

No extra code needed — the tags are written automatically.

### `store.mlflow` API (recommended)

`store.mlflow` is the primary way to interact with the Feast–MLflow integration. It provides Feast-enhanced versions of common MLflow operations, and delegates everything else to the raw `mlflow` module:

```python
from feast import FeatureStore
from sklearn.linear_model import LogisticRegression

store = FeatureStore(".")

# Training
with store.mlflow.start_run(run_name="v1_training"):
    df = store.get_historical_features(
        features=store.get_feature_service("driver_activity_v1"),
        entity_df=entity_df,
    ).to_df()

    model = LogisticRegression().fit(X, y)
    store.mlflow.log_model(model, "model")     # Feast-enhanced: saves feast_features.json
    train_run_id = store.mlflow.active_run_id

# Register model (auto-tags version with feast.feature_service)
store.mlflow.register_model(f"runs:/{train_run_id}/model", "driver_model")

# Prediction (auto-links to training run)
with store.mlflow.start_run(run_name="prediction"):
    model = store.mlflow.load_model("models:/driver_model/1")
    online_features = store.get_online_features(
        features=store.get_feature_service("driver_activity_v1"),
        entity_rows=[{"driver_id": 1001}],
    )
    predictions = model.predict(...)
```

### `feast.mlflow` module API (alternative)

For users who prefer a module-level import, `feast.mlflow` is a **drop-in replacement for `import mlflow`** that delegates to the same `store.mlflow` client under the hood:

```python
import feast.mlflow
from feast import FeatureStore

store = FeatureStore(".")   # auto-registers with feast.mlflow

with feast.mlflow.start_run(run_name="training"):
    df = store.get_historical_features(...).to_df()
    feast.mlflow.log_params({"lr": "0.01"})     # plain passthrough
    feast.mlflow.log_metrics({"f1": 0.85})       # plain passthrough
    feast.mlflow.log_model(model, "model")       # Feast-enhanced
```

#### Store resolution

`feast.mlflow` resolves its `FeatureStore` in this order:

1. **Explicit `feast.mlflow.init(store)`** — if called, overrides everything
2. **Auto-registered** — the most recently created `FeatureStore` with `mlflow.enabled=true` registers itself automatically
3. **Auto-discovery** — falls back to `FeatureStore(".")` from the current directory

In most cases, simply creating a `FeatureStore(...)` is enough — no `init()` needed.

#### Error handling

`feast.mlflow` raises clear errors on first use if something is misconfigured:

| Condition | Error |
|-----------|-------|
| No `feature_store.yaml` in cwd and no store created | `RuntimeError` with guidance to call `feast.mlflow.init(store)` |
| `mlflow.enabled` is not set to `true` | `RuntimeError` with guidance to set `mlflow.enabled=true` |
| `mlflow` pip package not installed | `ImportError` with guidance to run `pip install feast[mlflow]` |

When `mlflow.enabled` is `false` (or omitted), `store.mlflow` returns `None`, allowing callers to guard with `if store.mlflow:`. The `feast.mlflow` module raises `RuntimeError` only when you attempt to use it without an enabled store.

### Feast-enhanced functions

These functions add automatic Feast tagging and lineage on top of their MLflow counterparts:

| Function | Enhancement |
|----------|-------------|
| `store.mlflow.start_run(run_name, tags)` | Auto-tags run with `feast.project` |
| `store.mlflow.log_model(model, path, flavor, features)` | Stores `features` in the model's metadata, or attaches `feast_features.json` if they are not passed |
| `store.mlflow.register_model(model_uri, name)` | Auto-tags model version with `feast.feature_service` |
| `store.mlflow.load_model(model_uri)` | Auto-tags prediction run with training lineage |

**Supported model flavors for `log_model()`:** `sklearn`, `pytorch`, `xgboost`, `lightgbm`, `tensorflow`, `keras`, `pyfunc`.

### Feast-only functions

These are unique to the Feast integration and have no `mlflow` equivalent:

| Function | Description |
|----------|-------------|
| `store.mlflow.resolve_features(model_uri)` | Resolve model URI to Feast feature service name |
| `store.mlflow.get_training_entity_df(run_id, ...)` | Recover entity DataFrame from a past MLflow run |
| `store.mlflow.log_training_dataset(df, dataset_name)` | Log a training DataFrame as an MLflow dataset input |
| `store.mlflow.active_run_id` | Current active MLflow run ID (or `None`) |
| `store.mlflow.client` | The underlying `MlflowClient` instance for advanced queries |
| `feast.mlflow.init(store)` | Explicitly bind `feast.mlflow` module to a `FeatureStore` (optional) |

### Passthrough behavior

The `feast.mlflow` module delegates any attribute not listed above to the raw `mlflow` module. This means you can use `feast.mlflow` as a drop-in replacement for `import mlflow`:

```python
feast.mlflow.log_params(params)             # passes through to mlflow.log_params
feast.mlflow.log_metrics(metrics)
feast.mlflow.set_tag("env", "staging")
feast.mlflow.MlflowClient()
```

`store.mlflow` does **not** have this passthrough — it only exposes the Feast-enhanced and Feast-only methods listed above. To access raw `mlflow` functions from `store.mlflow`, use the escape hatches:

```python
store.mlflow.client.log_param(run_id, "lr", "0.01")  # via MlflowClient instance
store.mlflow.mlflow.log_params(params)                # via raw mlflow module
```

### Resolve a model back to its feature service

```python
from feast import FeatureStore

store = FeatureStore(".")
fs_name = store.mlflow.resolve_features("models:/driver_model/1")
# Returns: "driver_activity_v1"
```

Resolution order:
1. Model version tag `feast.feature_service` (set by `register_model()`)
2. Training run tag `feast.feature_service` (set by auto-logging)

### Keep the feature definition with the model

Instead of registering a feature service for every model, you can store the list of
features inside the model and let Feast read it from there.

**Train and push.** Pass a `FeatureService` that was never applied to Feast:

```python
inputs = FeatureService(name="fraud", features=[card_activity[["spend_7d"]], card_risk])

df = store.get_historical_features(entity_df=entity_df, features=inputs).to_df()

with store.mlflow.start_run() as run:
    store.mlflow.log_model(model, "model", features=inputs)
store.mlflow.register_model(f"runs:/{run.info.run_id}/model", "fraud")
```

The definition is saved in the model's metadata, so it is frozen with the model
version. It holds names only (feature views, aliases, join key mappings and
features), not data source details. When you call MLflow's own `log_model`, pass
`metadata=store.mlflow.features_metadata(inputs)`. To read a definition back, use
`store.mlflow.load_features("models:/fraud@production")`.

Models logged with `features` do not get a `feast_features.json`; `resolve_features`
checks the feature service against the model's metadata instead.

**Serve.** Apply one pointer per model to the feature repo. It does not change when a
new version is pushed:

```python
fraud = FeatureService(name="fraud", model="models:/fraud@production")
```

Then update Feast after each promotion, or on a schedule:

```bash
feast feature-services sync
```

`feast apply` syncs too. Feast stores the definitions in its own registry, so serving
does not depend on MLflow. If a version cannot be read, or needs a feature that does not
exist, the last good version stays in use: `sync` fails, and `apply` prints a warning.
`apply` fails instead if you change what a service points to and the new model cannot be read,
because the service would lose the features it serves now.

**Request the version you have loaded.** During a rollout some servers still run the
previous model, so they should name their version:

```python
store.get_online_features(
    features=store.get_feature_service("fraud", model_version="3"), entity_rows=rows
)
```

Over HTTP, send `"feature_service": "fraud", "model_version": "3"`. Without a version you
get the one synced last. Feast keeps the 10 most recently synced versions.

{% hint style="warning" %}
Whoever can push or promote a version of the model decides which features are returned to
everyone with `READ_ONLINE` on the feature service. Make sure access control is enabled in
MLflow: open source MLflow does not enable it by default.
{% endhint %}

Limitations:

- The Go feature server serves the version synced last and rejects `model_version`.
- `precompute_online` cannot be combined with `model`.
- Feature view versions are only pinned if you pin them yourself, e.g. `"card_risk@v2"`.

[examples/model-backed-feature-services](https://github.com/feast-dev/feast/tree/master/examples/model-backed-feature-services)
runs the whole flow.

### Reproduce training from a past run

```python
from feast import FeatureStore

store = FeatureStore(".")

entity_df = store.mlflow.get_training_entity_df(run_id="abc123")

with store.mlflow.start_run(run_name="retrain_v2"):
    new_df = store.get_historical_features(
        features=store.get_feature_service("driver_activity_v1"),
        entity_df=entity_df,
    ).to_df()
    model = train(new_df)
    store.mlflow.log_model(model, "model")
```

This requires `auto_log_entity_df: true` to have been enabled when the original run was recorded.

## Distributed tracing

With `enable_distributed_tracing: true`, the feature server records an MLflow
span for each call to these endpoints, named after the method and path (for
example `POST /get-online-features`):

- `/get-online-features`
- `/search`
- `/retrieve-online-documents`
- `/write-to-online-store`

Spans go to the experiment named after the project and carry
`http.status_code`; the read endpoints also carry `feast.features`.

Tracing needs MLflow 3.9 or later. If tracing can't start, Feast logs a
warning that starts with `MLflow tracing is off:` and keeps serving without it.

```yaml
mlflow:
  enabled: true
  tracking_uri: http://127.0.0.1:5000
  enable_distributed_tracing: true
```

To see Feast's span inside your agent's trace, send the W3C `traceparent` header:

```python
import mlflow
import requests
from mlflow.tracing import get_tracing_context_headers_for_http_request

with mlflow.start_span("agent"):
    requests.post(
        "http://feast-server:6566/get-online-features",
        json={"features": ["driver_hourly_stats:conv_rate"], "entities": {"driver_id": [1001]}},
        headers=get_tracing_context_headers_for_http_request(),
    )
```

### MCP tool calls

Each MCP tool call gets a `tools/call <tool>` span. It joins the agent's trace
when the MCP request carries `traceparent`, and records the `mcp-session-id`
header as `feast.mcp_session_id`. The feature server span for the endpoint the
tool calls nests under it.

- **MCP server built into the feature server** (`feature_server.mcp_enabled`):
  traced when `enable_distributed_tracing` is on.
- **Standalone `feast mcp` server**: turn it on with `--mlflow-tracing`,
  `FEAST_MCP_MLFLOW_TRACING=true` or `mlflow_tracing: true` in
  `feast_mcp.yaml`. MLflow reads where to send spans from
  `MLFLOW_TRACKING_URI` and `MLFLOW_EXPERIMENT_NAME`.

## Feast UI integration

The Feast UI server exposes three API endpoints that aggregate data from MLflow:

| Endpoint | Description |
|----------|-------------|
| `/api/mlflow-runs` | All Feast-tagged MLflow runs with linked registered models |
| `/api/mlflow-feature-usage` | Per-feature-view usage stats (run count, last used, associated models) |
| `/api/mlflow-feature-models` | Reverse index of feature refs to registered models |

The feature view detail page in the Feast UI displays:
- **MLflow Training Runs** count and **Last Used** date in the header stats
- An **MLflow Usage** panel showing training run count, relative last-used time, and a table of registered models that depend on the feature view

Start the Feast UI with:

```bash
feast ui --host 127.0.0.1 --port 8888
```

## MLflow as a DataSource 

Feast supports MLflow as a first-class **offline DataSource** via `MlflowDatasetSource`. Users define `FeatureView(source=MlflowDatasetSource(...))` and call `get_historical_features()` / `create_saved_dataset()` to retrieve tabular data from MLflow-tracked artifacts or GenAI Datasets.

### Dual-mode design

`MlflowDatasetSource` supports two modes:

| Mode | When to use | Config fields |
|---|---|---|
| **GenAI Dataset** | Flywheel path — curated trace/assessment records from MLflow GenAI Datasets | `dataset_name` or `dataset_id` |
| **Artifact** | General purpose — download tabular artifacts (Parquet/CSV) from MLflow runs | `run_id` + `artifact_path` + `artifact_format` |

### GenAI Dataset mode

Reads from MLflow GenAI EvaluationDatasets via `get_dataset().to_df()`. This is the primary path for the tracing → assessment → training data flywheel.

```python
from feast import Entity, FeatureView, Field, FileSource
from feast.infra.data_sources.mlflow import MlflowDatasetSource
from feast.types import String

batch_sink = FileSource(path="data/eval_records.parquet", timestamp_field="event_timestamp")

source = MlflowDatasetSource(
    name="eval_dataset",
    dataset_name="production_validation_set",
    batch_source=batch_sink,
    timestamp_field="event_timestamp",
    field_mapping={"expectations.expected_response": "expected_response"},
)

fv = FeatureView(
    name="eval_records",
    entities=[Entity(name="record_id", join_keys=["record_id"])],
    schema=[Field(name="expected_response", dtype=String)],
    source=source,
)
```

### Artifact mode

Downloads Parquet or CSV artifacts from MLflow runs via `mlflow.artifacts.download_artifacts()`.

```python
source = MlflowDatasetSource(
    name="training_features",
    run_id="abc123def456",
    artifact_path="outputs/features.parquet",
    artifact_format="parquet",   # or "csv"
    batch_source=FileSource(path="data/features.parquet", timestamp_field="ts"),
    timestamp_field="ts",
)
```

### Retrieving historical features

Once registered, use `get_historical_features()` as with any other DataSource:

```python
from feast import FeatureStore

store = FeatureStore(".")
features = store.get_historical_features(
    entity_df=entity_df,
    features=["eval_records:expected_response"],
)
training_df = features.to_df()
```

### `batch_source` for writeback

`MlflowDatasetSource` is read-only — it does not support writing back to MLflow. A `batch_source` (e.g., `FileSource`) is always required for `create_saved_dataset()` and materialization writeback.

### Authentication

For RHOAI deployments, auth tokens are propagated automatically:

1. **User-initiated requests**: The Bearer token from the Feast API request is forwarded to MLflow
2. **Automated jobs** (materialization CronJobs): The pod's ServiceAccount token is used
3. **Local dev**: Falls back to `MLFLOW_TRACKING_TOKEN` env var or no auth

### Graceful degradation

- When `mlflow` is not installed, attempting to use `MlflowDatasetSource` raises a clear `ImportError` with install instructions
- Non-MLflow FeatureViews are completely unaffected by MLflow availability
- The feature server starts normally without MLflow

### Configuration

The `mlflow:` section in `feature_store.yaml` supports DataSource-specific fields:

```yaml
mlflow:
  enabled: true
  tracking_uri: https://mlflow.example.com:8443
  ca_bundle: /etc/pki/tls/odh-trusted-ca-bundle.crt
  supported_artifact_formats:
    - parquet
    - csv
  request_timeout: 30
  max_retries: 3
  retry_backoff_factor: 1.0
```

| Field | Type | Default | Description |
|---|---|---|---|
| `ca_bundle` | `str` | `None` | Path to CA bundle for TLS verification (falls back to `REQUESTS_CA_BUNDLE` env var) |
| `supported_artifact_formats` | `list[str]` | `["parquet", "csv"]` | Artifact formats the adapter will accept |
| `request_timeout` | `int` | `30` | Timeout in seconds for individual HTTP requests to the MLflow tracking server |
| `max_retries` | `int` | `3` | Maximum retry attempts for transient MLflow API failures (timeouts, 5xx, connection errors) |
| `retry_backoff_factor` | `float` | `1.0` | Base factor for exponential backoff between retries (wait = factor × 2^attempt) |

### CLI commands

#### `feast mlflow validate-source`

Validates that an MlflowDatasetSource-backed FeatureView is reachable and schema-compatible:

```bash
feast mlflow validate-source eval_records
```

Checks performed:
- Config validation (mode, batch_source, artifact_format)
- Schema introspection (column names and types from MLflow)
- Schema match (FeatureView features vs source columns)

#### `feast mlflow list-sources`

Lists all FeatureViews backed by MlflowDatasetSource:

```bash
feast mlflow list-sources
```

#### `feast mlflow sync-dataset`

Syncs an MLflow GenAI Dataset into a Feast FeatureView (for Tier 3 offline stores like BigQuery, Snowflake, Redshift):

```bash
feast mlflow sync-dataset --feature-view eval_records
feast mlflow sync-dataset --feature-view eval_records --full-refresh
feast mlflow sync-dataset --feature-view eval_records --dry-run
feast mlflow sync-dataset --feature-view eval_records --batch-size 5000
feast mlflow sync-dataset --feature-view eval_records --field-mapping mapping.json
```

When `--feature-view` is omitted, syncs all FeatureViews whose source is `MlflowDatasetSource`. Supports incremental sync (default) via watermark tags and full refresh via `--full-refresh`.

An incremental sync writes the records that were created or updated in MLflow since the last sync of the same view. The time of that sync is kept in a tag on the MLflow dataset, one for each project and view. If two deployments use the same project name and sync the same dataset, give each its own `watermark_key` under `mlflow.dataset_sync` in `feature_store.yaml`.

#### `feast mlflow preview-dataset`

Preview flattened records from an MLflow GenAI Dataset:

```bash
feast mlflow preview-dataset --source agent-feedback-v3 --limit 10
```

Fetches the dataset, flattens nested fields, and displays a preview. Useful for inspecting data shape before defining a FeatureView.
