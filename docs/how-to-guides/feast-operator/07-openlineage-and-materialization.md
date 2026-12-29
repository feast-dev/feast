# Guide 7 — OpenLineage & Materialization

Both `spec.openlineage` and `spec.materialization` are written into `feature_store.yaml`
for **all** service pods — they apply to the online server, offline server, registry, and
materialization jobs alike.

---

## OpenLineage Data Lineage (`spec.openlineage`)

OpenLineage emits data lineage events during `feast apply` (registry changes) and
materialization. Events go outbound from Feast pods to your OpenLineage-compatible backend
([Marquez](https://marquezproject.ai), any OpenLineage HTTP endpoint, Kafka, or a file).
No inbound ports or additional Kubernetes Services are required.

> **Dependency**: install `openlineage-python` / `feast[openlineage]` via
> [`services.runtime.pythonPackages`](02-persistence.md#installing-packages-at-pod-start-servicesruntimepythonpackages)
> (preferred) or a custom feature-server image.

### HTTP transport (Marquez)

```yaml
apiVersion: feast.dev/v1
kind: FeatureStore
metadata:
  name: sample-openlineage
spec:
  feastProject: my_project
  openlineage:
    enabled: true
    transportType: http
    transportUrl: "http://marquez.feast.svc.cluster.local:5000"
    transportEndpoint: "api/v1/lineage"
    extraConfig:
      namespace: "my-feast-project"
      producer: "feast-operator"
      emit_on_apply: "true"
      emit_on_materialize: "true"
```

### HTTP with API key authentication

```yaml
apiVersion: v1
kind: Secret
metadata:
  name: openlineage-secret
  namespace: feast
stringData:
  api_key: "<your-api-key>"
---
apiVersion: feast.dev/v1
kind: FeatureStore
metadata:
  name: sample-openlineage-auth
  namespace: feast
spec:
  feastProject: my_project
  openlineage:
    enabled: true
    transportType: http
    transportUrl: "https://marquez.example.com"
    transportEndpoint: "api/v1/lineage"
    apiKeySecretRef:
      name: openlineage-secret    # Secret must contain key "api_key"
    extraConfig:
      namespace: "my-feast-project"
      emit_on_apply: "true"
      emit_on_materialize: "true"
```

The operator reads the `api_key` value from the Secret and writes it into
`feature_store.yaml`. The Secret must be in the same namespace as the `FeatureStore`.

### Kafka transport

```yaml
openlineage:
  enabled: true
  transportType: kafka
  extraConfig:
    namespace: "my-feast-project"
    emit_on_apply: "true"
    emit_on_materialize: "true"
    bootstrap_servers: "kafka.svc:9092"
    topic: "openlineage"
    sasl_mechanism: "PLAIN"
```

### Console transport (development)

Events are printed to stdout — useful for verifying integration without a backend:

```yaml
openlineage:
  enabled: true
  transportType: console
  extraConfig:
    emit_on_apply: "true"
    emit_on_materialize: "true"
```

### Field reference

| Field | Type | Description |
|-------|------|-------------|
| `enabled` | bool | Activates OpenLineage. Must be `true` |
| `transportType` | string | `http` / `console` / `file` / `kafka` (omit to use OpenLineage SDK defaults) |
| `transportUrl` | string | Base URL for HTTP transport |
| `transportEndpoint` | string | API path appended to `transportUrl` |
| `apiKeySecretRef.name` | string | Name of a Secret containing key `api_key` |
| `extraConfig` | map[string]string | Additional settings (see below) |

### `extraConfig` keys

Values that are `"true"` or `"false"` are automatically coerced to native YAML booleans
so that Feast's Pydantic `StrictBool` validators accept them.

| Key | Type | Description |
|-----|------|-------------|
| `namespace` | string | OpenLineage namespace for emitted events |
| `producer` | string | Producer identifier in emitted events |
| `emit_on_apply` | bool string | Emit events on `feast apply` |
| `emit_on_materialize` | bool string | Emit events on materialization |
| `bootstrap_servers` | string | Kafka: comma-separated broker addresses |
| `topic` | string | Kafka: target topic name |
| `sasl_mechanism` | string | Kafka: SASL mechanism (e.g. `PLAIN`, `SCRAM-SHA-256`) |
| `file_path` | string | File transport: path to write lineage events |

---

## Materialization (`spec.materialization`)

Controls how features are written to the online store during materialization jobs. Settings
are written into `feature_store.yaml` for all pods.

```yaml
spec:
  materialization:
    onlineWriteBatchSize: 10000
    extraConfig:
      pull_latest_features: "false"
```

### `onlineWriteBatchSize`

Limits the number of rows written per batch during materialization. Without this, all rows
for a feature view are written in a single batch — this can cause OOM for large feature views.

- Supported engines: **local**, **Spark**, **Ray**
- Minimum value: **1** (enforced by CRD validation)

```yaml
materialization:
  onlineWriteBatchSize: 10000    # 10 k rows per batch
```

### `extraConfig`

Passes additional `MaterializationConfig` settings inline. Boolean strings
(`"true"` / `"false"`) are coerced to native YAML booleans.

```yaml
materialization:
  extraConfig:
    pull_latest_features: "false"    # only materialize the latest value per entity
```

| Key | Type | Description |
|-----|------|-------------|
| `pull_latest_features` | bool string | When `"true"`, only the latest feature value per entity is materialized. Default is engine-dependent |

---

## Concurrent materialization

This topic applies whenever more than one materialize job can run against the same
project and online store (for example a CronJob that overlaps itself, or CronJob plus
CLI/CI).

### Two different concerns

| Concern | What “safe concurrent materialize” means | How Feast helps |
|---------|------------------------------------------|-----------------|
| **Registry correctness** | Metadata (feature definitions, materialization intervals) is not lost when many jobs update the registry | A [SQL registry](../../reference/registries/sql.md) is safer than a file/object-store registry for **concurrent writers of different objects** (separate rows). It does **not** make concurrent updates to the **same** feature view’s materialization intervals atomic. |
| **Online-key isolation** | Two writers for the **same** feature view do not race on the **same** entity keys in the online store | **Not** provided by the SQL registry. You must avoid overlapping writers for that FV (or accept last-write / event-timestamp dedup behavior). |

`SqlRegistry.apply_materialization()` loads the feature view, appends an interval, then
`_apply_object()` rewrites the serialized row **without** a row lock or compare-and-swap.
`update_materialization_intervals()` only copies DB intervals when the in-memory object
has an empty interval list — so two overlapping jobs on the **same** FV can each start
from the same snapshot and the later write can drop the earlier job’s interval. Prefer
SQL over file registries for multi-writer **across different FVs**, and still coordinate
writers for any **single** FV (registry metadata **and** online keys).

### What “online-key isolation” means

The online store keeps **one current value** per project + feature view + entity
(not one row per materialize job). Example for feature view `driver_stats` and
`driver_id=42`:

```text
Online key K = f(project, feature_view, entity)

Job A writes K ← features …
Job B writes K ← features …   # same key — no isolation between A and B
```

Different wall-clock end times on the CLI (even one second apart) do **not** create
separate online records. Both jobs upsert the same keys. Stores such as Redis may keep
the write with the newer **feature event timestamp** (unless `skip_dedup` is enabled);
otherwise the last writer wins.

Parallel materialize of **different** feature views (different keys) is the usual safe
pattern with a SQL registry. Parallel materialize of the **same** feature view into the
**same** online store is the risky pattern.

### When overlap happens

| Scenario | Result |
|----------|--------|
| CronJob schedule fires while a previous Job is still running | Overlap if `concurrencyPolicy: Allow` (the **default**) |
| CronJob + manual `feast materialize` / CI / notebook | Overlap — CronJob policy does not cover CLI |
| Job A runs 4h; job B starts 2h later for the same FV | Overlap; B’s `materialize-incremental` often starts from the last **completed** interval, so it may re-read a window A is still writing |
| A second scheduler or process materializes the same project / online store | Same online-key race if the same feature views are targeted |
| Two jobs materialize **different** FVs (`-v`) with SQL registry | Separate registry rows — usually fine; online keys usually do not collide |
| Two jobs materialize the **same** FV concurrently | Registry intervals can lose updates; online keys race |

### What to configure

1. **CronJob:** set `concurrencyPolicy: Forbid` explicitly (default is `Allow`). See
   [Guide 6 — concurrency policy](06-batch-and-jobs.md#concurrency-policy).
2. **One materialize owner** for a given project + online store (one CronJob, or one
   external scheduler).
3. **Scope jobs** with `-v <feature_view>` (or equivalent) when multiple teams share a
   registry so one job does not process every view.
4. **RBAC:** withhold `WRITE_ONLINE` from identities that should not materialize; map the
   materializer ServiceAccount appropriately ([permissions](../../getting-started/concepts/permission.md)).
5. **Optional:** route materialize through the feature server async API, which can return
   **409** when a feature view is already in `MATERIALIZING` state. Direct CLI paths do
   not get the same guarantee unless you add an external lock.

{% hint style="info" %}
**Do you need an extra distributed lock?** Usually **no** if the only writer is one
FeatureStore CronJob with `Forbid` and the schedule is longer than typical job duration.
Add a lock (or a single central scheduler) when CronJob **and** humans/CI can materialize
the same feature views, or when jobs routinely outlast the cron interval under `Allow`.
{% endhint %}

---

## Full example

```yaml
apiVersion: v1
kind: Secret
metadata:
  name: openlineage-secret
  namespace: feast
stringData:
  api_key: "<your-api-key>"
---
apiVersion: feast.dev/v1
kind: FeatureStore
metadata:
  name: feast-production
  namespace: feast
spec:
  feastProject: my_project
  materialization:
    onlineWriteBatchSize: 10000
  openlineage:
    enabled: true
    transportType: http
    transportUrl: "http://marquez.feast.svc.cluster.local:5000"
    transportEndpoint: "api/v1/lineage"
    apiKeySecretRef:
      name: openlineage-secret
    extraConfig:
      namespace: "my-feast-project"
      producer: "feast-operator"
      emit_on_apply: "true"
      emit_on_materialize: "true"
  services:
    onlineStore:
      server: {}
```

---

## See also

- [API reference — `OpenLineageConfig`](https://github.com/feast-dev/feast/blob/stable/infra/feast-operator/docs/api/markdown/ref.md#openlineageconfig)
- [API reference — `MaterializationConfig`](https://github.com/feast-dev/feast/blob/stable/infra/feast-operator/docs/api/markdown/ref.md#materializationconfig)
- [Sample: materialization + openlineage](https://github.com/feast-dev/feast/blob/stable/infra/feast-operator/config/samples/v1_featurestore_materialization_openlineage.yaml)
- [Feast SDK — OpenLineage](../../reference/openlineage.md)
- [Guide 6 — Batch Engine & Scheduled Jobs](06-batch-and-jobs.md) — CronJob schedule, `Forbid`, suspend
- [SQL registry](../../reference/registries/sql.md) — concurrent registry metadata updates
