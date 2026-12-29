# Multi-Site Cross-Kubernetes Cluster Setup

## Table of Contents

* [Overview](#overview)
* [What Feast guarantees (and what it does not)](#what-feast-guarantees-and-what-it-does-not)
* [Recommended topology: active / standby](#recommended-topology-active--standby)
* [Components and shared data plane](#components-and-shared-data-plane)
* [Single-writer rules](#single-writer-rules)
* [Sample FeatureStore CRs](#sample-featurestore-crs)
* [Registry options across sites](#registry-options-across-sites)
* [Online store options](#online-store-options)
* [Offline store options](#offline-store-options)
* [Feast UI](#feast-ui)
* [Permissions and RBAC](#permissions-and-rbac)
* [Optional: distributed materialization lock](#optional-distributed-materialization-lock)
* [Failover runbook](#failover-runbook)
* [Common pitfalls](#common-pitfalls)
* [Related documentation](#related-documentation)

---

## Overview

This guide is for **one Feast project (or the same fixed set of projects) served from more than one Kubernetes cluster** — multi-site / DR / hot standby — where sites share project metadata and, typically, a **network-reachable shared data plane** for registry, online, and offline storage.

It builds on the single-cluster topologies in [Feast Production Deployment Topologies](./production-deployment-topologies.md) and the operator guides for [registry topology](./feast-operator/04-registry-topology.md), [persistence](./feast-operator/02-persistence.md), and [scheduled jobs](./feast-operator/06-batch-and-jobs.md).

{% hint style="info" %}
**Scope:** Challenges in this guide (single-writer apply/materialize, shared online races, cross-cluster `Forbid` limits) apply when clusters use the **same** `feastProject` and write into the **same** online store. **Different** `feastProject` values are separate namespaces in registry and online keys — independent projects on different clusters do **not** need this active/standby writer model for each other. (Each project still needs normal single-cluster concurrency hygiene; see [Concurrent materialization](./feast-operator/07-openlineage-and-materialization.md#concurrent-materialization).)
{% endhint %}

{% hint style="info" %}
**Prerequisites:** Feast Operator installed on each cluster; a shared, highly available **SQL-backed registry** reachable from every site; and network access from each cluster to the chosen online and offline backends. Familiarity with [Feast permissions](../getting-started/concepts/permission.md) is recommended for production.
{% endhint %}

### When to use

* Active / standby DR across regions or clusters for the **same** `feastProject`
* Hot standby online serving while keeping materialization on one site
* Same `feastProject` (or the same set of projects) available for serving on every site

### When not to use

* **Different projects per cluster** with no shared project identity — out of scope; no cross-cluster writer coordination is required between those projects
* Two clusters both running `feast apply` and `feast materialize` against the **same** project and **same** online store with no ownership or lock (use this guide’s single-writer controls instead)
* Relying on Kubernetes `CronJob` `concurrencyPolicy: Forbid` alone to coordinate **across** clusters (it only applies within one CronJob in one cluster)

---

## What Feast guarantees (and what it does not)

{% hint style="info" %}
**Concurrent materialization is not a multi-site-only topic.** The same registry-vs-online
distinction and CronJob/`Forbid` guidance apply on a **single** cluster whenever two writers
can overlap. Multi-site mainly adds a second CronJob that `Forbid` cannot see. Full detail:
[Concurrent materialization](./feast-operator/07-openlineage-and-materialization.md#concurrent-materialization).
{% endhint %}

| Concern | Multi-site implication |
|---|---|
| **SQL registry metadata** | Prefer a shared [SQL registry](../reference/registries/sql.md) over a file registry for concurrent writers. SQL isolates **different** feature-view rows; concurrent materialize of the **same** FV can still lose interval updates (read-modify-write without row lock). Coordinate same-FV writers. |
| **Online-key races (same FV)** | Still possible if **both** sites materialize the same feature view into the same online store — SQL does not isolate online keys. |
| **Cross-cluster leader election** | Feast does **not** elect a materialize/apply leader across clusters. Enforce single-writer with `cronJob.suspend`, RBAC, and/or an external lock. |
| **`concurrencyPolicy: Forbid`** | Only serializes **one** CronJob in **one** cluster. Default is `Allow` — set `Forbid` on the primary; suspend the standby. |

---

## Recommended topology: active / standby

```mermaid
graph TB
    subgraph DataPlane["Shared data plane (network-reachable, HA managed)"]
        RegistryDB["Registry metadata store<br/>(SQL DB — recommended)"]
        OnlineStore["Online store<br/>(e.g. Redis Cluster, DynamoDB, …)"]
        OfflineStore["Offline store<br/>(e.g. PostgreSQL, warehouse, object store + engine)"]
    end

    subgraph ClusterA["Cluster A (PRIMARY)"]
        FSA["FeatureStore CR<br/>same feastProject"]
        RegA["Registry server"]
        OnA["Online feature server"]
        UIA["Feast UI"]
        CronA["CronJob: ON"]
    end

    subgraph ClusterB["Cluster B (STANDBY)"]
        FSB["FeatureStore CR<br/>same feastProject"]
        RegB["Registry server"]
        OnB["Online feature server"]
        UIB["UI optional / off"]
        CronB["CronJob: OFF"]
    end

    RegA --> RegistryDB
    RegB --> RegistryDB
    OnA --> OnlineStore
    OnB --> OnlineStore
    CronA --> OfflineStore
    CronA --> OnlineStore
    CronA --> RegistryDB

    style DataPlane fill:#fafafa,stroke:#999,color:#000
    style ClusterA fill:#e8f5e9,stroke:#388e3c,color:#000
    style ClusterB fill:#fff3e0,stroke:#f57c00,color:#000
```

| Plane | Recommendation |
|---|---|
| **Control (apply + materialize)** | **Active / passive** — only the primary site runs scheduled `feast apply` / `feast materialize-incremental` |
| **Serving (online + registry read)** | **Active / active** allowed if both sites point at the **same** shared online store and SQL registry |
| **Registry metadata** | One highly available SQL database reachable from all sites over the network |
| **Feast UI** | Run on the primary site (or a single designated site) that can reach the shared registry |

This matches Feast’s recovery model: the [registry DB is critical](./production-deployment-topologies.md#reliability--disaster-recovery); the online store is reconstructible via rematerialization, but a **shared** online store keeps standby RTO low.

---

## Components and shared data plane

Multi-site Feast separates **stateless compute in each Kubernetes cluster** (Operator, FeatureStore services, CronJobs) from **stateful backends** that must be reachable from every site.

**Core (per cluster)**

| Component | Configuration | Notes |
|---|---|---|
| **Feast Operator** | Installed on each cluster | Manages FeatureStore CRs independently per site |
| **FeatureStore CR** | Same `feastProject` on primary and standby | Serving HA; writers only on primary |
| **Registry server** | Local SQL registry + server on each site | Pods are local; **persistence** is the shared SQL DB |
| **Online feature server** | Deployed on each site | Reads/writes the shared (or site-local) online store |
| **Offline feature server** | Optional on each site | Historical retrieval / materialization source access |
| **Materialization CronJob** | ON primary, OFF standby | See [Batch & Jobs](./feast-operator/06-batch-and-jobs.md) |

**Storage (shared across sites — choose any supported backend)**

| Component | Multi-site requirement | Examples / notes |
|---|---|---|
| **Registry** | Network-reachable **SQL** persistence from every cluster | PostgreSQL or MySQL (managed HA recommended). See [SQL registry](../reference/registries/sql.md) and [supported registries](../reference/registries/). File/S3 registries are unsuitable for concurrent multi-site writers. |
| **Online store** | Network-reachable from every online server that must serve the same features | Redis / Redis Cluster (example), DynamoDB, Bigtable, Cassandra, PostgreSQL, and others — see [supported online stores](../reference/online-stores/README.md). Prefer a managed multi-AZ or globally reachable endpoint for low RTO. |
| **Offline store** | Network-reachable from the primary materializer (and from any site that runs historical retrieval) | PostgreSQL (example), Snowflake, BigQuery, Redshift, Spark, DuckDB/`FileSource` on object storage (S3/GCS/MinIO), Athena, and others — see [supported offline stores](../reference/offline-stores/README.md). |
| **Compute engine** | Runs where materialization is owned (usually primary) | Local, Spark, Ray, Snowflake Engine, etc. — see [compute engines](../reference/compute-engine/) and [Scaling Feast](./scaling-feast.md). |

{% hint style="info" %}
**Network-based stores:** For multi-site DR, treat registry, online, and offline backends as **external network endpoints** (managed cloud services, peered VPC databases, or otherwise reachable from each cluster). Do not rely on in-cluster-only Services (for example a Redis `Service` that exists only in cluster A) unless you replicate that data plane into every site.
{% endhint %}

**Networking & security**

| Aspect | Recommendation |
|---|---|
| **Secrets** | Kubernetes Secrets + `${ENV_VAR}` substitution via `secretRef` / `envFrom` (same pattern as [production topologies](./production-deployment-topologies.md)) |
| **Auth** | Prefer `kubernetes` or `oidc` auth on Feast servers; avoid `noAuth` for multi-site production |
| **TLS** | Use TLS to remote registry, online, and offline endpoints where supported |

---

## Single-writer rules

These rules extend the single-cluster practices in
[Concurrent materialization](./feast-operator/07-openlineage-and-materialization.md#concurrent-materialization)
to two or more sites.

| Operation | Rule |
|---|---|
| **`feast apply`** | One owner only (GitOps / CI, or primary CronJob). Do not run apply from both clusters. |
| **`feast materialize` / `materialize-incremental`** | One owner per `feastProject` (and preferably per online store). Standby: `cronJob.suspend: true`. |
| **CronJob concurrency** | Set `concurrencyPolicy: Forbid` on the primary (default is `Allow`). Still only protects that CronJob. |
| **Same `feastProject` on both clusters** | Supported for HA serving. Problematic only if **both** sites write (apply or materialize) without coordination. |
| **Scoped materialize** | Prefer `-v <feature_view>` (or equivalent) so jobs do not process every view in a shared multi-team registry. |

{% hint style="success" %}
**Disable materialization on a site:** omit `spec.cronJob`, or set `spec.cronJob.suspend: true`. That stops the operator-managed schedule only. Users or CI can still run `feast materialize` unless blocked by Feast permissions and/or Kubernetes RBAC.
{% endhint %}

---

## Sample FeatureStore CRs

The samples below use **illustrative** backends common in production topologies:

* Registry: SQL (PostgreSQL)
* Online: Redis
* Offline: PostgreSQL

Swap `type` / secret payloads for any other supported store (for example DynamoDB online, Snowflake or BigQuery offline) as long as **both clusters** use the **same** shared endpoints for HA serving. See [persistence](./feast-operator/02-persistence.md) for Secret key formats.

Both clusters use the **same** `feastProject` and the **same** registry / online / offline connection secrets.

### Shared secrets (apply in both clusters)

```yaml
apiVersion: v1
kind: Secret
metadata:
  name: feast-store-creds
  namespace: feast
stringData:
  POSTGRES_USER: feast_app
  POSTGRES_PASSWORD: "CHANGE_ME"  # pragma: allowlist secret
  REDIS_PASSWORD: "CHANGE_ME"  # pragma: allowlist secret
---
apiVersion: v1
kind: Secret
metadata:
  name: feast-data-stores
  namespace: feast
stringData:
  # SQL registry — network endpoint reachable from every cluster
  sql: |
    path: postgresql+psycopg://${POSTGRES_USER}:${POSTGRES_PASSWORD}@feast-registry.example.com:5432/feast_registry?sslmode=require
    cache_ttl_seconds: 60
    sqlalchemy_config_kwargs:
      echo: false
      pool_pre_ping: true
  # Online store example (Redis). Use dynamodb / postgres / etc. keys for other types.
  redis: |
    redis_type: redis
    connection_string: "feast-online.example.com:6379,ssl=true,password=${REDIS_PASSWORD}"
    skip_dedup: false
  # Offline store example (PostgreSQL). Use snowflake.offline / bigquery / spark / etc. as needed.
  postgres: |
    host: feast-offline.example.com
    port: 5432
    database: feast_offline
    db_schema: public
    user: ${POSTGRES_USER}
    password: ${POSTGRES_PASSWORD}
    sslmode: require
```

### Cluster A — primary (materialize ON, UI ON)

```yaml
apiVersion: feast.dev/v1
kind: FeatureStore
metadata:
  name: banking
  namespace: feast
  labels:
    feast.ha/role: primary
spec:
  feastProject: banking
  feastProjectDir:
    git:
      url: https://github.com/example/banking-feature-store
      ref: main
      featureRepoPath: feature_repo

  materialization:
    onlineWriteBatchSize: 10000

  cronJob:
    schedule: "0 * * * *"
    suspend: false
    concurrencyPolicy: Forbid
    successfulJobsHistoryLimit: 3
    failedJobsHistoryLimit: 3
    containerConfigs:
      commands:
        - feast apply
        - feast materialize-incremental $(date -u +'%Y-%m-%dT%H:%M:%S')

  authz:
    kubernetes: {}   # prefer kubernetes or oidc in production; avoid noAuth for multi-site

  services:
    offlineStore:
      persistence:
        store:
          type: postgres   # example — see supported offline stores
          secretRef:
            name: feast-data-stores
      server:
        envFrom:
          - secretRef:
              name: feast-store-creds

    onlineStore:
      persistence:
        store:
          type: redis      # example — see supported online stores
          secretRef:
            name: feast-data-stores
      server:
        envFrom:
          - secretRef:
              name: feast-store-creds

    # Same SQL DB on both sites — do not feastRef the other cluster for DR
    registry:
      local:
        persistence:
          store:
            type: sql
            secretRef:
              name: feast-data-stores
        server:
          restAPI: true
          grpc: true
          envFrom:
            - secretRef:
                name: feast-store-creds

    ui: {}
```

### Cluster B — standby (materialize OFF)

```yaml
apiVersion: feast.dev/v1
kind: FeatureStore
metadata:
  name: banking
  namespace: feast
  labels:
    feast.ha/role: standby
spec:
  feastProject: banking
  feastProjectDir:
    git:
      url: https://github.com/example/banking-feature-store
      ref: main
      featureRepoPath: feature_repo

  materialization:
    onlineWriteBatchSize: 10000

  cronJob:
    schedule: "0 * * * *"
    suspend: true              # standby: enable only on failover
    concurrencyPolicy: Forbid
    containerConfigs:
      commands:
        - feast apply
        - feast materialize-incremental $(date -u +'%Y-%m-%dT%H:%M:%S')

  authz:
    kubernetes: {}

  services:
    offlineStore:
      persistence:
        store:
          type: postgres   # must match primary’s shared offline backend
          secretRef:
            name: feast-data-stores
      server:
        envFrom:
          - secretRef:
              name: feast-store-creds

    onlineStore:
      persistence:
        store:
          type: redis      # must match primary’s shared online backend for low RTO
          secretRef:
            name: feast-data-stores
      server:
        envFrom:
          - secretRef:
              name: feast-store-creds

    registry:
      local:
        persistence:
          store:
            type: sql
            secretRef:
              name: feast-data-stores
        server:
          restAPI: true
          grpc: true
          envFrom:
            - secretRef:
                name: feast-store-creds

    # Omit ui on standby, or leave disabled, so operators use the primary UI
```

{% hint style="info" %}
**CR `metadata.name`** may be identical on both clusters. What must stay consistent for HA serving is **`spec.feastProject`**, the shared SQL registry endpoint, and (for low RTO) the shared online store endpoint.
{% endhint %}

---

## Registry options across sites

| Approach | Multi-site fit | Notes |
|---|---|---|
| **Both sites `registry.local` → same network SQL DB** | **Recommended for DR** | Standby does not depend on the primary cluster’s registry pods. Use PostgreSQL or MySQL with HA. |
| **Standby `registry.remote` → primary registry Service** | Same-cluster / hub-spoke only | Couples DR to another cluster’s Service; unsuitable if the primary site is unavailable |
| **Remote registry hostname to a shared registry tier** | Possible | Hostname must resolve to a registry deployment that survives site failure (not an in-cluster Service only on the primary) |
| **File registry on object storage (S3/GCS/…)** | Avoid for multi-writer | Concurrent apply/materialize risk lost updates |

For hub-and-spoke **within one cluster** (many namespaces, one registry server), see [Registry topology](./feast-operator/04-registry-topology.md) and the [shared registry enterprise pattern](./production-deployment-topologies.md#architecture--shared-registry-cross-namespace). Multi-site DR should still back that hub with a shared SQL database and avoid pointing a DR cluster only at another cluster’s registry Service.

---

## Online store options

Any [supported online store](../reference/online-stores/README.md) can be used. For multi-site, the important choice is **shared vs per-site** topology—not the vendor.

| Pattern | Cross-team ingest isolation | Online feature reuse across teams | Multi-site HA |
|---|---|---|---|
| **Shared online store** (all projects; network endpoint) | Weaker — tune pools / schedule materialize | Natural (project-scoped keys) | Both clusters’ online servers use the same backend (for example Redis Cluster or DynamoDB) |
| **Per-team online store** | Strong — team A materialize cannot saturate team B serving | Call team A’s online server, or explicitly materialize published views into the consumer store | Replicate or rematerialize **each** team store on failover |
| **Per-site online store** (not shared) | N/A | Each site has its own copy | Higher RTO — rematerialize or replicate before standby can serve fresh features |

Both shared and per-team patterns are valid. Document which reuse path you expect (catalog + offline vs online). Isolation of online stores does **not** remove the need for a single materialize owner **per** store/project.

---

## Offline store options

Any [supported offline store](../reference/offline-stores/README.md) can back materialization and historical retrieval, including:

* **Database / warehouse:** PostgreSQL, Snowflake, BigQuery, Redshift, MSSQL, ClickHouse, …
* **Query engines over object storage:** Spark, Athena, Trino, Ray, DuckDB/`FileSource` on S3, GCS, or MinIO, …

Multi-site requirements:

* The **primary** materializer must reach the offline backend over the network (or mount shared storage both sites can use).
* Standby sites that only serve online features may omit heavy offline access until failover.
* Object-store paths (`s3://…`, `gs://…`) used with file/DuckDB/Spark sources must be reachable with credentials available on the materializing site.

{% hint style="info" %}
**S3 is not an offline store type by itself.** Use a file-capable engine (DuckDB, Dask, Spark, …) with a `FileSource` pointing at object storage, or land data in a warehouse/database offline store. See [File data sources](../reference/data-sources/file.md) and [offline stores](../reference/offline-stores/README.md).
{% endhint %}

---

## Feast UI

The Feast Operator can deploy the **upstream Feast UI** (`services.ui`) against a registry that has REST enabled.

Recommendations for multi-site:

* Run the UI on the **primary** site (or one designated site) that uses the shared SQL registry
* Ensure `registry.local.server.restAPI: true` on the site that serves the UI
* Avoid running conflicting admin workflows (duplicate apply UIs) on standby unless read-only usage is clear
* After failover, point operators at the standby UI (if enabled) or promote UI on the new primary

UI configuration reference: [Feast Operator — project provisioning / services](./feast-operator/01-project-provisioning.md) and [alpha Web UI](../reference/alpha-web-ui.md).

---

## Permissions and RBAC

Enable Feast authorization on servers (`kubernetes` or `oidc`). With `noAuth`, CronJobs and clients that can reach the stores are unrestricted by Feast policy.

Permission enforcement applies when requests go through Feast **servers**. Direct access to online/offline/registry backends with store credentials can bypass Feast RBAC — combine with Kubernetes RBAC and secret hygiene. See [Permission concepts](../getting-started/concepts/permission.md).

### Recommended role split

| Role | Actions | Purpose |
|---|---|---|
| Serving / data scientist | `READ_ONLINE`, `DESCRIBE` | Inference and exploration |
| Materializer (primary CronJob SA) | `WRITE_ONLINE` | Scheduled materialization |
| Schema admin (GitOps) | `CREATE`, `UPDATE`, `DELETE`, … | `feast apply` only from CI |

Example (register via `feast apply` on the primary). Bind each `Permission` to a
**module-level name** — `parse_repo()` only discovers objects reachable as module
attributes; bare `Permission(...)` calls are discarded and never applied:

```python
from feast import FeatureView, Entity, FeatureService
from feast.permissions.permission import Permission
from feast.permissions.policy import RoleBasedPolicy
from feast.permissions.action import AuthzedAction

serving_read = Permission(
    name="serving-read",
    types=[FeatureView, FeatureService, Entity],
    policy=RoleBasedPolicy(roles=["serving", "data-scientist"]),
    actions=[AuthzedAction.READ_ONLINE, AuthzedAction.DESCRIBE],
)

materializer_write = Permission(
    name="materializer-write",
    types=[FeatureView],
    policy=RoleBasedPolicy(roles=["feature-platform"]),
    actions=[AuthzedAction.WRITE_ONLINE],
)

schema_admin = Permission(
    name="schema-admin",
    types=[FeatureView, Entity],
    policy=RoleBasedPolicy(roles=["feature-admin"]),
    actions=[
        AuthzedAction.CREATE,
        AuthzedAction.UPDATE,
        AuthzedAction.DELETE,
        AuthzedAction.DESCRIBE,
    ],
)
```

{% hint style="warning" %}
**CronJobs and `WRITE_ONLINE`:** Withholding `WRITE_ONLINE` from human roles does **not** stop materialization CronJobs unless the CronJob’s Feast identity also lacks `WRITE_ONLINE` under enforced server auth. Map the primary CronJob ServiceAccount to `feature-platform` (or equivalent). On standby, keep `cronJob.suspend: true` even if the SA could write.
{% endhint %}

Once **any** permissions exist in the registry, unmatched resource/action pairs are
**denied** (`FeastPermissionError`) — cover every production object and action you need
explicitly. Only a registry with **no** permissions at all grants authenticated users
full access (unconfigured auth).

---

## Optional: distributed materialization lock

Most multi-site deployments only need **primary CronJob + `Forbid` + standby `suspend`**.
Add a lock when writers can still overlap (CI, notebooks, or both sites unsuspended). The
same guidance applies on a single cluster when CronJob is not the sole writer — see
[Concurrent materialization](./feast-operator/07-openlineage-and-materialization.md#concurrent-materialization).

The lock must live in a store **reachable from every writer site**, for example:

* **Redis** (if already used as the online store or a shared cache): `SET feast:mat:lock:<project> <owner> NX EX <ttl>` with TTL greater than the longest materialize job
* **SQL** (registry or dedicated DB): advisory locks such as PostgreSQL `pg_advisory_lock` keyed by project name
* **Central scheduler:** one Airflow / Tekton / external Cron that materializes; disable CronJobs on both clusters

Kubernetes `Lease` objects are **per-cluster** and do not coordinate across sites unless you build a shared control plane.

---

## Failover runbook

1. Confirm primary site failure (or planned drain).
2. Shift serving traffic to cluster B online / registry endpoints (DNS, Gateway, or load balancer).
3. If shared online store is healthy, serving can resume without rematerialization.
4. On cluster B: set `cronJob.suspend: false` (and ensure cluster A remains suspended if it recovers partially).
5. Optionally enable Feast UI on B if operators need it.
6. If online store was **per-site** and not replicated, run materialization on B before declaring full readiness (RTO ≈ materialize duration).
7. After primary recovery: re-establish single writer (usually return materialize ownership to A; suspend B again).

---

## Common pitfalls

| Pitfall | Why it hurts | Mitigation |
|---|---|---|
| Both clusters `suspend: false` | Overlapping materialize / apply | Active CronJob on one site only |
| `registry.remote` from DR site to primary Service | DR site dies with primary | Both sites `registry.local` → same network SQL DB |
| In-cluster-only Redis/DB Service on primary | Standby cannot reach the data plane | Use managed / peered network endpoints (or replicate per site) |
| File registry for multi-site writes | Lost metadata updates | SQL registry |
| Assuming different materialize end timestamps isolate runs | Same online keys are upserted | Serialize jobs; scoped `-v` |
| `concurrencyPolicy: Forbid` as cross-cluster lock | Only one CronJob in one cluster | Suspend + optional distributed lock |
| `noAuth: true` in multi-site prod | Anyone with network/creds can write | Kubernetes or OIDC auth + Permissions |
| Unscoped materialize in a multi-project registry | Extra load / cross-view writes | `-v` / `-s`; one `feastProject` per team |

---

## Related documentation

* [Feast Production Deployment Topologies](./production-deployment-topologies.md) — single-cluster Minimal / Standard / Enterprise patterns and DR priority
* [Persistence (Operator)](./feast-operator/02-persistence.md) — Secret formats for registry, online, and offline stores
* [Registry topology (Operator)](./feast-operator/04-registry-topology.md) — local vs remote registry
* [Batch & Jobs (Operator)](./feast-operator/06-batch-and-jobs.md) — CronJob suspend, concurrencyPolicy, materialize commands
* [OpenLineage & Materialization](./feast-operator/07-openlineage-and-materialization.md) — batch size and **[concurrent materialization](./feast-operator/07-openlineage-and-materialization.md#concurrent-materialization)** (single- and multi-cluster)
* [Supported online stores](../reference/online-stores/README.md) — Redis, DynamoDB, and all other online backends
* [Supported offline stores](../reference/offline-stores/README.md) — PostgreSQL, warehouses, Spark, DuckDB/file, and more
* [SQL registry](../reference/registries/sql.md) — concurrent registry writers
* [Permission concepts](../getting-started/concepts/permission.md) — `WRITE_ONLINE`, CRUD, and enforcement boundaries
* [Security (Operator)](./feast-operator/05-security.md) — Kubernetes / OIDC auth on FeatureStore CRs
* [Scaling Feast](./scaling-feast.md) — materialization engines at scale
