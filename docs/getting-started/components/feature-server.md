# Feature Server

The Feature Server is a core architectural component in Feast, designed to provide low-latency feature retrieval and updates for machine learning applications.

It is a REST API server built using [FastAPI](https://fastapi.tiangolo.com/) and exposes a limited set of endpoints to serve features, push data, and support materialization operations. The server is scalable, flexible, and designed to work seamlessly with various deployment environments, including local setups and cloud-based systems.

## Motivation

In machine learning workflows, real-time access to feature values is critical for enabling low-latency predictions. The Feature Server simplifies this requirement by:

1. **Serving Features:** Allowing clients to retrieve feature values for specific entities in real-time, reducing the complexity of direct interactions with the online store.
2. **Data Integration:** Providing endpoints to push feature data directly into the online or offline store, ensuring data freshness and consistency.
3. **Scalability:** Supporting horizontal scaling to handle high request volumes efficiently.
4. **Standardized API:** Exposing HTTP/JSON endpoints that integrate seamlessly with various programming languages and ML pipelines.
5. **Secure Communication:** Supporting TLS (SSL) for secure data transmission in production environments.

## Architecture

The Feature Server operates as a stateless service backed by two key components:

- **[Online Store](./online-store.md):** The primary data store used for low-latency feature retrieval.
- **[Registry](./registry.md):** The metadata store that defines feature sets, feature views, and their relationships to entities.

## Key Features

1. **RESTful API:** Provides standardized endpoints for feature retrieval and data pushing.
2. **CLI Integration:** Easily managed through the Feast CLI with commands like `feast serve`.
3. **Flexible Deployment:** Can be deployed locally, via Docker, or on Kubernetes using Helm charts.
4. **Scalability:** Designed for distributed deployments to handle large-scale workloads.
5. **TLS Support:** Ensures secure communication in production setups.

## Endpoints Overview

| Endpoint                     | Description                                                             |
|------------------------------|-------------------------------------------------------------------------|
| `/get-online-features`       | Retrieves feature values for specified entities and feature references. |
| `/push`                      | Pushes feature data to the online and/or offline store.                 |
| `/materialize`               | Materializes features within a specific time range to the online store. |
| `/materialize-incremental`   | Incrementally materializes features up to the current timestamp.        |
| `/search` | Vector similarity search for RAG (Alpha endpoint) |
| `/v1/vector_stores/{id}/search` | OpenAI-compatible vector search with server-side embedding |
| `/retrieve-online-documents` | **Deprecated.** Use `/search` instead. |
| `/docs`                      | API Contract for available endpoints                                    |

## Observability

The Feature Server exposes Prometheus-compatible metrics on port `8000` (opt-in via `feast serve --metrics` or `metrics.enabled: true` in `feature_store.yaml`).  Metrics cover request latency, online/offline retrieval counts, materialization, feature freshness, and more.

To prevent unbounded label cardinality from raw feature counts, you can configure bin boundaries for the `feature_count` and `feature_view_count` Prometheus labels:

```yaml
feature_server:
  type: local
  metrics:
    enabled: true
    feature_count_bins: [10, 50, 200]      # '1-10','11-50','51-200','201+'
    feature_view_count_bins: [5, 10, 20]   # '1-5','6-10','11-20','21+'
```

See the [Python feature server reference](../../reference/feature-servers/python-feature-server.md#prometheus-metrics) for the full list of metrics, per-category toggles, audit logging, and multi-worker support.

