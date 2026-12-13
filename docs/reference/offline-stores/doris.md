# Apache Doris (contrib)

The Python SDK can read tables and SQL queries from [Apache Doris](https://doris.apache.org/docs/4.x/connection-integration/mysql-proto/) using [ConnectorX](https://sfu-db.github.io/connector-x/databases/mysql.html). Doris runs the joins and window functions. ConnectorX reads the results into Arrow through the frontend's MySQL text protocol.

## Configuration

Install the optional dependency with `pip install 'feast[doris]'`. Set `DORIS_PASSWORD` in the environment and configure a user with read access in `feature_store.yaml`.

```yaml
project: recommendations
registry: data/registry.db
provider: local
offline_store:
  type: doris
  host: doris-fe.example.org
  port: 9030
  database: training
  user: feast_reader
  password: "${DORIS_PASSWORD}"
online_store:
  type: sqlite
  path: data/online.db
```

The port defaults to 9030. Use UTC for Doris event and creation times. Feast converts timezone-aware input bounds to UTC.

## Compatibility

The integration tests passed with Apache Doris 4.1.3 and ConnectorX 0.4.6 on Python 3.11 and 3.13. The `doris` extra requires `connectorx>=0.4.6,<0.5`. In testing, ConnectorX 0.4.4 returned `True` for a Doris `TINYINT` value of `42`.

Feast reads integers, strings, decimals and timestamps through Arrow. It converts a Doris `DATE` to a timestamp at midnight. To preserve SQL aliases during schema discovery and retrieval, Feast disables server-side prepared statements for each generated query. This leaves the server defaults unchanged.

The store does not expose TLS settings. Use a trusted connection to the Doris frontend.

## Define a source

```python
from datetime import timedelta

from feast import Entity, FeatureView, Field, ValueType
from feast.infra.offline_stores.contrib.doris_offline_store.doris_source import DorisSource
from feast.types import Int64

customer = Entity(name="customer", join_keys=["customer_id"], value_type=ValueType.INT64)
purchases = DorisSource(
    table="customer_purchases",
    timestamp_field="event_time",
    created_timestamp_column="created_at",
)
purchase_stats = FeatureView(
    name="purchase_stats",
    entities=[customer],
    ttl=timedelta(days=7),
    schema=[Field(name="order_count", dtype=Int64)],
    source=purchases,
)
```

For a query source, replace `table` with a unique `name` and a `query` containing a trusted SELECT statement. Include the join keys, timestamps and feature columns in the result.

## Retrieve features

After running `feast apply`, pass a Doris SQL query or a pandas DataFrame to Feast.

```python
from feast import FeatureStore

store = FeatureStore(repo_path=".")
job = store.get_historical_features(
    entity_df="SELECT customer_id, prediction_time AS event_timestamp FROM training_examples",
    features=["purchase_stats:order_count"],
    filter_by_created_timestamp=True,
)
training_df = job.to_df()
```

For each entity row, Doris selects the most recent event within the feature view's TTL at or before the prediction time. Creation time breaks ties. With `filter_by_created_timestamp=True`, the creation time must also be at or before the prediction time.

For date-range retrieval, omit `entity_df` and pass `start_date` and `end_date`. Feast uses the distinct keys and event times in that interval. The requested views must share the same join keys in this mode.

For small DataFrames, Feast embeds keys and timestamps in SQL and restores the remaining columns locally. Use a SQL query for large entity sets to avoid statement size limits. Query text and database logs can contain entity values. The result must fit in client memory.

## Functionality matrix

The Doris offline store is read-only. You can materialize features from Doris into an online store.

| Offline store operation | Supported |
| --- | --- |
| `get_historical_features` for point-in-time joins | Yes |
| `pull_latest_from_table_or_query` for materialization | Yes |
| `pull_all_from_table_or_query` for range reads | Yes |
| `offline_write_batch` | No |
| `write_logged_features` | No |

| `DorisRetrievalJob` operation | Supported |
| --- | --- |
| Export to a pandas DataFrame with `to_df()` | Yes |
| Export to an Arrow table with `to_arrow()` | Yes |
| Export to Arrow batches | No |
| Inspect the generated SQL with `to_sql()` | Yes |
| Export to a data lake or warehouse | No |
| Export to a Spark DataFrame | No |
| Run Python on-demand transforms locally | Yes |
| Run Python on-demand transforms remotely | No |
| Persist results in the offline store | No |
| Preview the query plan | No |
| Read partitioned data through Feast | No |

See the [offline store comparison](overview.md#functionality-matrix) for other backends.
