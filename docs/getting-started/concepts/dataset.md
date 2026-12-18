# \[Alpha] Saved dataset

Feast datasets allow for conveniently saving dataframes that include both features and entities to be subsequently used for data analysis and model training. Data Quality Monitoring was the original motivation for creating the dataset concept.

Dataset's metadata is stored in the Feast registry and raw data (features, entities, additional input keys and timestamp) is stored in the [offline store](../components/offline-store.md).

Dataset can be created from:

1. Results of historical retrieval
2. \[planned] Logging request (including input for [on demand transformation](../../reference/beta-on-demand-feature-view.md)) and response during feature serving
3. \[planned] Logging features during writing to online store (from batch source or stream)

### Creating a saved dataset from historical retrieval

To create a saved dataset from historical features for later retrieval or analysis, a user needs to call `get_historical_features` method first and then pass the returned retrieval job to `create_saved_dataset` method. `create_saved_dataset` will trigger the provided retrieval job (by calling `.persist()` on it) to store the data using the specified `storage` behind the scenes. Storage type must be the same as the globally configured offline store (e.g it's impossible to persist data to a different offline source). `create_saved_dataset` will also create a `SavedDataset` object with all of the related metadata and will write this object to the registry.

```python
from feast import FeatureStore
from feast.infra.offline_stores.bigquery_source import SavedDatasetBigQueryStorage

store = FeatureStore()

historical_job = store.get_historical_features(
    features=["driver:avg_trip"],
    entity_df=...,
)

dataset = store.create_saved_dataset(
    from_=historical_job,
    name='my_training_dataset',
    storage=SavedDatasetBigQueryStorage(table='<gcp-project>.<gcp-dataset>.my_training_dataset'),
    tags={'author': 'oleksii'}
)

dataset.to_df()
```

`create_saved_dataset` also fills catalog metadata when unset: a stable `uuid`, `asset_type=feature_retrieval`, and best-effort `format` / `metadata_location` (and lakehouse hierarchy when storage carries Iceberg/Delta/Hudi/Lance `TableFormat`). Iceberg `catalog` + `namespace` map to SavedDataset `namespace` + `collection`.

For open-table assets (not feature-retrieval persist), call `fill_open_table_catalog_defaults()` before `apply_saved_dataset` so `asset_type` defaults to `table` instead of `feature_retrieval`. You can look datasets up by uuid or label, and filter lists by catalog fields:

```python
# Lakehouse table registration
dataset = SavedDataset(
    name="customers",
    features=[],
    join_keys=[],
    storage=storage,
)
dataset.fill_open_table_catalog_defaults()
store.registry.apply_saved_dataset(dataset, store.project)

dataset = store.get_saved_dataset('my_training_dataset')
dataset = store.get_saved_dataset_by_uuid(dataset.uuid)
store.list_saved_datasets(asset_type="table", format="iceberg")
store.list_saved_datasets_by_label("gold")
dataset.to_df()
```

***

Check out our [tutorial on validating historical features](../../tutorials/validating-historical-features.md) to see how this concept can be applied in a real-world use case.
