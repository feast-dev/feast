# Hugging Face offline store

{% hint style="warning" %}
This contrib offline store is in alpha development and may change.
{% endhint %}

The Hugging Face offline store uses Feast's Dask offline store to read Parquet
files from public, private, or gated dataset repositories on the Hugging Face
Hub. It supports Feast historical retrieval and latest-value materialization.

This integration targets Parquet files following the Hub dataset layout
`data/<split>-*.parquet` for the `default` config, or
`data/<config>/<split>-*.parquet` for another config. It does not invoke
`datasets.load_dataset()` and does not support dataset builders whose data is
not available as Parquet files at those paths.

## Configuration

```yaml
project: hf_feature_store
provider: local
offline_store:
  type: feast.infra.offline_stores.contrib.huggingface_offline_store.huggingface.HuggingFaceOfflineStore
```

Define a source with the dataset repository, config, split, revision, and
timestamp column:

```python
from feast.infra.offline_stores.contrib.huggingface_offline_store import HuggingFaceSource

source = HuggingFaceSource(
    path="organization/dataset-name",
    config="default",
    split="train",
    revision="main",
    timestamp_field="event_timestamp",
)
```

The revision can be a branch, tag, or commit hash. Hub access uses the standard
Hugging Face authentication available to Dask's `hf://` filesystem. Configure
the Hub token in the runtime environment for private and gated data.

Install Feast with the `huggingface` extra (`feast[huggingface]`) to enable
`hf://` filesystem access.

See [Dask offline store](dask.md) for execution and functionality details.
