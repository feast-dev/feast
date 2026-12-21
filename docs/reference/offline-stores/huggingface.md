# Hugging Face offline store

{% hint style="warning" %}
This contrib offline store is in alpha development and may change.
{% endhint %}

The Hugging Face offline store loads dataset repositories, configurations, and
splits through `datasets.load_dataset()`. It supports Feast historical
retrieval and latest-value materialization. Datasets are loaded into pandas for
local execution, so this contrib implementation is intended for local and
moderate-sized data.

## Configuration

```yaml
project: hf_feature_store
provider: local
offline_store:
  type: feast.infra.offline_stores.contrib.huggingface_offline_store.huggingface.HuggingFaceOfflineStore
  dataset_cache_dir: /tmp/hf_datasets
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
Hugging Face token configured in the runtime environment for private and gated
datasets.

Install Feast with the `hf_datasets` extra (`feast[hf_datasets]`) to install
Hugging Face Datasets and Hub support.

The dataset configuration and split must contain tabular columns suitable for
Feast entities, features, and timestamps. Hub authentication uses the standard
Hugging Face token configured in the runtime environment.
