# Hugging Face data source

{% hint style="warning" %}
This contrib data source is in alpha development and may change.
{% endhint %}

`HuggingFaceSource` points at a dataset repository, configuration, split, and
revision. Feast loads the selected split with `datasets.load_dataset()`. The
loaded split must contain the entity columns, feature columns, and event
timestamp column expected by the Feast feature view.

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

For authentication, configure the Hugging Face Hub token in the runtime
environment. Set `dataset_cache_dir` in `feature_store.yaml` to control the
Datasets cache location. See the
[Hugging Face offline store](../offline-stores/huggingface.md) for setup details.
