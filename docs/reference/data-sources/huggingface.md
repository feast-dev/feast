# Hugging Face data source

{% hint style="warning" %}
This contrib data source is in alpha development and may change.
{% endhint %}

`HuggingFaceSource` points at a Parquet split in a Hugging Face dataset
repository. Feast uses the repository id, dataset configuration, split, and
revision to form an `hf://datasets/...` path read by Dask. The data model is a
tabular Parquet dataset containing the entity columns, feature columns, and
event timestamp column expected by the Feast feature view.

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

Supported paths follow `data/<split>-*.parquet` for the `default` config and
`data/<config>/<split>-*.parquet` for named configurations. Dataset builders
that do not expose files in this layout are not supported. For authentication,
configure the Hugging Face Hub token in the runtime environment. See the
[Hugging Face offline store](../offline-stores/huggingface.md) for setup details.
