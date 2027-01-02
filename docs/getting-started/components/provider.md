# Provider

A provider runs Feast operations by calling the components configured in `feature_store.yaml`: the offline store, the online store and the compute engine. You don't need to choose one. Configure the components directly and leave `provider` out:

{% code title="feature_store.yaml" %}
```yaml
project: my_feature_repo
registry: s3://my-bucket/registry.db
online_store:
  type: dynamodb
  region: us-west-2
offline_store:
  type: redshift
  region: us-west-2
  # ...
```
{% endcode %}

The built-in provider names, such as `local`, `gcp`, `aws` and `azure`, all select the same provider. They don't choose or restrict the stores. If you leave out a store, Feast uses the file (Dask) offline store and the SQLite online store with every provider name.

[Custom providers](../../how-to-guides/customizing-feast/creating-a-custom-provider.md) are deprecated. Use a custom [offline store](../../how-to-guides/customizing-feast/adding-a-new-offline-store.md), [online store](../../how-to-guides/customizing-feast/adding-support-for-a-new-online-store.md), [compute engine](../../how-to-guides/customizing-feast/creating-a-custom-compute-engine.md) or data source instead.
