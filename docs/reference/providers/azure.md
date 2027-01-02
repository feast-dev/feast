# Azure (contrib)

## Description

A typical Azure setup uses the **MsSql** offline store and the **Redis** online store.

`provider: azure` doesn't select these stores. Configure them explicitly, otherwise Feast uses the file offline store and the SQLite online store.

## Disclaimer

The MsSql offline store does not achieve full test coverage.
Please do not assume complete stability.

## Getting started
In order to use this offline store, you'll need to run `pip install 'feast[azure]'`. You can get started by then following this [tutorial](https://github.com/feast-dev/feast/blob/master/docs/tutorials/azure/README.md).

## Example

{% code title="feature_store.yaml" %}
```yaml
registry:
  registry_store_type: AzureRegistryStore
  path: ${REGISTRY_PATH} # Environment Variable
project: production
provider: azure
online_store:
    type: redis
    connection_string: ${REDIS_CONN} # Environment Variable
```
{% endcode %}