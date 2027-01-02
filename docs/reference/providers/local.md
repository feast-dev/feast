# Local

## Description

This is the default. Without further configuration, Feast uses the file offline store and the SQLite online store. Any other store can be configured with it.

## Example

{% code title="feature_store.yaml" %}
```yaml
project: my_feature_repo
registry: data/registry.db
provider: local
```
{% endcode %}
