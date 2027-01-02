# Google Cloud Platform

## Description

A typical GCP setup uses the **BigQuery** offline store and the **Datastore** online store.

`provider: gcp` doesn't select these stores. Configure them explicitly, otherwise Feast uses the file offline store and the SQLite online store.

## Getting started
In order to use this offline store, you'll need to run `pip install 'feast[gcp]'`. You can get started by then running `feast init -t gcp`.

## Example

{% code title="feature_store.yaml" %}
```yaml
project: my_feature_repo
registry: gs://my-bucket/data/registry.db
provider: gcp
offline_store:
  type: bigquery
online_store:
  type: datastore
```
{% endcode %}

## **Permissions**

| **Command**                 | Component               | Permissions                                                                                                                                                                                                                    | Recommended Role          |
| --------------------------- | ----------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------- |
| **Apply**                   | BigQuery (source)       | <p>bigquery.jobs.create</p><p>bigquery.readsessions.create</p><p>bigquery.readsessions.getData</p>                                                                                                                             | roles/bigquery.user       |
| **Apply**                   | Datastore (destination) | <p>datastore.entities.allocateIds</p><p>datastore.entities.create</p><p>datastore.entities.delete</p><p>datastore.entities.get</p><p>datastore.entities.list</p><p>datastore.entities.update</p>                               | roles/datastore.owner     |
| **Materialize**             | BigQuery (source)       | bigquery.jobs.create                                                                                                                                                                                                           | roles/bigquery.user       |
| **Materialize**             | Datastore (destination) | <p>datastore.entities.allocateIds</p><p>datastore.entities.create</p><p>datastore.entities.delete</p><p>datastore.entities.get</p><p>datastore.entities.list</p><p>datastore.entities.update</p><p>datastore.databases.get</p> | roles/datastore.owner     |
| **Get Online Features**     | Datastore               | datastore.entities.get                                                                                                                                                                                                         | roles/datastore.user      |
| **Get Historical Features** | BigQuery (source)       | <p>bigquery.datasets.get</p><p>bigquery.tables.get</p><p>bigquery.tables.create</p><p>bigquery.tables.updateData</p><p>bigquery.tables.update</p><p>bigquery.tables.delete</p><p>bigquery.tables.getData</p>                   | roles/bigquery.dataEditor |
