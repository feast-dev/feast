# Qdrant online store

## Description

[Qdrant](http://qdrant.tech) is a vector similarity search engine. It provides a production-ready service with a convenient API to store, search, and manage vectors with additional payload and extended filtering support. It makes it useful for all sorts of neural network or semantic-based matching, faceted search, and other applications.

## Getting started

In order to use this online store, you'll need to run `pip install 'feast[qdrant]'`.

## Example

{% code title="feature_store.yaml" %}

```yaml
project: my_feature_repo
registry: data/registry.db
provider: local
online_store:
    type: qdrant
    host: localhost
    port: 6333
    write_batch_size: 100
```

{% endcode %}

The full set of configuration options is available in [QdrantOnlineStoreConfig](https://rtd.feast.dev/en/master/#feast.infra.online_stores.qdrant_online_store.QdrantOnlineStoreConfig).

## Functionality Matrix

|                                                           | Qdrant   |
| :-------------------------------------------------------- | :------- |
| write feature values to the online store                  | yes      |
| read feature values from the online store                 | yes      |
| update infrastructure (e.g. tables) in the online store   | yes      |
| teardown infrastructure (e.g. tables) in the online store | yes      |
| generate a plan of infrastructure changes                 | no       |
| support for on-demand transforms                          | yes      |
| readable by Python SDK                                    | yes      |
| readable by Java                                          | no       |
| readable by Go                                            | no       |
| support for entityless feature views                      | yes      |
| support for concurrent writing to the same key            | no       |
| support for ttl (time to live) at retrieval               | no       |
| support for deleting expired data                         | no       |
| collocated by feature view                                | yes      |
| collocated by feature service                             | no       |
| collocated by entity key                                  | no       |
| retrieve_online_documents_v2 (vector search)              | yes      |
| hybrid text search (`query_string`)                       | yes (opt-in) |
| metadata filtering (`filters`)                            | yes      |

To compare this set of functionality against other online stores, please see the full [functionality matrix](overview.md#functionality-matrix).

## Collection names

Feast keeps each feature view in a collection named `{project}_{feature_view}`, so projects that share a Qdrant server do not share data.

Earlier versions of Feast named the collection after the feature view alone. After upgrading, run `feast apply` to create the new collections, then materialize again. Data that was pushed or written directly to the online store has to be written again. Feast does not read or delete the old collections, and `feast teardown` only removes the new ones. Once every project that used an old collection has moved over, delete it in Qdrant.

## Vector search with retrieve_online_documents_v2

Qdrant stores one point per feature. `retrieve_online_documents_v2` runs dense vector search on the embedding feature, then joins sibling feature points by `entity_key` so the response includes every requested feature in a single `Dict[str, ValueProto]`.

Each point's ID comes from its entity key and feature name, so a new write of a feature replaces the point that held its old value. When one write holds several rows for an entity, Feast keeps the row with the latest event timestamp. Earlier versions of Feast gave each write new point IDs, so their collections can hold old values. To remove them, run `feast teardown` and `feast apply`, then materialize again.

{% code title="python" %}

```python
from feast import FeatureStore

store = FeatureStore(repo_path="feature_store.yaml")

results = store.retrieve_online_documents_v2(
    features=["documents:embedding", "documents:text_field"],
    query=[0.1, 0.2, 0.3],  # embedding vector
    top_k=5,
)
```

{% endcode %}

## Opt-in hybrid search

Hybrid keyword + vector search is **disabled by default**. Enable it in `feature_store.yaml`, recreate the collection (`feast teardown` + `feast apply`), and install `fastembed` so the Qdrant client can encode sparse vectors at upload time (via `models.Document`):

{% code title="feature_store.yaml" %}

```yaml
online_store:
    type: qdrant
    host: localhost
    port: 6333
    vector_enabled: true
    text_search_enabled: true
    sparse_vector_name: sparse
    sparse_embedding_model: Qdrant/bm25
    text_feature: text_field  # optional; defaults to first STRING feature
```

{% endcode %}

{% code title="python" %}

```python
results = store.retrieve_online_documents_v2(
    features=["documents:embedding", "documents:text_field"],
    query=[0.1, 0.2, 0.3],
    query_string="searchable keywords",
    top_k=5,
)
```

{% endcode %}

Hybrid queries use Qdrant's Query API with reciprocal rank fusion (RRF) over dense and sparse vectors.

## Metadata filtering

Pass `filters` to `retrieve_online_documents_v2` to return only the documents whose features match. A filter key is the name of a feature or a join key in the feature view schema. Filters apply to dense, text, and hybrid search.

{% code title="python" %}

```python
from feast.filter_models import ComparisonFilter, CompoundFilter

results = store.retrieve_online_documents_v2(
    features=["documents:embedding", "documents:text_field"],
    query=[0.1, 0.2, 0.3],
    top_k=5,
    filters=CompoundFilter(
        type="and",
        filters=[
            ComparisonFilter(type="eq", key="category", value="news"),
            ComparisonFilter(type="gte", key="year", value=2024),
        ],
    ),
)
```

{% endcode %}

Feast writes each entity's join key and feature values to the `features` payload of the points that hold a dense or sparse vector. Feast translates filters to [Qdrant filtering conditions](https://qdrant.tech/documentation/concepts/filtering/). You can filter on these types:

| Feature type | Filter value | Operators |
| :-- | :-- | :-- |
| `String`, `Uuid`, `TimeUuid` | `str`, or `uuid.UUID` for UUIDs | `eq`, `ne`, `in`, `nin` |
| `Int32`, `Int64` | `int` | all |
| `UnixTimestamp` | `datetime` or Unix seconds as `int` | all |
| `Float32`, `Float64` | `int` or `float` | all |
| `Bool` | `bool` | `eq`, `ne`, `in`, `nin` |
| An `Array` or `Set` of one of these types | a value of the element type | the operators of the element type |

A filter on an `Array` or `Set` feature matches when any element matches. A naive `datetime` is read as UTC. Feast compares a `Float32` filter value at `Float32` precision, so `eq` matches the value that was written. A filter value of another type raises `ValueError`, and so does a key that is not in the schema. A join key needs a field in the schema for its type. `ne` and `nin` also match documents that have no value for the key.

Feast adds the filter payload when it writes features. A write that changes only some features of an entity also updates the filter payload on that entity's vector points. Materialize again to filter data that was written by an earlier version of Feast.

Set `payload_indexes` to the features and join keys you filter on most. At `feast apply`, Feast creates a [payload index](https://qdrant.tech/documentation/concepts/indexing/#payload-index) for each one in every feature view that has it, with the index type that matches the field type. A payload index keeps filtered search fast on large collections.

{% code title="feature_store.yaml" %}

```yaml
online_store:
    type: qdrant
    host: localhost
    port: 6333
    payload_indexes: [category, year]
```

{% endcode %}

## Retrieving online document vectors (v1)

The Qdrant online store supports retrieving document vectors for a given list of entity keys. The document vectors are returned as a dictionary where the key is the entity key and the value is the document vector. The document vector is a dense vector of floats.

{% code title="python" %}

```python
from feast import FeatureStore

feature_store = FeatureStore(repo_path="feature_store.yaml")

query_vector = [1.0, 2.0, 3.0, 4.0, 5.0]
top_k = 5

# Retrieve the top k closest features to the query vector
# Since Qdrant supports multiple vectors per entry,
# the vector to use can be specified in the repo config.
# Reference: https://qdrant.tech/documentation/concepts/vectors/#named-vectors
feature_values = feature_store.retrieve_online_documents(
    features=["my_feature"],
    query=query_vector,
    top_k=top_k
)
```

{% endcode %}

These APIs are subject to change in future versions of Feast to improve performance and usability.
