"""Integration tests for metadata filters in PostgreSQL vector and keyword search.

Run with: pytest --integration sdk/python/tests/integration/online_store/test_postgres_search_filters.py
"""

from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Union

import psycopg
import pytest
from testcontainers.postgres import PostgresContainer

from feast import Entity, FeatureView
from feast.field import Field
from feast.filter_models import ComparisonFilter, CompoundFilter
from feast.infra.online_stores.postgres_online_store.postgres import (
    PostgreSQLOnlineStore,
    PostgreSQLOnlineStoreConfig,
)
from feast.protos.feast.types.EntityKey_pb2 import EntityKey as EntityKeyProto
from feast.protos.feast.types.Value_pb2 import FloatList
from feast.protos.feast.types.Value_pb2 import Value as ValueProto
from feast.repo_config import RegistryConfig, RepoConfig
from feast.types import Array, Float32, Int64, String
from feast.value_type import ValueType

pytestmark = pytest.mark.integration

NOW = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
FEATURES = ["embedding", "text", "category", "stock"]

ITEM = Entity(name="item", join_keys=["item_id"], value_type=ValueType.INT64)
VIEW = FeatureView(
    name="items",
    entities=[ITEM],
    ttl=timedelta(days=1),
    schema=[
        Field(name="item_id", dtype=Int64),
        Field(
            name="embedding", dtype=Array(Float32), vector_index=True, vector_length=2
        ),
        Field(name="text", dtype=String),
        Field(name="category", dtype=String),
        Field(name="stock", dtype=Int64),
    ],
)

# The higher the item id, the further it is from the query and the worse its text
# ranks. The five snacks come first, so they fill any top_k of up to 5.
N_SNACKS = 5
N_ITEMS = 8
SEARCHES = {
    "vector": {"embedding": [0.0, 0.0]},
    "keyword": {"query_string": "coffee"},
    "hybrid": {"embedding": [0.0, 0.0], "query_string": "coffee"},
}
DRINKS = ComparisonFilter(type="eq", key="category", value="drink")


@pytest.fixture(scope="module")
def config():
    with PostgresContainer(
        "pgvector/pgvector:pg16",
        username="root",
        password="test",  # pragma: allowlist secret
        dbname="test",
    ) as postgres:
        host = postgres.get_container_host_ip()
        port = int(postgres.get_exposed_port(5432))
        with psycopg.connect(
            f"postgresql://root:test@{host}:{port}/test",  # pragma: allowlist secret
            autocommit=True,
        ) as conn:
            conn.execute("CREATE EXTENSION IF NOT EXISTS vector")
        config = RepoConfig(
            project="test_filters",
            provider="local",
            registry=RegistryConfig(path="registry.db"),
            online_store=PostgreSQLOnlineStoreConfig(
                host=host,
                port=port,
                user="root",
                password="test",  # pragma: allowlist secret
                database="test",
                sslmode="disable",
                vector_enabled=True,
                enable_openai_compatible_store=True,
            ),
            entity_key_serialization_version=3,
        )
        store = PostgreSQLOnlineStore()
        store.update(config, [], [VIEW], [], [ITEM], partial=False)
        store.online_write_batch(
            config, VIEW, [_item(i) for i in range(N_ITEMS)], progress=None
        )
        yield config


def _item(item_id: int):
    key = EntityKeyProto(
        join_keys=["item_id"], entity_values=[ValueProto(int64_val=item_id)]
    )
    values = {
        "embedding": ValueProto(
            float_list_val=FloatList(val=[float(item_id), float(item_id)])
        ),
        "text": ValueProto(string_val=" ".join(["coffee"] * (N_ITEMS - item_id))),
        "category": ValueProto(string_val="snack" if item_id < N_SNACKS else "drink"),
        "stock": ValueProto(int64_val=item_id * 10),
    }
    return key, values, NOW, None


def _search(
    config: RepoConfig,
    mode: str,
    top_k: int,
    filters: Optional[Union[ComparisonFilter, CompoundFilter]] = None,
    requested_features: Optional[List[str]] = None,
) -> List[int]:
    """Return the ids of the items found, best match first."""
    search: Dict[str, Any] = {"embedding": None, **SEARCHES[mode]}
    results = PostgreSQLOnlineStore().retrieve_online_documents_v2(
        config,
        VIEW,
        requested_features or FEATURES,
        top_k=top_k,
        distance_metric="L2",
        filters=filters,
        **search,
    )
    return [key.entity_values[0].int64_val for _, key, _ in results]


@pytest.mark.parametrize("mode", SEARCHES)
def test_matches_outside_the_unfiltered_top_k_are_found(config, mode):
    assert _search(config, mode, top_k=3) == [0, 1, 2]
    assert _search(config, mode, top_k=3, filters=DRINKS) == [5, 6, 7]


@pytest.mark.parametrize("mode", SEARCHES)
def test_top_k_limits_the_filtered_results(config, mode):
    assert _search(config, mode, top_k=2, filters=DRINKS) == [5, 6]


@pytest.mark.parametrize("mode", SEARCHES)
def test_compound_filters(config, mode):
    in_stock = ComparisonFilter(type="gte", key="stock", value=60)
    first = ComparisonFilter(type="eq", key="stock", value=0)

    both = CompoundFilter(type="and", filters=[DRINKS, in_stock])
    assert _search(config, mode, top_k=3, filters=both) == [6, 7]

    either = CompoundFilter(type="or", filters=[first, in_stock])
    assert _search(config, mode, top_k=3, filters=either) == [0, 6, 7]


@pytest.mark.parametrize("mode", SEARCHES)
def test_filter_without_matches_or_conditions(config, mode):
    nothing = ComparisonFilter(type="eq", key="category", value="book")
    assert _search(config, mode, top_k=3, filters=nothing) == []

    no_conditions = CompoundFilter(type="and", filters=[])
    assert _search(config, mode, top_k=3, filters=no_conditions) == [0, 1, 2]


@pytest.mark.parametrize("mode", SEARCHES)
def test_filter_on_a_feature_that_is_not_requested(config, mode):
    found = _search(
        config, mode, top_k=3, filters=DRINKS, requested_features=["embedding", "text"]
    )
    assert found == [5, 6, 7]
