from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pandas as pd
import pytest

from feast import Entity, FeatureStore, FeatureView, Field, RepoConfig, ValueType
from feast.infra.offline_stores.contrib.doris_offline_store.doris import (
    DorisOfflineStore,
)
from feast.infra.offline_stores.contrib.doris_offline_store.doris_source import (
    DorisSource,
)
from feast.types import Int64, String

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        not os.getenv("DORIS_HOST"), reason="Requires an Apache Doris frontend"
    ),
]


@pytest.fixture
def config(tmp_path: Path) -> RepoConfig:
    config = RepoConfig(
        project="test",
        registry=str(tmp_path / "registry.db"),
        provider="local",
        offline_store={
            "type": "doris",
            "host": os.environ["DORIS_HOST"],
            "port": int(os.getenv("DORIS_PORT", "9030")),
            "user": os.getenv("DORIS_USER", "root"),
            "password": os.getenv("DORIS_PASSWORD", ""),
            "database": os.getenv("DORIS_DATABASE", "information_schema"),
        },
        online_store={"type": "sqlite", "path": str(tmp_path / "online.db")},
    )
    config.repo_path = tmp_path
    return config


@pytest.fixture
def source() -> DorisSource:
    return DorisSource(
        name="events",
        query="""
            SELECT CAST(1 AS BIGINT) AS user_id, CAST(10 AS BIGINT) AS score,
                   CAST('2025-01-01 10:00:00' AS DATETIME) AS ts,
                   CAST('2025-01-01 10:01:00' AS DATETIME) AS created
            UNION ALL SELECT 1, 20, CAST('2025-01-01 10:00:00' AS DATETIME), CAST('2025-01-01 11:00:00' AS DATETIME)
            UNION ALL SELECT 1, 30, CAST('2025-01-02 10:00:00' AS DATETIME), CAST('2025-01-02 10:01:00' AS DATETIME)
        """,
        timestamp_field="ts",
        created_timestamp_column="created",
    )


def test_doris_schema(config: RepoConfig, source: DorisSource) -> None:
    assert [name for name, _ in source.get_table_column_names_and_types(config)] == [
        "user_id",
        "score",
        "ts",
        "created",
    ]
    schemas = DorisSource(table="information_schema.schemata")
    assert "schema_name" in {
        name.lower() for name, _ in schemas.get_table_column_names_and_types(config)
    }

    strings = DorisSource(name="labels", query="SELECT 'hello' AS label")
    label_type = dict(strings.get_table_column_names_and_types(config))["label"]
    assert strings.source_datatype_to_feast_value_type()(label_type) == ValueType.STRING


@pytest.fixture
def store(config: RepoConfig, source: DorisSource) -> FeatureStore:
    store = FeatureStore(config=config)
    user = Entity(name="user", join_keys=["user_id"], value_type=ValueType.INT64)
    view = FeatureView(
        name="stats",
        entities=[user],
        schema=[Field(name="score", dtype=Int64)],
        source=source,
        ttl=timedelta(hours=1),
    )
    store.apply([user, view])
    return store


def test_historical_retrieval(store: FeatureStore) -> None:
    start = datetime(2025, 1, 1, 10, tzinfo=timezone.utc)
    when = start + timedelta(minutes=30)
    frame = pd.DataFrame(
        {
            "user_id": [1, 1, 1, 2],
            "event_timestamp": [when, when, when + timedelta(hours=1), when],
            "request": [1, 2, 3, 4],
        }
    )
    result = (
        store.get_historical_features(
            features=["stats:score"],
            entity_df=frame,
            full_feature_names=True,
            filter_by_created_timestamp=True,
        )
        .to_arrow()
        .sort_by("request")
    )
    assert result.column("stats__score").to_pylist() == [10, 10, None, None]

    sql = "SELECT 1 AS user_id, CAST('2025-01-01 10:30:00' AS DATETIME) AS event_timestamp"
    assert store.get_historical_features(
        features=["stats:score"], entity_df=sql
    ).to_df()["score"].tolist() == [20]

    history = store.get_historical_features(
        features=["stats:score"], start_date=start, end_date=start + timedelta(days=1)
    ).to_df()
    assert sorted(history["score"]) == [20, 30]


def test_subsecond_ttl_boundary(store: FeatureStore) -> None:
    # At 10:00:01, the inclusive lower bound is 10:00:00.500000.
    source = DorisSource(
        name="recent_scores",
        timestamp_field="ts",
        query="""
            SELECT 1 AS user_id, 10 AS score, CAST('2025-01-01 10:00:00.499999' AS DATETIME(6)) AS ts
            UNION ALL SELECT 2, 20, CAST('2025-01-01 10:00:00.500000' AS DATETIME(6))
            UNION ALL SELECT 3, 30, CAST('2025-01-01 10:00:00.500001' AS DATETIME(6))
        """,
    )
    view = FeatureView(
        name="recent",
        entities=[store.get_entity("user")],
        schema=[Field(name="score", dtype=Int64)],
        source=source,
        ttl=timedelta(milliseconds=500),
    )
    store.apply([view])
    entities = pd.DataFrame(
        {
            "user_id": [1, 2, 3],
            "event_timestamp": pd.Timestamp("2025-01-01 10:00:01", tz="UTC"),
        }
    )
    result = (
        store.get_historical_features(features=["recent:score"], entity_df=entities)
        .to_arrow()
        .sort_by("user_id")
    )
    assert result.column("score").to_pylist() == [None, 20, 30]


def test_materialization(
    store: FeatureStore, config: RepoConfig, source: DorisSource
) -> None:
    start = datetime(2025, 1, 1, 10, tzinfo=timezone.utc)
    when = start + timedelta(minutes=30)
    latest = DorisOfflineStore.pull_latest_from_table_or_query(
        config, source, ["user_id"], ["score"], "ts", "created", start, when
    )
    assert latest.to_df()["score"].tolist() == [20]
    all_rows = DorisOfflineStore.pull_all_from_table_or_query(
        config, source, ["user_id"], ["score"], "ts", start_date=start
    )
    assert sorted(all_rows.to_df()["score"]) == [10, 20, 30]

    store.materialize(start, when)
    online = store.get_online_features(
        features=["stats:score"], entity_rows=[{"user_id": 1}]
    )
    assert online.to_dict()["score"] == [20]


def test_multiple_views_with_string_keys(store: FeatureStore) -> None:
    city = Entity(name="city", join_keys=["city_id"], value_type=ValueType.STRING)
    labels = FeatureView(
        name="labels",
        entities=[city],
        schema=[Field(name="label", dtype=String)],
        source=DorisSource(
            name="cities",
            timestamp_field="ts",
            query="""
            SELECT '西安' AS city_id, 'northwest' AS label,
                   CAST('2025-01-01 09:00:00' AS DATETIME) AS ts
        """,
        ),
    )
    store.apply([city, labels])
    frame = pd.DataFrame(
        {
            "user_id": [1, 1],
            "city_id": ["西安", "other"],
            "event_timestamp": [pd.Timestamp("2025-01-01 10:30", tz="UTC")] * 2,
        }
    )
    result = (
        store.get_historical_features(
            features=["stats:score", "labels:label"], entity_df=frame
        )
        .to_df()
        .set_index("city_id")
    )
    assert result["score"].tolist() == [20, 20]
    assert result.loc["西安", "label"] == "northwest"
    assert pd.isna(result.loc["other", "label"])


def test_sql_aliases(config: RepoConfig, store: FeatureStore) -> None:
    # Both source columns come from the same physical column. Returning its
    # original name for either alias would break schema inference and joins.
    source = DorisSource(
        name="orders",
        query="""
            SELECT number AS user_id, number AS total,
                   CAST('2025-01-01 10:00:00' AS DATETIME) AS ts
            FROM numbers("number"="3")
        """,
        timestamp_field="ts",
        field_mapping={"total": "orders"},
    )
    assert [name for name, _ in source.get_table_column_names_and_types(config)] == [
        "user_id",
        "total",
        "ts",
    ]
    view = FeatureView(
        name="purchases",
        entities=[store.get_entity("user")],
        source=source,
        schema=[Field(name="orders", dtype=Int64)],
        ttl=timedelta(hours=1),
    )
    store.apply([view])
    entities = """
        SELECT number AS user_id,
               CAST('2025-01-01 11:00:00' AS DATETIME) AS event_timestamp
        FROM numbers("number"="4")
    """
    result = (
        store.get_historical_features(
            features=["purchases:orders"], entity_df=entities, full_feature_names=True
        )
        .to_arrow()
        .sort_by("user_id")
    )
    assert result.column("purchases__orders").to_pylist() == [0, 1, 2, None]

    rows = DorisOfflineStore.pull_all_from_table_or_query(
        config, source, ["user_id"], ["total"], "ts"
    ).to_arrow()
    assert rows.column_names == ["user_id", "total", "ts"]


def test_empty_result_keeps_schema(config: RepoConfig, source: DorisSource) -> None:
    job = DorisOfflineStore.pull_all_from_table_or_query(
        config,
        source,
        ["user_id"],
        ["score"],
        "ts",
        start_date=datetime(2025, 1, 3, tzinfo=timezone.utc),
    )
    result = job.to_arrow()
    assert result.num_rows == 0
    assert result.column_names == ["user_id", "score", "ts"]


def test_doris_scalar_types(config: RepoConfig) -> None:
    source = DorisSource(
        name="daily_scores",
        query="""
            SELECT CAST(42 AS TINYINT) AS score,
                   CAST(12.50 AS DECIMAL(8, 2)) AS price,
                   CAST('2025-01-01' AS DATE) AS ts
        """,
        timestamp_field="ts",
    )
    convert = source.source_datatype_to_feast_value_type()
    assert {
        name: convert(dtype)
        for name, dtype in source.get_table_column_names_and_types(config)
    } == {
        "score": ValueType.INT32,
        "price": ValueType.DECIMAL,
        "ts": ValueType.UNIX_TIMESTAMP,
    }
    result = DorisOfflineStore.pull_all_from_table_or_query(
        config, source, [], ["score", "price"], "ts"
    ).to_arrow()
    assert result.to_pydict() == {
        "score": [42],
        "price": [Decimal("12.50")],
        "ts": [datetime(2025, 1, 1)],
    }
