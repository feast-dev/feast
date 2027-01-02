import sqlite3
from datetime import datetime, timedelta, timezone

import pandas as pd
import pytest

from feast import Entity, FeatureStore, FeatureView, Field, FileSource
from feast.types import Array, Float32, Int64, String
from feast.value_type import ValueType


@pytest.mark.skipif(
    not hasattr(sqlite3.Connection, "enable_load_extension"),
    reason="This Python was built without support for SQLite extensions",
)
@pytest.mark.parametrize(
    "metric,nearest", [("cosine", "same_direction"), ("L2", "nearby")]
)
def test_sqlite_vector_search_uses_feature_view_metric(tmp_path, metric, nearest):
    (tmp_path / "feature_store.yaml").write_text(
        f"""project: metric
provider: local
registry: {tmp_path}/registry.db
online_store:
  type: sqlite
  path: {tmp_path}/online.db
  vector_enabled: true
entity_key_serialization_version: 3
"""
    )
    item = Entity(name="item_id", join_keys=["item_id"], value_type=ValueType.INT64)
    now = datetime.now(timezone.utc)
    df = pd.DataFrame(
        {
            "item_id": [1, 2],
            # Against [1, 0]: item 1 has the same direction, item 2 is closer in L2
            "vector": [[10.0, 0.0], [0.7, 0.7]],
            "name": ["same_direction", "nearby"],
            "event_timestamp": [now, now],
        }
    )
    df.to_parquet(tmp_path / "docs.parquet")
    docs = FeatureView(
        name="docs",
        entities=[item],
        ttl=timedelta(days=1),
        source=FileSource(
            path=str(tmp_path / "docs.parquet"), timestamp_field="event_timestamp"
        ),
        schema=[
            Field(name="item_id", dtype=Int64),
            Field(
                name="vector",
                dtype=Array(Float32),
                vector_index=True,
                vector_length=2,
                vector_search_metric=metric,
            ),
            Field(name="name", dtype=String),
        ],
    )
    store = FeatureStore(repo_path=str(tmp_path))
    store.apply([item, docs])
    store.write_to_online_store("docs", df)

    result = store.retrieve_online_documents_v2(
        features=["docs:vector", "docs:name"], query=[1.0, 0.0], top_k=1
    ).to_dict()

    assert result["name"] == [nearest]
