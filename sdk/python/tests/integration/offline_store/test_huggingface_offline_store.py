from pathlib import Path

import pandas as pd
import pytest

from feast import Entity, FeatureStore, FeatureView, Field, RepoConfig
from feast.infra.offline_stores.contrib.huggingface_offline_store import (
    HuggingFaceSource,
)
from feast.types import Float64
from feast.value_type import ValueType

DATASET_ID = "zavora/my-dataset"
DATASET_REVISION = "ba1af9e"


@pytest.mark.integration
def test_historical_retrieval_loads_pinned_huggingface_dataset(tmp_path: Path):
    datasets = pytest.importorskip("datasets")
    sample = datasets.load_dataset(
        DATASET_ID,
        split="train[:100]",
        revision=DATASET_REVISION,
    )
    row = sample[0]
    config = RepoConfig(
        project="hf_integration_test",
        registry=str(tmp_path / "registry.db"),
        provider="local",
        offline_store={"type": "hf_datasets"},
        online_store={"type": "sqlite", "path": str(tmp_path / "online.db")},
    )
    config.repo_path = tmp_path
    store = FeatureStore(config=config)

    entity = Entity(name="dataset_row", join_keys=["id"], value_type=ValueType.INT64)
    feature_view = FeatureView(
        name="dataset_features",
        entities=[entity],
        schema=[Field(name="value", dtype=Float64)],
        source=HuggingFaceSource(
            path=DATASET_ID,
            split="train[:100]",
            revision=DATASET_REVISION,
            timestamp_field="timestamp",
            field_mapping={"score": "value"},
        ),
    )
    store.apply([entity, feature_view])

    entity_df = pd.DataFrame(
        {
            "id": [row["id"]],
            "event_timestamp": pd.to_datetime([row["timestamp"]], utc=True),
        }
    )
    result = store.get_historical_features(
        entity_df=entity_df,
        features=["dataset_features:value"],
    ).to_df()

    assert result["value"].tolist() == [row["score"]]

    timestamp = pd.Timestamp(row["timestamp"]).to_pydatetime()
    store.materialize(start_date=timestamp, end_date=timestamp)
    online_result = store.get_online_features(
        features=["dataset_features:value"],
        entity_rows=[{"id": row["id"]}],
    ).to_dict()
    assert online_result["value"] == [row["score"]]
