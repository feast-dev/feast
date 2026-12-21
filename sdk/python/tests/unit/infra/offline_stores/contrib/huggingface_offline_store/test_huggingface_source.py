import sys
from datetime import timedelta
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import Mock

import pandas as pd

from feast import Entity, FeatureView, Field
from feast.infra.offline_stores.contrib.huggingface_offline_store import (
    HuggingFaceOfflineStore,
    HuggingFaceOfflineStoreConfig,
    HuggingFaceSource,
    huggingface,
)
from feast.infra.offline_stores.offline_store import OfflineStore
from feast.protos.feast.core.DataSource_pb2 import DataSource as DataSourceProto
from feast.types import Float64, Int64
from feast.value_type import ValueType


def test_source_keeps_dataset_selection():
    source = HuggingFaceSource(
        path="acme/events",
        config="v2",
        split="train",
        revision="main",
        timestamp_field="event_timestamp",
    )

    assert source.dataset_path == "acme/events"
    assert source.dataset_config == "v2"
    assert source.split == "train"
    assert source.revision == "main"
    assert source.timestamp_field == "event_timestamp"


def test_source_round_trips_through_proto():
    source = HuggingFaceSource(
        path="acme/events",
        config="default",
        split="validation",
        revision="a1b2c3",
        timestamp_field="event_timestamp",
        field_mapping={"raw_value": "value"},
    )

    proto = source.to_proto()
    restored = HuggingFaceSource.from_proto(proto)

    assert proto.type == DataSourceProto.CUSTOM_SOURCE
    assert restored == source
    assert restored.dataset_path == "acme/events"
    assert restored.split == "validation"
    assert restored.revision == "a1b2c3"


def test_offline_store_config_uses_fully_qualified_type():
    config = HuggingFaceOfflineStoreConfig()

    assert config.type.endswith("HuggingFaceOfflineStore")
    assert config.dataset_cache_dir is None
    assert (
        HuggingFaceOfflineStoreConfig(
            dataset_cache_dir="/tmp/hf_cache"
        ).dataset_cache_dir
        == "/tmp/hf_cache"
    )


def test_offline_store_implements_feast_abstraction_directly():
    assert issubclass(HuggingFaceOfflineStore, OfflineStore)


def test_source_load_uses_repo_relative_cache_and_dataset_settings(monkeypatch):
    source = HuggingFaceSource(
        path="acme/events",
        config="v2",
        split="validation",
        revision="release-1",
        timestamp_field="event_timestamp",
    )
    calls = {}

    def fake_load_dataset(path, **kwargs):
        calls["path"] = path
        calls.update(kwargs)
        return object()

    fake_datasets = ModuleType("datasets")
    fake_datasets.load_dataset = fake_load_dataset
    monkeypatch.setitem(sys.modules, "datasets", fake_datasets)
    config = SimpleNamespace(
        offline_store=SimpleNamespace(dataset_cache_dir="data/cache"),
        repo_path=Path("/repo"),
    )

    huggingface.load_huggingface_dataset(source, config)

    assert calls == {
        "path": "acme/events",
        "name": "v2",
        "split": "validation",
        "revision": "release-1",
        "cache_dir": "/repo/data/cache",
    }


def test_historical_retrieval_is_point_in_time_correct(monkeypatch):
    source = HuggingFaceSource(
        path="acme/events",
        split="train",
        timestamp_field="event_timestamp",
    )
    feature_view = FeatureView(
        name="driver_stats",
        entities=[
            Entity(
                name="driver",
                join_keys=["driver_id"],
                value_type=ValueType.INT64,
            )
        ],
        schema=[
            Field(name="driver_id", dtype=Int64),
            Field(name="conv_rate", dtype=Float64),
        ],
        source=source,
        ttl=timedelta(days=30),
    )
    dataset_frame = pd.DataFrame(
        {
            "driver_id": [1, 1],
            "event_timestamp": pd.to_datetime(
                ["2025-01-01T00:00:00Z", "2025-01-03T00:00:00Z"], utc=True
            ),
            "conv_rate": [0.1, 0.9],
        }
    )

    class FakeDataset:
        def to_pandas(self):
            return dataset_frame.copy()

    monkeypatch.setattr(
        huggingface, "load_huggingface_dataset", lambda _source, _config: FakeDataset()
    )
    registry = Mock()
    registry.list_on_demand_feature_views.return_value = []
    config = SimpleNamespace(project="test", repo_path=Path("."))
    entity_df = pd.DataFrame(
        {
            "driver_id": [1],
            "event_timestamp": pd.to_datetime(["2025-01-02T00:00:00Z"], utc=True),
        }
    )

    result = HuggingFaceOfflineStore.get_historical_features(
        config=config,
        feature_views=[feature_view],
        feature_refs=["driver_stats:conv_rate"],
        entity_df=entity_df,
        registry=registry,
        project="test",
    ).to_df()

    assert result.loc[0, "conv_rate"] == 0.1
