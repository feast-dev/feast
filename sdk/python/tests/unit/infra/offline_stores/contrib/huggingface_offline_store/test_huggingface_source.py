from feast.infra.offline_stores.contrib.huggingface_offline_store import (
    HuggingFaceOfflineStoreConfig,
    HuggingFaceSource,
)
from feast.protos.feast.core.DataSource_pb2 import DataSource as DataSourceProto


def test_source_builds_hf_parquet_path():
    source = HuggingFaceSource(
        path="acme/events",
        config="v2",
        split="train",
        revision="main",
        timestamp_field="event_timestamp",
    )

    assert source.path == "hf://datasets/acme/events@main/data/v2/train-*.parquet"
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
