import os
from datetime import timedelta

from feast import Entity, FeatureView, Field
from feast.infra.offline_stores.contrib.huggingface_offline_store import (
    HuggingFaceSource,
)
from feast.types import Float64, Int64
from feast.value_type import ValueType


dataset_repo = os.environ.get("HF_DATASET_REPO", "organization/dataset-name")

driver = Entity(
    name="driver", join_keys=["driver_id"], value_type=ValueType.INT64
)

driver_source = HuggingFaceSource(
    path=dataset_repo,
    config="default",
    split="train",
    revision=os.environ.get("HF_DATASET_REVISION", "main"),
    timestamp_field="event_timestamp",
)

driver_stats = FeatureView(
    name="driver_stats",
    entities=[driver],
    schema=[
        Field(name="driver_id", dtype=Int64),
        Field(name="conv_rate", dtype=Float64),
    ],
    source=driver_source,
    ttl=timedelta(days=3650),
)
