from datetime import datetime, timedelta, timezone

import pandas as pd
import pyarrow as pa
import pytest

from feast import Entity, FeatureService, FeatureStore, FeatureView, Field, FileSource
from feast.feature_logging import (
    LOG_DATE_FIELD,
    LOG_TIMESTAMP_FIELD,
    REQUEST_ID_FIELD,
    FeatureServiceLoggingSource,
    LoggingConfig,
)
from feast.infra.offline_stores.file_source import FileLoggingDestination
from feast.infra.online_stores.sqlite import SqliteOnlineStoreConfig
from feast.repo_config import RepoConfig
from feast.types import (
    Array,
    Decimal,
    Int64,
    Json,
    Map,
    Set,
    String,
    Struct,
    UnixTimestamp,
    Uuid,
)
from feast.value_type import ValueType


def _apply_feature_service(tmp_path, dtype):
    path = str(tmp_path / "source.parquet")
    pd.DataFrame(
        {"driver_id": [1], "ts": [datetime(2026, 1, 1, tzinfo=timezone.utc)]}
    ).to_parquet(path)
    driver = Entity(name="driver", join_keys=["driver_id"], value_type=ValueType.INT64)
    view = FeatureView(
        name="stats",
        entities=[driver],
        schema=[Field(name="driver_id", dtype=Int64), Field(name="x", dtype=dtype)],
        source=FileSource(name="source", path=path, timestamp_field="ts"),
    )
    service = FeatureService(
        name="service",
        features=[view],
        logging_config=LoggingConfig(
            destination=FileLoggingDestination(path=str(tmp_path / "logs"))
        ),
    )
    store = FeatureStore(
        config=RepoConfig(
            registry=str(tmp_path / "registry.db"),
            project="logging",
            provider="local",
            online_store=SqliteOnlineStoreConfig(path=str(tmp_path / "online.db")),
            entity_key_serialization_version=3,
        )
    )
    store.apply([driver, view, service])
    return store, service


@pytest.mark.parametrize(
    "dtype, arrow_type",
    [
        (Int64, pa.int64()),
        (Array(UnixTimestamp), pa.list_(pa.timestamp("s"))),
        (Map, pa.map_(pa.string(), pa.string())),
        (Json, pa.large_string()),
        (Uuid, pa.string()),
        (Decimal, pa.string()),
        (Set(String), pa.list_(pa.string())),
        (Struct({"a": Int64}), pa.struct([pa.field("a", pa.int64())])),
        (Array(Array(Int64)), pa.list_(pa.list_(pa.int64()))),
    ],
    ids=str,
)
def test_logging_schema_types(tmp_path, dtype, arrow_type):
    store, service = _apply_feature_service(tmp_path, dtype)

    schema = FeatureServiceLoggingSource(service, store.project).get_schema(
        store.registry
    )

    assert schema.field("stats__x").type == arrow_type


def test_read_logs_of_feature_service_with_map(tmp_path):
    store, service = _apply_feature_service(tmp_path, Map)
    now = datetime.now(tz=timezone.utc)
    logs = pa.table(
        {
            "driver_id": pa.array([1], pa.int64()),
            "stats__x": pa.array([[("a", "b")]], pa.map_(pa.string(), pa.string())),
            "stats__x__timestamp": pa.array([now], pa.timestamp("s", tz="UTC")),
            "stats__x__status": pa.array([1], pa.int32()),
            LOG_TIMESTAMP_FIELD: pa.array([now], pa.timestamp("us", tz="UTC")),
            LOG_DATE_FIELD: pa.array([now.date()], pa.date32()),
            REQUEST_ID_FIELD: ["request"],
        }
    )
    store.write_logged_features(logs, service)

    df = (
        store._get_provider()
        .retrieve_feature_service_logs(
            feature_service=service,
            start_date=now - timedelta(hours=1),
            end_date=now + timedelta(hours=1),
            config=store.config,
            registry=store.registry,
        )
        .to_df()
    )

    assert dict(df["stats__x"].iloc[0]) == {"a": "b"}
