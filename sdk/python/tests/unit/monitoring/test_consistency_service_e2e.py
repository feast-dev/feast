"""End-to-end consistency across feature-view types.

Each test builds a real FeatureStore, writes a serving-log parquet that matches
the feature service's logging schema, and runs ConsistencyService end to end
(log read -> offline replay via get_historical_features -> compare). This
pins down which feature-view types are actually measured versus silently
dropped into ``uncompared_features``.
"""

import os
from datetime import datetime, timedelta, timezone

import pandas as pd
import pytest

from feast import (
    Entity,
    FeatureService,
    FeatureStore,
    FeatureView,
    Field,
    FileSource,
    RequestSource,
)
from feast.aggregation import Aggregation
from feast.data_format import AvroFormat
from feast.data_source import KafkaSource
from feast.feature_logging import (
    LOG_DATE_FIELD,
    LOG_TIMESTAMP_FIELD,
    REQUEST_ID_FIELD,
    FeatureServiceLoggingSource,
    LoggingConfig,
)
from feast.infra.offline_stores.dask import DaskOfflineStoreConfig
from feast.infra.offline_stores.file_source import FileLoggingDestination
from feast.infra.online_stores.sqlite import SqliteOnlineStoreConfig
from feast.monitoring.consistency_service import ConsistencyService
from feast.on_demand_feature_view import on_demand_feature_view
from feast.protos.feast.serving.ServingService_pb2 import FieldStatus
from feast.repo_config import RepoConfig
from feast.stream_feature_view import StreamFeatureView
from feast.types import Float64

LOG_TS = datetime(2025, 6, 1, 12, 0, tzinfo=timezone.utc)
EVENT_TS = LOG_TS - timedelta(days=1)
DRIVERS = [1001, 1002, 1003]


def _repo(tmp_path) -> RepoConfig:
    return RepoConfig(
        project="consistency_e2e",
        registry=str(tmp_path / "registry.db"),
        provider="local",
        entity_key_serialization_version=3,
        offline_store=DaskOfflineStoreConfig(),
        online_store=SqliteOnlineStoreConfig(path=str(tmp_path / "online.db")),
    )


def _driver() -> Entity:
    return Entity(name="driver", join_keys=["driver_id"])


def _file_source(path: str) -> FileSource:
    return FileSource(path=path, timestamp_field="event_timestamp")


def _kafka(batch_path: str) -> KafkaSource:
    return KafkaSource(
        name=f"kafka_{os.path.basename(batch_path)}",
        timestamp_field="event_timestamp",
        kafka_bootstrap_servers="",
        message_format=AvroFormat(""),
        topic="topic",
        batch_source=_file_source(batch_path),
    )


def _log_frame(fs, feature_service, rows) -> pd.DataFrame:
    """Build a serving-log frame matching the feature service's log schema.

    ``rows`` supplies the input columns (entity keys, request fields) and the
    online value columns (``<alias>__<feature>``); everything else (status,
    per-feature timestamp, system columns) is filled here.
    """
    names = list(
        FeatureServiceLoggingSource(feature_service, fs.project)
        .get_schema(fs.registry)
        .names
    )
    data = {}
    for name in names:
        column = []
        for row in rows:
            if name == LOG_TIMESTAMP_FIELD:
                column.append(LOG_TS)
            elif name == LOG_DATE_FIELD:
                column.append(LOG_TS.date())
            elif name == REQUEST_ID_FIELD:
                column.append(row[REQUEST_ID_FIELD])
            elif name.endswith("__status"):
                column.append(int(FieldStatus.PRESENT))
            elif name.endswith("__timestamp"):
                column.append(LOG_TS)
            else:
                column.append(row.get(name))
        data[name] = column
    return pd.DataFrame(data)


def test_batch_and_ondemand_feature_views_are_measured(tmp_path):
    fs = FeatureStore(config=_repo(tmp_path))

    conv = {1001: 0.5, 1002: 0.2, 1003: 0.9}
    acc = {1001: 0.1, 1002: 0.4, 1003: 0.7}
    batch_path = str(tmp_path / "driver_stats.parquet")
    pd.DataFrame(
        {
            "driver_id": DRIVERS,
            "conv_rate": [conv[d] for d in DRIVERS],
            "acc_rate": [acc[d] for d in DRIVERS],
            "event_timestamp": [EVENT_TS] * len(DRIVERS),
        }
    ).to_parquet(batch_path, allow_truncated_timestamps=True)

    driver = _driver()
    driver_stats = FeatureView(
        name="driver_stats",
        entities=[driver],
        ttl=timedelta(days=3650),
        schema=[
            Field(name="conv_rate", dtype=Float64),
            Field(name="acc_rate", dtype=Float64),
        ],
        online=True,
        source=_file_source(batch_path),
    )
    trip_req = RequestSource(
        name="trip_req", schema=[Field(name="trip_miles", dtype=Float64)]
    )

    @on_demand_feature_view(
        sources=[driver_stats, trip_req],
        schema=[Field(name="expected_cost", dtype=Float64)],
        mode="pandas",
    )
    def costs(inputs: pd.DataFrame) -> pd.DataFrame:
        out = pd.DataFrame()
        out["expected_cost"] = inputs["conv_rate"] * inputs["trip_miles"]
        return out

    log_path = str(tmp_path / "svc_logs.parquet")
    svc = FeatureService(
        name="svc",
        features=[driver_stats, costs],
        logging_config=LoggingConfig(destination=FileLoggingDestination(path=log_path)),
    )
    fs.apply([driver, driver_stats, costs, svc])

    trip_miles = {1001: 10.0, 1002: 5.0, 1003: 2.0}
    rows = [
        {
            "driver_id": d,
            "trip_miles": trip_miles[d],
            REQUEST_ID_FIELD: f"r{d}",
            # Online values equal to the offline replay -> all match.
            "driver_stats__conv_rate": conv[d],
            "driver_stats__acc_rate": acc[d],
            "costs__expected_cost": conv[d] * trip_miles[d],
        }
        for d in DRIVERS
    ]
    _log_frame(fs, fs.get_feature_service("svc"), rows).to_parquet(
        log_path, allow_truncated_timestamps=True
    )

    result = ConsistencyService(fs).compute_consistency("svc")

    assert result["status"] == "success", result
    for feature in (
        "driver_stats__conv_rate",
        "driver_stats__acc_rate",
        "costs__expected_cost",
    ):
        assert feature in result["features"], (
            feature,
            result["uncompared_features"],
        )
    assert result["uncompared_features"] == []
    assert result["uncompared_reason"] is None
    assert result["overall_consistency_score"] == pytest.approx(1.0)


def test_plain_stream_feature_view_is_measured(tmp_path):
    fs = FeatureStore(config=_repo(tmp_path))

    stream_val = {1001: 1.0, 1002: 2.0, 1003: 3.0}
    batch_path = str(tmp_path / "stream.parquet")
    pd.DataFrame(
        {
            "driver_id": DRIVERS,
            "stream_val": [stream_val[d] for d in DRIVERS],
            "event_timestamp": [EVENT_TS] * len(DRIVERS),
        }
    ).to_parquet(batch_path, allow_truncated_timestamps=True)

    driver = _driver()
    sfv = StreamFeatureView(
        name="driver_stream",
        entities=[driver],
        ttl=timedelta(days=3650),
        online=True,
        schema=[Field(name="stream_val", dtype=Float64)],
        timestamp_field="event_timestamp",
        source=_kafka(batch_path),
        aggregations=[],
    )

    log_path = str(tmp_path / "stream_logs.parquet")
    svc = FeatureService(
        name="stream_svc",
        features=[sfv],
        logging_config=LoggingConfig(destination=FileLoggingDestination(path=log_path)),
    )
    fs.apply([driver, sfv, svc])

    rows = [
        {
            "driver_id": d,
            REQUEST_ID_FIELD: f"r{d}",
            "driver_stream__stream_val": stream_val[d],
        }
        for d in DRIVERS
    ]
    _log_frame(fs, fs.get_feature_service("stream_svc"), rows).to_parquet(
        log_path, allow_truncated_timestamps=True
    )

    result = ConsistencyService(fs).compute_consistency("stream_svc")

    assert result["status"] == "success", result
    assert "driver_stream__stream_val" in result["features"], result[
        "uncompared_features"
    ]
    assert result["overall_consistency_score"] == pytest.approx(1.0)


def test_batched_request_id_rows_align_one_to_one(tmp_path):
    # Several entities share ONE request id (a batched serving request logs the
    # same id across its rows). Online and offline rows must align one-to-one by
    # row, not fan out on the shared request id -- a 2x2 cross join would
    # compare one driver's online value against another's offline value and
    # report false skew.
    fs = FeatureStore(config=_repo(tmp_path))

    conv = {1001: 0.5, 1002: 0.2}
    batch_path = str(tmp_path / "driver_stats.parquet")
    pd.DataFrame(
        {
            "driver_id": list(conv),
            "conv_rate": list(conv.values()),
            "event_timestamp": [EVENT_TS] * len(conv),
        }
    ).to_parquet(batch_path, allow_truncated_timestamps=True)

    driver = _driver()
    driver_stats = FeatureView(
        name="driver_stats",
        entities=[driver],
        ttl=timedelta(days=3650),
        schema=[Field(name="conv_rate", dtype=Float64)],
        online=True,
        source=_file_source(batch_path),
    )
    log_path = str(tmp_path / "svc_logs.parquet")
    svc = FeatureService(
        name="svc",
        features=[driver_stats],
        logging_config=LoggingConfig(destination=FileLoggingDestination(path=log_path)),
    )
    fs.apply([driver, driver_stats, svc])

    rows = [
        {
            "driver_id": d,
            REQUEST_ID_FIELD: "batch-1",  # one shared request id
            "driver_stats__conv_rate": conv[d],  # online == each driver's offline
        }
        for d in conv
    ]
    _log_frame(fs, fs.get_feature_service("svc"), rows).to_parquet(
        log_path, allow_truncated_timestamps=True
    )

    result = ConsistencyService(fs).compute_consistency("svc")

    assert result["status"] == "success", result
    assert result["rows_compared"] == 2  # not 4 (a 2x2 cross join on request id)
    assert result["overall_consistency_score"] == pytest.approx(1.0)
    assert result["features"]["driver_stats__conv_rate"]["mismatches"] == 0


def _build_project(registry_path, data_dir, project, drivers, conv):
    config = RepoConfig(
        project=project,
        registry=registry_path,
        provider="local",
        entity_key_serialization_version=3,
        offline_store=DaskOfflineStoreConfig(),
        online_store=SqliteOnlineStoreConfig(path=str(data_dir / f"{project}.db")),
    )
    fs = FeatureStore(config=config)

    batch_path = str(data_dir / f"{project}_stats.parquet")
    pd.DataFrame(
        {
            "driver_id": drivers,
            "conv_rate": [conv] * len(drivers),
            "event_timestamp": [EVENT_TS] * len(drivers),
        }
    ).to_parquet(batch_path, allow_truncated_timestamps=True)

    driver = _driver()
    driver_stats = FeatureView(
        name="driver_stats",
        entities=[driver],
        ttl=timedelta(days=3650),
        schema=[Field(name="conv_rate", dtype=Float64)],
        online=True,
        source=_file_source(batch_path),
    )
    log_path = str(data_dir / f"{project}_logs.parquet")
    svc = FeatureService(
        name="svc",  # same name in every project
        features=[driver_stats],
        logging_config=LoggingConfig(destination=FileLoggingDestination(path=log_path)),
    )
    fs.apply([driver, driver_stats, svc])

    rows = [
        {
            "driver_id": d,
            REQUEST_ID_FIELD: f"r{d}",
            "driver_stats__conv_rate": conv,
        }
        for d in drivers
    ]
    _log_frame(fs, fs.get_feature_service("svc"), rows).to_parquet(
        log_path, allow_truncated_timestamps=True
    )
    return fs


def test_computation_is_bound_to_requested_project(tmp_path):
    # Same-named feature service in two projects, with different data. The
    # computation must resolve the service, read logs and replay against the
    # REQUESTED project -- not the store's default project -- so a caller scoped
    # to one project can never read another's data.
    registry_path = str(tmp_path / "registry.db")
    fs_a = _build_project(registry_path, tmp_path, "proj_a", [1, 2, 3], conv=0.5)
    _build_project(registry_path, tmp_path, "proj_b", [10, 20], conv=0.9)

    # Use the project-A store but request project B: must read B's data (2 rows),
    # not A's (3 rows).
    result_b = ConsistencyService(fs_a).compute_consistency("svc", project="proj_b")
    assert result_b["status"] == "success", result_b
    assert result_b["project"] == "proj_b"
    assert result_b["rows_compared"] == 2
    assert result_b["overall_consistency_score"] == pytest.approx(1.0)

    # The same store still reads A's own data when A is requested.
    result_a = ConsistencyService(fs_a).compute_consistency("svc", project="proj_a")
    assert result_a["rows_compared"] == 3


def test_aggregation_stream_feature_view_behavior(tmp_path):
    """An aggregation stream feature view: documents whether the windowed
    feature is measured or falls into ``uncompared_features`` (and that the
    drop is surfaced with a reason)."""
    fs = FeatureStore(config=_repo(tmp_path))

    batch_path = str(tmp_path / "agg.parquet")
    pd.DataFrame(
        {
            "driver_id": DRIVERS,
            "amount": [10.0, 20.0, 30.0],
            "event_timestamp": [EVENT_TS] * len(DRIVERS),
        }
    ).to_parquet(batch_path, allow_truncated_timestamps=True)

    driver = _driver()
    feature_name = "sum_amount_86400s"
    sfv = StreamFeatureView(
        name="driver_agg",
        entities=[driver],
        ttl=timedelta(days=3650),
        online=True,
        schema=[Field(name=feature_name, dtype=Float64)],
        timestamp_field="event_timestamp",
        source=_kafka(batch_path),
        aggregations=[
            Aggregation(column="amount", function="sum", time_window=timedelta(days=1))
        ],
    )

    log_path = str(tmp_path / "agg_logs.parquet")
    svc = FeatureService(
        name="agg_svc",
        features=[sfv],
        logging_config=LoggingConfig(destination=FileLoggingDestination(path=log_path)),
    )
    fs.apply([driver, sfv, svc])

    full_name = f"driver_agg__{feature_name}"
    rows = [
        {"driver_id": d, REQUEST_ID_FIELD: f"r{d}", full_name: 10.0 * i}
        for i, d in enumerate(DRIVERS, start=1)
    ]
    _log_frame(fs, fs.get_feature_service("agg_svc"), rows).to_parquet(
        log_path, allow_truncated_timestamps=True
    )

    result = ConsistencyService(fs).compute_consistency("agg_svc")
    assert result["status"] == "success", result

    if full_name in result["features"]:
        # Offline replay reproduced the windowed aggregation -> measured.
        assert result["uncompared_features"] == []
    else:
        # Not reproducible offline -> dropped, but surfaced with a reason.
        assert full_name in result["uncompared_features"]
        assert result["uncompared_reason"]
