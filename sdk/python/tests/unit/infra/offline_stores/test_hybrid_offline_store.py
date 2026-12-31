from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from feast import Entity, FeatureStore, Field
from feast.feature_view import FeatureView
from feast.infra.offline_stores.file_source import FileSource
from feast.infra.offline_stores.hybrid_offline_store import (
    HybridOfflineStore,
    HybridOfflineStoreConfig,
)
from feast.infra.offline_stores.snowflake import SnowflakeOfflineStoreConfig
from feast.infra.offline_stores.snowflake_source import SnowflakeSource
from feast.offline_server import OfflineServer
from feast.on_demand_feature_view import on_demand_feature_view
from feast.repo_config import RepoConfig
from feast.types import Int64

driver = Entity(name="driver_id", description="driver id")


@pytest.fixture
def mock_repo_config():
    return RepoConfig(
        registry="/tmp/registry.db",
        project="test_project",
        provider="local",
        offline_store=HybridOfflineStoreConfig(
            offline_stores=[
                HybridOfflineStoreConfig.OfflineStoresWithConfig(
                    type="file",
                    conf={},
                ),
                HybridOfflineStoreConfig.OfflineStoresWithConfig(
                    type="snowflake.offline",
                    conf={"database": "db", "schema": "public"},
                ),
            ]
        ),
        online_store=None,
    )


@patch("feast.infra.offline_stores.hybrid_offline_store.get_offline_store_from_config")
def test_file_source_routing(mock_get_offline_store_from_config, mock_repo_config):
    HybridOfflineStore._instance = None

    mock_file_store = MagicMock()
    mock_snowflake_store = MagicMock()

    def side_effect(conf):
        if conf.__class__.__name__ == "DaskOfflineStoreConfig":
            return mock_file_store
        elif conf.__class__.__name__ == "SnowflakeOfflineStoreConfig":
            return mock_snowflake_store
        raise ValueError(f"Unexpected config class: {conf.__class__.__name__}")

    mock_get_offline_store_from_config.side_effect = side_effect

    hybrid_store = HybridOfflineStore()

    feature_view_1 = FeatureView(
        name="my_feature_1",
        entities=[driver],
        schema=[],
        source=FileSource(path="data.parquet"),
    )

    store1 = hybrid_store._get_offline_store_for_feature_view(
        feature_view_1, mock_repo_config
    )
    assert store1 is mock_file_store

    feature_view_2 = FeatureView(
        name="my_feature_2",
        entities=[driver],
        schema=[],
        source=SnowflakeSource(database="db", schema="public", table="table"),
    )

    store2 = hybrid_store._get_offline_store_for_feature_view(
        feature_view_2, mock_repo_config
    )
    assert store2 is mock_snowflake_store


@pytest.fixture
def hybrid_feature_store(tmp_path, monkeypatch):
    monkeypatch.setattr(HybridOfflineStore, "_instance", None)
    return FeatureStore(
        config=RepoConfig(
            registry=str(tmp_path / "registry.db"),
            project="test_project",
            provider="local",
            offline_store={
                "type": "hybrid",
                "offline_stores": [
                    {"type": "file", "conf": {}},
                    {"type": "snowflake.offline", "conf": {"database": "db"}},
                ],
            },
            online_store={"type": "sqlite", "path": str(tmp_path / "online.db")},
        )
    )


def test_file_source_with_hybrid_store(tmp_path, hybrid_feature_store):
    store = hybrid_feature_store
    now = datetime(2026, 1, 2, tzinfo=timezone.utc)
    rows = pd.DataFrame(
        {"driver_id": [1, 2], "event_timestamp": [now, now], "trips": [10, 20]}
    )
    rows.to_parquet(tmp_path / "trips.parquet")
    feature_view = FeatureView(
        name="driver_trips",
        entities=[driver],
        ttl=timedelta(days=1),
        schema=[Field(name="driver_id", dtype=Int64), Field(name="trips", dtype=Int64)],
        source=FileSource(
            path=str(tmp_path / "trips.parquet"), timestamp_field="event_timestamp"
        ),
    )
    store.apply([driver, feature_view])

    store.write_to_offline_store(
        "driver_trips",
        rows.assign(event_timestamp=now + timedelta(hours=1), trips=[11, 21]),
    )
    historical = store.get_historical_features(
        entity_df=pd.DataFrame(
            {"driver_id": [1, 2], "event_timestamp": [now, now + timedelta(hours=2)]}
        ),
        features=["driver_trips:trips"],
    ).to_df()
    store.materialize(now, now + timedelta(hours=2))
    online = store.get_online_features(
        ["driver_trips:trips"], [{"driver_id": 1}, {"driver_id": 2}]
    ).to_dict()

    assert historical.sort_values("driver_id")["trips"].tolist() == [10, 21]
    assert online["trips"] == [11, 21]


def test_column_inference_with_hybrid_store(hybrid_feature_store, monkeypatch):
    columns = {
        "driver_id": "NUMBER64",
        "event_timestamp": "TIMESTAMP_NTZ",
        "trips": "NUMBER64",
    }

    def get_columns(source, config):
        assert isinstance(config.offline_store, SnowflakeOfflineStoreConfig)
        return list(columns.items())

    monkeypatch.setattr(
        SnowflakeSource, "get_table_column_names_and_types", get_columns
    )
    source = SnowflakeSource(name="trips_source", table="trips")
    feature_view = FeatureView(name="driver_trips", entities=[driver], source=source)

    @on_demand_feature_view(
        entities=[driver],
        sources=[feature_view],
        schema=[Field(name="double", dtype=Int64)],
        mode="python",
        write_to_online_store=True,
    )
    def double_trips(inputs):
        return {"double": [2 * trips for trips in inputs["trips"]]}

    hybrid_feature_store.apply([driver, feature_view, double_trips])

    applied = hybrid_feature_store.get_feature_view("driver_trips")
    assert applied.batch_source.timestamp_field == "event_timestamp"
    assert applied.features == [Field(name="trips", dtype=Int64)]
    applied = hybrid_feature_store.get_on_demand_feature_view("double_trips")
    assert applied.entity_columns == [Field(name="driver_id", dtype=Int64)]

    with OfflineServer(hybrid_feature_store, "grpc://localhost:0") as server:
        table = server.get_table_column_names_and_types_from_data_source(
            {"data_source_proto": str(source)}
        )
    assert dict(zip(*table.to_pydict().values())) == columns


@pytest.mark.parametrize(
    "method, args",
    [
        ("get_historical_features", ("views", [], "", None, "test_project")),
        ("pull_latest_from_table_or_query", ("source", [], [], "ts", None, None, None)),
        ("pull_all_from_table_or_query", ("source", [], [], "ts")),
        ("offline_write_batch", ("view", None, None)),
        ("validate_data_source", ("source",)),
        ("get_table_column_names_and_types_from_data_source", ("source",)),
    ],
)
def test_store_gets_its_own_config(mock_repo_config, monkeypatch, method, args):
    source = SnowflakeSource(database="db", schema="public", table="table")
    view = FeatureView(name="view", entities=[driver], schema=[], source=source)
    args = [
        {"views": [view], "view": view, "source": source}.get(arg, arg)
        if isinstance(arg, str)
        else arg
        for arg in args
    ]
    monkeypatch.setattr(HybridOfflineStore, "_instance", None)
    snowflake_store = MagicMock()
    monkeypatch.setattr(
        "feast.infra.offline_stores.hybrid_offline_store.get_offline_store_from_config",
        lambda config: snowflake_store,
    )

    getattr(HybridOfflineStore(), method)(mock_repo_config, *args)

    config = getattr(snowflake_store, method).call_args.args[0]
    assert config.offline_store == SnowflakeOfflineStoreConfig(
        database="db", schema="public"
    )
    assert config.project == mock_repo_config.project
    # The config of the caller stays as it is.
    assert isinstance(mock_repo_config.offline_store, HybridOfflineStoreConfig)
