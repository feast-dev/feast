import logging
from dataclasses import dataclass
from datetime import datetime
from typing import Dict, List
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from feast import utils
from feast.feature_store import FeatureStore
from feast.protos.feast.types.Value_pb2 import Value


@dataclass
class MockFeatureViewProjection:
    join_key_map: Dict[str, str]


@dataclass
class MockFeatureView:
    name: str
    entities: List[str]
    projection: MockFeatureViewProjection


def test_get_unique_entities_success():
    entity_values = {
        "entity_1": [Value(int64_val=1), Value(int64_val=2), Value(int64_val=1)],
        "entity_2": [
            Value(string_val="1"),
            Value(string_val="2"),
            Value(string_val="1"),
        ],
        "entity_3": [Value(int64_val=8), Value(int64_val=9), Value(int64_val=10)],
    }

    entity_name_to_join_key_map = {"entity_1": "entity_1", "entity_2": "entity_2"}

    fv = MockFeatureView(
        name="fv_1",
        entities=["entity_1", "entity_2"],
        projection=MockFeatureViewProjection(join_key_map={}),
    )

    unique_entities, indexes, output_len = utils._get_unique_entities(
        table=fv,
        join_key_values=entity_values,
        entity_name_to_join_key_map=entity_name_to_join_key_map,
    )
    expected_entities = (
        {"entity_1": Value(int64_val=1), "entity_2": Value(string_val="1")},
        {"entity_1": Value(int64_val=2), "entity_2": Value(string_val="2")},
    )
    expected_indexes = ([0, 2], [1])

    assert unique_entities == expected_entities
    assert indexes == expected_indexes
    assert output_len == 3


@pytest.mark.parametrize(
    "entity_row",
    [{"target_user_id": 2, "user_id": 1}, {"user_id": 1, "target_user_id": 2}],
)
def test_get_unique_entities_respects_join_key_alias(
    entity_row: Dict[str, int],
) -> None:
    from feast import Entity, FeatureView, ValueType

    user = Entity(name="user", join_keys=["user_id"], value_type=ValueType.INT64)
    profiles = FeatureView(name="profiles", entities=[user])
    target = profiles.with_name("target").with_join_key_map(
        {"user_id": "target_user_id"}
    )
    entity_map = {"user": "user_id", "target_user_id": "target_user_id"}
    values = {key: [Value(int64_val=value)] for key, value in entity_row.items()}

    original_keys, _, _ = utils._get_unique_entities(profiles, values, entity_map)
    target_keys, _, _ = utils._get_unique_entities(target, values, entity_map)

    assert original_keys == ({"user_id": Value(int64_val=1)},)
    assert target_keys == ({"user_id": Value(int64_val=2)},)


def test_get_unique_entities_missing_join_key_success():
    """
    Tests that _get_unique_entities raises a KeyError when a required join key is missing.
    """
    # Here, we omit the required key for "entity_1"
    entity_values = {
        "entity_2": [
            Value(string_val="1"),
            Value(string_val="2"),
            Value(string_val="1"),
        ],
    }

    entity_name_to_join_key_map = {"entity_1": "entity_1", "entity_2": "entity_2"}

    fv = MockFeatureView(
        name="fv_1",
        entities=["entity_1", "entity_2"],
        projection=MockFeatureViewProjection(join_key_map={}),
    )

    unique_entities, indexes, output_len = utils._get_unique_entities(
        table=fv,
        join_key_values=entity_values,
        entity_name_to_join_key_map=entity_name_to_join_key_map,
    )
    expected_entities = (
        {"entity_2": Value(string_val="1")},
        {"entity_2": Value(string_val="2")},
    )
    expected_indexes = ([0, 2], [1])

    assert unique_entities == expected_entities
    assert indexes == expected_indexes
    assert output_len == 3
    # We're not say anything about the entity_1 missing from the unique_entities list
    assert "entity_1" not in [entity.keys() for entity in unique_entities]


def test_get_unique_entities_missing_all_join_keys_error():
    """
    Tests that _get_unique_entities raises a KeyError when all required join keys are missing.
    """
    entity_values_not_in_feature_view = {
        "entity_3": [Value(string_val="3")],
    }
    entity_name_to_join_key_map = {
        "entity_1": "entity_1",
        "entity_2": "entity_2",
        "entity_3": "entity_3",
    }

    fv = MockFeatureView(
        name="fv_1",
        entities=["entity_1", "entity_2"],
        projection=MockFeatureViewProjection(join_key_map={}),
    )

    with pytest.raises(KeyError) as excinfo:
        utils._get_unique_entities(
            table=fv,
            join_key_values=entity_values_not_in_feature_view,
            entity_name_to_join_key_map=entity_name_to_join_key_map,
        )

    error_message = str(excinfo.value)
    assert (
        "Missing join key values for keys: ['entity_1', 'entity_2', 'entity_3']"
        in error_message
    )
    assert (
        "No values provided for keys: ['entity_1', 'entity_2', 'entity_3']"
        in error_message
    )
    assert "Provided join_key_values: ['entity_3']" in error_message


def test_write_to_offline_store_resolves_feature_view_with_single_lookup():
    """``write_to_offline_store`` must resolve the feature view with a single
    registry lookup via ``get_any_feature_view`` rather than the legacy
    per-type try/except chain.

    The old chain called ``get_stream_feature_view`` first, so the common plain
    ``FeatureView`` always paid a guaranteed-miss lookup before the one that
    could succeed. On a ``RemoteRegistry`` each miss is a wasted gRPC round-trip
    on this per-batch write path (#6671).
    """
    store = FeatureStore.__new__(FeatureStore)

    feature_view = MagicMock()
    feature_view.name = "driver_hourly_stats"
    feature_view.batch_source = MagicMock()

    registry = MagicMock()
    registry.get_any_feature_view.return_value = feature_view
    store._registry = registry

    current_project = MagicMock()
    current_project.get.return_value = "test_project"
    store._current_project = current_project
    store.config = MagicMock()

    provider = MagicMock()
    provider.get_table_column_names_and_types_from_data_source.return_value = [
        ("driver_id", "INT64"),
    ]

    df = pd.DataFrame({"driver_id": [1, 2, 3]})

    with patch.object(FeatureStore, "_get_provider", return_value=provider):
        store.write_to_offline_store("driver_hourly_stats", df, reorder_columns=False)

    # A single unified lookup, with the default allow_registry_cache=True
    # forwarded as allow_cache.
    registry.get_any_feature_view.assert_called_once_with(
        "driver_hourly_stats", "test_project", allow_cache=True
    )
    # None of the legacy per-type getters are used, so there is no
    # guaranteed-miss lookup before the real one.
    registry.get_stream_feature_view.assert_not_called()
    registry.get_feature_view.assert_not_called()
    registry.get_label_view.assert_not_called()

    provider.ingest_df_to_offline_store.assert_called_once()


def test_write_to_offline_store_does_not_write_the_dataframe_index() -> None:
    """A dataframe with a non-default index, such as one left by filtering rows,
    must reach the offline store with only the batch source columns, not an
    extra ``__index_level_0__`` column for its index."""
    store = FeatureStore.__new__(FeatureStore)

    feature_view = MagicMock()
    feature_view.name = "driver_hourly_stats"
    feature_view.batch_source = MagicMock()

    registry = MagicMock()
    registry.get_any_feature_view.return_value = feature_view
    store._registry = registry

    current_project = MagicMock()
    current_project.get.return_value = "test_project"
    store._current_project = current_project
    store.config = MagicMock()

    provider = MagicMock()
    provider.get_table_column_names_and_types_from_data_source.return_value = [
        ("driver_id", "INT64"),
        ("conv_rate", "DOUBLE"),
    ]

    df = pd.DataFrame({"driver_id": [1, 2, 3], "conv_rate": [0.1, 0.2, 0.3]})
    df = df[df["driver_id"] > 1]

    with patch.object(FeatureStore, "_get_provider", return_value=provider):
        store.write_to_offline_store("driver_hourly_stats", df)

    _, table = provider.ingest_df_to_offline_store.call_args.args
    assert table.column_names == ["driver_id", "conv_rate"]
    assert table.column("driver_id").to_pylist() == [2, 3]


def test_materialize_odfv_reports_skips_through_the_logger(caplog, capsys):
    """``_materialize_odfv`` must report a skipped materialization via the logger.

    The method gives up on five different conditions and returns without materializing
    anything. Those messages went to stdout with a hand-rolled ``[WARNING]`` prefix, so a
    user's logging configuration could not silence, redirect or capture them, and nothing
    about the skip reached the log.
    """
    store = FeatureStore.__new__(FeatureStore)

    feature_view = MagicMock()
    feature_view.name = "driver_hourly_stats_odfv"
    feature_view.source_feature_view_projections = {}

    with caplog.at_level(logging.WARNING, logger="feast.feature_store"):
        store._materialize_odfv(
            feature_view,
            start_date=datetime(2024, 1, 1),
            end_date=datetime(2024, 1, 2),
            full_feature_names=False,
        )

    assert "No source feature views found" in caplog.text
    assert capsys.readouterr().out == ""


def test_get_historical_features_non_entity_default_end_date_is_utc(tmp_path):
    """With entity_df=None and no end_date, the end bound handed to the provider
    must be the current time in UTC. Offline stores read a naive datetime as UTC
    (utils.make_tzaware), so a naive local value shifts the window by the host offset."""
    from datetime import datetime, timedelta, timezone

    from feast import Entity, FeatureView, Field, FileSource
    from feast.infra.offline_stores.dask import DaskOfflineStoreConfig
    from feast.infra.online_stores.sqlite import SqliteOnlineStoreConfig
    from feast.repo_config import RepoConfig
    from feast.types import Int64

    store = FeatureStore(
        config=RepoConfig(
            project="non_entity_default_end_date",
            registry=str(tmp_path / "registry.db"),
            provider="local",
            entity_key_serialization_version=3,
            offline_store=DaskOfflineStoreConfig(),
            online_store=SqliteOnlineStoreConfig(path=str(tmp_path / "online.db")),
        )
    )
    driver = Entity(name="driver", join_keys=["driver_id"])
    driver_stats = FeatureView(
        name="driver_stats",
        entities=[driver],
        ttl=timedelta(days=1),
        schema=[Field(name="driver_id", dtype=Int64), Field(name="value", dtype=Int64)],
        source=FileSource(
            path=str(tmp_path / "driver_stats.parquet"),
            timestamp_field="event_timestamp",
        ),
    )
    store.apply([driver, driver_stats])

    provider = MagicMock()
    before = datetime.now(timezone.utc)
    with patch.object(FeatureStore, "_get_provider", return_value=provider):
        store.get_historical_features(entity_df=None, features=["driver_stats:value"])
    after = datetime.now(timezone.utc)

    end_date = provider.get_historical_features.call_args.kwargs["end_date"]
    assert end_date.utcoffset() == timedelta(0)
    assert before <= utils.make_tzaware(end_date) <= after


def _local_store_with_one_feature_view(tmp_path):
    from datetime import timedelta

    from feast import Entity, FeatureView, Field, FileSource
    from feast.infra.offline_stores.dask import DaskOfflineStoreConfig
    from feast.infra.online_stores.sqlite import SqliteOnlineStoreConfig
    from feast.repo_config import RepoConfig
    from feast.types import Int64
    from feast.value_type import ValueType

    now = utils._utc_now().replace(microsecond=0)
    pd.DataFrame(
        {
            "driver_id": [1001, 1002],
            "value": [1, 2],
            "event_timestamp": [now - timedelta(hours=2), now - timedelta(hours=1)],
        }
    ).to_parquet(tmp_path / "driver_stats.parquet")

    store = FeatureStore(
        config=RepoConfig(
            project="materialize_logging",
            registry=str(tmp_path / "registry.db"),
            provider="local",
            entity_key_serialization_version=3,
            offline_store=DaskOfflineStoreConfig(),
            online_store=SqliteOnlineStoreConfig(path=str(tmp_path / "online.db")),
        )
    )
    driver = Entity(name="driver", join_keys=["driver_id"], value_type=ValueType.INT64)
    driver_stats = FeatureView(
        name="driver_stats",
        entities=[driver],
        ttl=timedelta(days=1),
        schema=[Field(name="driver_id", dtype=Int64), Field(name="value", dtype=Int64)],
        source=FileSource(
            path=str(tmp_path / "driver_stats.parquet"),
            timestamp_field="event_timestamp",
        ),
    )
    store.apply([driver, driver_stats])
    return store, now


def test_materialize_logs_progress_instead_of_printing(tmp_path, caplog, capsys):
    from datetime import timedelta

    store, now = _local_store_with_one_feature_view(tmp_path)
    capsys.readouterr()

    with caplog.at_level(logging.INFO, logger="feast.feature_store"):
        store.materialize(start_date=now - timedelta(days=1), end_date=now)

    messages = [
        r.getMessage() for r in caplog.records if r.name == "feast.feature_store"
    ]
    assert any(
        m.startswith("Materializing 1 feature views from ")
        and m.endswith(" into the sqlite online store.")
        for m in messages
    ), messages
    assert "driver_stats:" in messages
    assert all(
        r.levelno == logging.INFO
        for r in caplog.records
        if r.getMessage().startswith("Materializing ")
    )
    assert capsys.readouterr().out == ""


def test_materialize_incremental_logs_progress_instead_of_printing(
    tmp_path, caplog, capsys
):
    store, now = _local_store_with_one_feature_view(tmp_path)
    capsys.readouterr()

    with caplog.at_level(logging.INFO, logger="feast.feature_store"):
        store.materialize_incremental(end_date=now)

    messages = [
        r.getMessage() for r in caplog.records if r.name == "feast.feature_store"
    ]
    assert any(
        m.startswith("Materializing 1 feature views to ")
        and m.endswith(" into the sqlite online store.")
        for m in messages
    ), messages
    assert any(
        m.startswith("driver_stats from ") and m.endswith(":") for m in messages
    ), messages
    assert all(
        r.levelno == logging.INFO
        for r in caplog.records
        if r.getMessage().startswith(("Materializing ", "driver_stats"))
    )
    assert capsys.readouterr().out == ""
