import asyncio
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional
from unittest.mock import AsyncMock, MagicMock, patch

import pandas as pd
import pytest

from feast import Entity, FeatureStore, FeatureView, Field, OnlineConfig, ValueType
from feast.errors import SequenceReadNotSupported
from feast.infra.contrib.grpc_server import GrpcFeatureServer
from feast.infra.offline_stores.file_source import FileSource
from feast.infra.online_stores.online_store import OnlineStore
from feast.infra.online_stores.sqlite import SqliteOnlineStore, SqliteOnlineStoreConfig
from feast.infra.passthrough_provider import PassthroughProvider
from feast.online_response import OnlineResponse
from feast.protos.feast.serving.ServingService_pb2 import (
    FeatureList,
    GetOnlineFeaturesRequest,
    GetOnlineFeaturesResponse,
)
from feast.protos.feast.types.Value_pb2 import RepeatedValue
from feast.protos.feast.types.Value_pb2 import Value as ValueProto
from feast.repo_config import RepoConfig
from feast.types import Float32, Int64


def _feature_store(tmp_path: Path) -> FeatureStore:
    return FeatureStore(
        config=RepoConfig(
            registry=str(tmp_path / "registry.db"),
            project="online_config_test",
            provider="local",
            online_store=SqliteOnlineStoreConfig(path=str(tmp_path / "online.db")),
            entity_key_serialization_version=3,
        )
    )


def test_apply_persists_updates_and_clears_online_config(tmp_path: Path) -> None:
    store = _feature_store(tmp_path)
    source = FileSource(
        path="events.parquet",
        timestamp_field="event_timestamp",
        created_timestamp_column="created_timestamp",
    )
    entity = Entity(name="event", join_keys=["event_id"], value_type=ValueType.INT64)
    schema = [
        Field(name="event_id", dtype=Int64),
        Field(name="event_value", dtype=Float32),
    ]

    def feature_view(online_config: Optional[OnlineConfig]) -> FeatureView:
        return FeatureView(
            name="events",
            entities=[entity],
            schema=schema,
            source=source,
            online_config=online_config,
        )

    try:
        initial_config = OnlineConfig(
            mode="sequence", max_length=10, write_mode="append"
        )
        store.apply([entity, feature_view(initial_config)])
        assert store.get_feature_view("events").online_config == initial_config
        versions_before_config_update = store.list_feature_view_versions("events")

        updated_config = OnlineConfig(
            mode="sequence",
            max_length=50,
            max_age=timedelta(days=90),
            write_mode="append",
        )
        store.apply([entity, feature_view(updated_config)])
        assert store.get_feature_view("events").online_config == updated_config
        assert (
            store.list_feature_view_versions("events") == versions_before_config_update
        )

        store.apply([entity, feature_view(None)])
        stored = store.get_feature_view("events")
        assert stored.online_config is None
        assert not stored.to_proto().spec.HasField("online_config")
        assert (
            store.list_feature_view_versions("events") == versions_before_config_update
        )
    finally:
        store.teardown()


def test_write_to_online_store_routes_by_write_mode(tmp_path: Path) -> None:
    store = _feature_store(tmp_path)
    source = FileSource(
        path="events.parquet",
        timestamp_field="event_timestamp",
        created_timestamp_column="created_timestamp",
    )
    entity = Entity(name="event", join_keys=["event_id"], value_type=ValueType.INT64)
    schema = [
        Field(name="event_id", dtype=Int64),
        Field(name="event_value", dtype=Float32),
    ]
    append_view = FeatureView(
        name="event_sequence",
        entities=[entity],
        schema=schema,
        source=source,
        online_config=OnlineConfig(mode="sequence", max_length=10, write_mode="append"),
    )
    overwrite_view = FeatureView(
        name="event_latest", entities=[entity], schema=schema, source=source
    )
    now = datetime.now(tz=timezone.utc)
    df = pd.DataFrame(
        {
            "event_id": [1],
            "event_value": [1.0],
            "event_timestamp": [now],
            "created_timestamp": [now],
        }
    )

    try:
        store.apply([entity, append_view, overwrite_view])
        with (
            patch.object(SqliteOnlineStore, "online_append") as online_append,
            patch.object(
                SqliteOnlineStore, "online_append_async", new_callable=AsyncMock
            ) as online_append_async,
            patch.object(SqliteOnlineStore, "online_write_batch") as online_write_batch,
        ):
            store.write_to_online_store("event_sequence", df)
            asyncio.run(store.write_to_online_store_async("event_sequence", df))
            store.write_to_online_store("event_latest", df)

        assert [call.args[1].name for call in online_append.call_args_list] == [
            "event_sequence"
        ]
        assert [call.args[1].name for call in online_append_async.await_args_list] == [
            "event_sequence"
        ]
        assert [call.args[1].name for call in online_write_batch.call_args_list] == [
            "event_latest"
        ]
    finally:
        store.teardown()


def test_get_online_features_reads_sequences(tmp_path: Path) -> None:
    store = _feature_store(tmp_path)
    source = FileSource(path="events.parquet", timestamp_field="event_timestamp")
    entity = Entity(name="event", join_keys=["event_id"], value_type=ValueType.INT64)
    schema = [
        Field(name="event_id", dtype=Int64),
        Field(name="event_value", dtype=Float32),
    ]
    sequence_view = FeatureView(
        name="event_sequence",
        entities=[entity],
        schema=schema,
        source=source,
        online_config=OnlineConfig(mode="sequence", max_length=10, write_mode="append"),
    )
    latest_view = FeatureView(
        name="event_latest", entities=[entity], schema=schema, source=source
    )
    t1 = datetime(2026, 1, 1, tzinfo=timezone.utc)
    t2 = t1 + timedelta(minutes=1)
    events = [
        (t2, {"event_value": ValueProto(float_val=2.0)}),
        (t1, {"event_value": ValueProto(float_val=1.0)}),
    ]

    def read_sequence(config, table, entity_keys, requested_features, limit, **_):
        return [
            events[:limit] if key.entity_values[0].int64_val == 1 else []
            for key in entity_keys
        ]

    try:
        store.apply([entity, sequence_view, latest_view])
        with patch.object(
            SqliteOnlineStore, "online_read_sequence", side_effect=read_sequence
        ) as online_read_sequence:
            sequences = store.get_online_features(
                features=["event_sequence:event_value"],
                entity_rows=[{"event_id": 1}, {"event_id": 2}],
                sequence_length=2,
                sequence_order="asc",
            ).to_dict()
            latest = store.get_online_features(
                features=["event_sequence:event_value"],
                entity_rows=[{"event_id": 1}],
            ).to_dict()
            mixed = store.get_online_features(
                features=["event_sequence:event_value", "event_latest:event_value"],
                entity_rows=[{"event_id": 1}],
                sequence_length=2,
                full_feature_names=True,
            ).to_dict()

        assert sequences == {
            "event_id": [1, 2],
            "event_value": [[2.0, 1.0], None],
            "event_value__timestamps": [[t2, t1], None],
        }
        assert latest == {"event_id": [1], "event_value": [2.0]}
        assert online_read_sequence.call_args_list[0].kwargs["order"] == "asc"
        assert online_read_sequence.call_args_list[1].kwargs["limit"] == 1
        assert mixed == {
            "event_id": [1],
            "event_sequence__event_value": [[2.0, 1.0]],
            "event_sequence__event_value__timestamps": [[t2, t1]],
            "event_latest__event_value": [None],
        }

        with pytest.raises(SequenceReadNotSupported, match="event_latest"):
            store.get_online_features(
                features=["event_latest:event_value"],
                entity_rows=[{"event_id": 1}],
                sequence_length=2,
            )
    finally:
        store.teardown()


def test_get_online_features_keeps_previous_extension_signature(
    tmp_path: Path,
) -> None:
    store = _feature_store(tmp_path)
    entity = Entity(name="event", join_keys=["event_id"], value_type=ValueType.INT64)
    view = FeatureView(
        name="event_latest",
        entities=[entity],
        schema=[
            Field(name="event_id", dtype=Int64),
            Field(name="event_value", dtype=Float32),
        ],
        source=FileSource(path="events.parquet", timestamp_field="event_timestamp"),
    )

    # get_online_features as providers and online stores wrote it before the
    # sequence arguments existed.
    def previous_provider(
        self,
        config,
        features,
        entity_rows,
        registry,
        project,
        full_feature_names=False,
        include_feature_view_version_metadata=False,
    ):
        return OnlineResponse(GetOnlineFeaturesResponse())

    def previous_online_store(
        self,
        config,
        features,
        entity_rows,
        registry,
        project,
        full_feature_names=False,
        include_feature_view_version_metadata=False,
    ):
        return OnlineStore.get_online_features(
            self, config, features, entity_rows, registry, project
        )

    try:
        store.apply([entity, view])
        with patch.object(
            PassthroughProvider, "get_online_features", previous_provider
        ):
            store.get_online_features(
                features=["event_latest:event_value"],
                entity_rows=[{"event_id": 1}],
            )
            # gRPC clients that predate the sequence fields send sequence_length 0.
            with patch("feast.infra.contrib.grpc_server.threading.Timer"):
                grpc_server = GrpcFeatureServer(store)
            grpc_server.GetOnlineFeatures(
                GetOnlineFeaturesRequest(
                    features=FeatureList(val=["event_latest:event_value"]),
                    entities={"event_id": RepeatedValue(val=[ValueProto(int64_val=1)])},
                ),
                MagicMock(),
            )
        with patch.object(
            SqliteOnlineStore, "get_online_features", previous_online_store
        ):
            response = store.get_online_features(
                features=["event_latest:event_value"],
                entity_rows=[{"event_id": 1}],
            )
        assert response.to_dict() == {"event_id": [1], "event_value": [None]}
    finally:
        store.teardown()
