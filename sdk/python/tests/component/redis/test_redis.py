import asyncio
import struct
import sys
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import List, Tuple, Union
from unittest.mock import AsyncMock, MagicMock, patch
from unittest.mock import call as mock_call

import pandas as pd
import pytest
from google.protobuf.timestamp_pb2 import Timestamp

from feast import (
    Entity,
    FeatureStore,
    FeatureView,
    Field,
    FileSource,
    OnlineConfig,
    PushSource,
    RepoConfig,
)
from feast.aggregation import Aggregation
from feast.errors import FeastExtrasDependencyImportError
from feast.infra.key_encoding_utils import serialize_entity_key
from feast.infra.online_stores.helpers import _mmh3, _redis_key
from feast.infra.online_stores.redis import (
    GlideReadFrom,
    RedisClient,
    RedisOnlineStore,
    RedisOnlineStoreConfig,
    RedisType,
    _glide_client_config,
    _glide_hmget_batch,
    _load_glide_sync,
)
from feast.protos.feast.types.EntityKey_pb2 import EntityKey as EntityKeyProto
from feast.protos.feast.types.Value_pb2 import Map as MapProto
from feast.protos.feast.types.Value_pb2 import Value as ValueProto
from feast.stream_feature_view import StreamFeatureView
from feast.types import Float64, Int32


@pytest.fixture
def redis_online_store() -> RedisOnlineStore:
    return RedisOnlineStore()


@pytest.fixture
def repo_config():
    return RepoConfig(
        provider="local",
        project="test",
        entity_key_serialization_version=3,
        registry="dummy_registry.db",
    )


@pytest.fixture
def feature_view():
    file_source = FileSource(name="my_file_source", path="test.parquet")
    entity = Entity(name="entity", join_keys=["entity"])
    feature_view = FeatureView(
        name="feature_view_1",
        entities=[entity],
        schema=[
            Field(name="feature_10", dtype=Int32),
            Field(name="feature_11", dtype=Int32),
            Field(name="feature_12", dtype=Int32),
        ],
        source=file_source,
    )
    return feature_view


def test_generate_entity_redis_keys(redis_online_store: RedisOnlineStore, repo_config):
    entity_keys = [
        EntityKeyProto(join_keys=["entity"], entity_values=[ValueProto(int32_val=1)]),
    ]

    actual = redis_online_store._generate_redis_keys_for_entities(
        repo_config, entity_keys
    )
    expected = [
        b"\x01\x00\x00\x00\x02\x00\x00\x00\x06\x00\x00\x00entity\x03\x00\x00\x00\x04\x00\x00\x00\x01\x00\x00\x00test"
    ]
    assert actual == expected


def test_generate_hset_keys_for_features(
    redis_online_store: RedisOnlineStore, feature_view
):
    actual = redis_online_store._generate_hset_keys_for_features(feature_view)
    expected = (
        ["feature_10", "feature_11", "feature_12", "_ts:feature_view_1"],
        [b"&m_9", b"\xc37\x9a\xbf", b"wr\xb5d", "_ts:feature_view_1"],
    )
    assert actual == expected


def test_generate_hset_keys_for_features_with_requested_features(
    redis_online_store: RedisOnlineStore, feature_view
):
    actual = redis_online_store._generate_hset_keys_for_features(
        feature_view=feature_view, requested_features=["my-feature-view:feature1"]
    )
    expected = (
        ["my-feature-view:feature1", "_ts:feature_view_1"],
        [b"Si\x86J", "_ts:feature_view_1"],
    )
    assert actual == expected


def test_convert_redis_values_to_protobuf(
    redis_online_store: RedisOnlineStore, feature_view
):
    requested_features = [
        "feature_view_1:feature_10",
        "feature_view_1:feature_11",
        "_ts:feature_view_1",
    ]
    values = [
        [
            ValueProto(int32_val=1).SerializeToString(),
            ValueProto(int32_val=2).SerializeToString(),
            Timestamp().SerializeToString(),
        ]
    ]

    features = redis_online_store._convert_redis_values_to_protobuf(
        redis_values=values,
        feature_view=feature_view.name,
        requested_features=requested_features,
    )
    assert isinstance(features, list)
    assert len(features) == 1

    timestamp, features = features[0]
    assert features["feature_view_1:feature_10"].int32_val == 1
    assert features["feature_view_1:feature_11"].int32_val == 2


def test_get_features_for_entity(redis_online_store: RedisOnlineStore, feature_view):
    requested_features = [
        "feature_view_1:feature_10",
        "feature_view_1:feature_11",
        "_ts:feature_view_1",
    ]
    values = [
        ValueProto(int32_val=1).SerializeToString(),
        ValueProto(int32_val=2).SerializeToString(),
        Timestamp().SerializeToString(),
    ]

    timestamp, features = redis_online_store._get_features_for_entity(
        values=values,
        feature_view=feature_view.name,
        requested_features=requested_features,
    )
    assert "feature_view_1:feature_10" in features
    assert "feature_view_1:feature_11" in features
    assert features["feature_view_1:feature_10"].int32_val == 1
    assert features["feature_view_1:feature_11"].int32_val == 2


def test_get_features_for_entity_with_memoryview(
    redis_online_store: RedisOnlineStore, feature_view
):
    """Test that _get_features_for_entity handles memoryview inputs correctly.

    Redis may return memoryview objects instead of bytes in some cases.
    The optimized code should handle both without unnecessary conversions.
    """
    requested_features = [
        "feature_view_1:feature_10",
        "feature_view_1:feature_11",
        "_ts:feature_view_1",
    ]
    # Create memoryview objects to simulate redis returning memoryview
    val1_bytes = ValueProto(int32_val=100).SerializeToString()
    val2_bytes = ValueProto(int32_val=200).SerializeToString()
    ts_bytes = Timestamp(seconds=1234567890, nanos=123456789).SerializeToString()

    values = [
        memoryview(val1_bytes),
        memoryview(val2_bytes),
        memoryview(ts_bytes),
    ]

    timestamp, features = redis_online_store._get_features_for_entity(
        values=values,
        feature_view=feature_view.name,
        requested_features=requested_features,
    )
    assert features["feature_view_1:feature_10"].int32_val == 100
    assert features["feature_view_1:feature_11"].int32_val == 200
    assert timestamp is not None


def test_get_features_for_entity_with_none_values(
    redis_online_store: RedisOnlineStore, feature_view
):
    """Test that _get_features_for_entity handles None values correctly."""
    requested_features = [
        "feature_view_1:feature_10",
        "feature_view_1:feature_11",
        "_ts:feature_view_1",
    ]
    values = [
        ValueProto(int32_val=1).SerializeToString(),
        None,  # Missing feature value
        Timestamp().SerializeToString(),
    ]

    timestamp, features = redis_online_store._get_features_for_entity(
        values=values,
        feature_view=feature_view.name,
        requested_features=requested_features,
    )
    assert features["feature_view_1:feature_10"].int32_val == 1
    # None value should result in empty ValueProto
    assert features["feature_view_1:feature_11"].WhichOneof("val") is None


def test_convert_redis_values_to_protobuf_multiple_entities(
    redis_online_store: RedisOnlineStore, feature_view
):
    """Test batch conversion with multiple entities."""
    requested_features = [
        "feature_view_1:feature_10",
        "feature_view_1:feature_11",
        "_ts:feature_view_1",
    ]
    # Multiple entity values
    values = [
        [
            ValueProto(int32_val=1).SerializeToString(),
            ValueProto(int32_val=2).SerializeToString(),
            Timestamp(seconds=1000).SerializeToString(),
        ],
        [
            ValueProto(int32_val=10).SerializeToString(),
            ValueProto(int32_val=20).SerializeToString(),
            Timestamp(seconds=2000).SerializeToString(),
        ],
        [
            ValueProto(int32_val=100).SerializeToString(),
            ValueProto(int32_val=200).SerializeToString(),
            Timestamp(seconds=3000).SerializeToString(),
        ],
    ]

    results = redis_online_store._convert_redis_values_to_protobuf(
        redis_values=values,
        feature_view=feature_view.name,
        requested_features=requested_features,
    )

    assert len(results) == 3
    assert results[0][1]["feature_view_1:feature_10"].int32_val == 1
    assert results[1][1]["feature_view_1:feature_10"].int32_val == 10
    assert results[2][1]["feature_view_1:feature_10"].int32_val == 100


def test_get_features_for_entity_with_all_none_values(
    redis_online_store: RedisOnlineStore, feature_view
):
    """Test that None feature values result in empty ValueProto objects."""
    requested_features = [
        "feature_view_1:feature_10",
        "_ts:feature_view_1",
    ]
    # All None values except timestamp
    values = [
        None,
        Timestamp().SerializeToString(),
    ]

    timestamp, features = redis_online_store._get_features_for_entity(
        values=values,
        feature_view=feature_view.name,
        requested_features=requested_features,
    )
    # Even with None value, an empty ValueProto is created
    assert features is not None
    assert "feature_view_1:feature_10" in features
    assert features["feature_view_1:feature_10"].WhichOneof("val") is None


def _make_pipe_mock(hkeys_results):
    """Return a MagicMock pipeline whose execute() yields hkeys_results then does nothing."""
    pipe = MagicMock()
    pipe.__enter__ = MagicMock(return_value=pipe)
    pipe.__exit__ = MagicMock(return_value=False)
    pipe.execute = MagicMock(side_effect=[hkeys_results, None])
    return pipe


@pytest.fixture
def entity_hash_keys(repo_config: RepoConfig, feature_view: FeatureView) -> List[bytes]:
    return [
        _redis_key(
            repo_config.project,
            EntityKeyProto(
                join_keys=feature_view.join_keys,
                entity_values=[ValueProto(int32_val=value)],
            ),
        )
        for value in (1, 2)
    ]


def test_delete_table_does_not_call_hgetall(
    redis_online_store: RedisOnlineStore,
    repo_config: RepoConfig,
    feature_view: FeatureView,
    entity_hash_keys: List[bytes],
):
    """delete_table must not call hgetall directly (old N+1 pattern)."""
    fv_name = feature_view.name
    fv_bytes = fv_name.encode("utf8")

    mock_client = MagicMock()
    mock_client.scan_iter.side_effect = [iter(entity_hash_keys), iter(())]

    pipe = _make_pipe_mock(
        [
            [b"_ts:" + fv_bytes],  # key1: only this FV → DEL
            [b"_ts:" + fv_bytes, b"_ts:other_fv"],  # key2: shared → HDEL
        ]
    )
    mock_client.pipeline.return_value = pipe

    with patch.object(redis_online_store, "_get_client", return_value=mock_client):
        redis_online_store.delete_table(repo_config, feature_view)

    mock_client.hgetall.assert_not_called()
    # Two pipeline context managers: one for hkeys, one for deletions
    assert mock_client.pipeline.call_count == 2
    # hkeys was queued for both keys
    assert pipe.hkeys.call_count == 2


def test_delete_table_skips_unrelated_keys(
    redis_online_store: RedisOnlineStore,
    repo_config: RepoConfig,
    feature_view: FeatureView,
    entity_hash_keys: List[bytes],
):
    """delete_table must not issue delete/hdel for keys that don't have this FV."""
    mock_client = MagicMock()
    mock_client.scan_iter.side_effect = [iter(entity_hash_keys[:1]), iter(())]

    pipe = _make_pipe_mock(
        [
            [b"_ts:other_fv"],  # key1 belongs to a different FV → skip
        ]
    )
    mock_client.pipeline.return_value = pipe

    with patch.object(redis_online_store, "_get_client", return_value=mock_client):
        redis_online_store.delete_table(repo_config, feature_view)

    pipe.hkeys.assert_called_once_with(entity_hash_keys[0])
    pipe.delete.assert_not_called()
    pipe.hdel.assert_not_called()


def test_delete_table_no_keys_skips_pipelines(
    redis_online_store: RedisOnlineStore, repo_config, feature_view
):
    """When scan finds no keys, no pipeline should be opened."""
    mock_client = MagicMock()
    mock_client.scan_iter.return_value = iter([])

    with patch.object(redis_online_store, "_get_client", return_value=mock_client):
        redis_online_store.delete_table(repo_config, feature_view)

    mock_client.pipeline.assert_not_called()


@pytest.mark.parametrize("version", [2, 3])
@pytest.mark.parametrize("cleanup", ["apply", "teardown"])
def test_cleanup_only_queues_commands_for_the_configured_project(
    redis_online_store: RedisOnlineStore,
    feature_view: FeatureView,
    version: int,
    cleanup: str,
) -> None:
    config = RepoConfig(
        provider="local",
        project="prod",
        registry="dummy_registry.db",
        online_store={"type": "redis", "connection_string": "localhost:6379"},
        entity_key_serialization_version=version,
    )
    values = [
        ValueProto(string_val="région"),
        ValueProto(int64_val=2**40),
        ValueProto(int32_val=-123),
        ValueProto(bytes_val=b"\x00\xffprod"),
        ValueProto(unix_timestamp_val=1758823656),
        ValueProto(uuid_val="a8098c1a-f86e-41da-bd1a-00112444be1e"),
        ValueProto(time_uuid_val="cdb68c00-22c9-11ef-9262-0242ac120002"),
    ]
    feature_view.entity_columns = [
        Field(name=f"entity_{i}", dtype=Int32) for i in reversed(range(len(values)))
    ]
    entity = EntityKeyProto(join_keys=feature_view.join_keys, entity_values=values)
    encoded_entity = serialize_entity_key(entity, version)
    entity.entity_values[-1].time_uuid_val = ""
    encoded_shared_entity = serialize_entity_key(entity, version)

    owned = encoded_entity + b"prod"
    owned_shared = encoded_shared_entity + b"prod"
    other_project = encoded_entity + b"team_a_prod"
    other_project_shared = encoded_shared_entity + b"team_a_prod"
    malformed = encoded_entity[:-1] + b"prod"
    candidates = [owned, owned_shared, other_project, other_project_shared, malformed]

    client = MagicMock()
    client.scan_iter.side_effect = [iter(candidates), iter(())]
    timestamp_field = f"_ts:{feature_view.name}".encode()
    fields = [[timestamp_field], [timestamp_field, b"_ts:other_fv"]]
    pipe = _make_pipe_mock(fields * 2 + [[timestamp_field]])
    client.pipeline.return_value = pipe

    with patch.object(redis_online_store, "_get_client", return_value=client):
        if cleanup == "apply":
            redis_online_store.update(config, [feature_view], [], [], [], partial=False)
        else:
            redis_online_store.teardown(config, [feature_view], [])

    if cleanup == "apply":
        assert pipe.delete.call_args_list == [mock_call(owned)]
        feature_fields = [
            _mmh3(f"{feature_view.name}:{feature.name}")
            for feature in feature_view.features
        ]
        pipe.hdel.assert_called_once_with(
            owned_shared, *feature_fields, timestamp_field
        )
        assert pipe.hkeys.call_args_list == [mock_call(owned), mock_call(owned_shared)]
    else:
        assert pipe.delete.call_args_list == [mock_call(owned), mock_call(owned_shared)]
        pipe.hdel.assert_not_called()


def test_cleanup_scan_escapes_literal_glob_characters(
    redis_online_store: RedisOnlineStore,
    repo_config: RepoConfig,
    feature_view: FeatureView,
) -> None:
    # model_copy also exercises scan escaping when project validation is bypassed.
    config = repo_config.model_copy(update={"project": "prod*?[]\\"})
    feature_view.entity_columns = [Field(name="entity*?[]\\", dtype=Int32)]
    client = MagicMock()
    client.scan_iter.side_effect = [iter(()), iter(())]

    with patch.object(redis_online_store, "_get_client", return_value=client):
        redis_online_store.teardown(config, [feature_view], [])

    assert client.scan_iter.call_args_list == [
        mock_call(
            struct.pack("<3I", 1, 2, len("entity*?[]\\"))
            + b"entity\\*\\?\\[\\]\\\\*prod\\*\\?\\[\\]\\\\"
        ),
        mock_call(b"seq:prod\\*\\?\\[\\]\\\\:feature_view_1:*"),
    ]


def test_skip_dedup_default_is_false():
    """skip_dedup must default to False for backward compatibility."""
    cfg = RedisOnlineStoreConfig()
    assert cfg.skip_dedup is False


def test_skip_dedup_can_be_enabled():
    """skip_dedup can be set to True via config."""
    cfg = RedisOnlineStoreConfig(skip_dedup=True)
    assert cfg.skip_dedup is True


def test_online_write_batch_skip_dedup_single_pipeline(
    redis_online_store: RedisOnlineStore, repo_config, feature_view
):
    """When skip_dedup=True, online_write_batch must use exactly 1 pipeline execution
    (no initial timestamp read pipeline)."""
    online_store_cfg = RedisOnlineStoreConfig(skip_dedup=True)
    config = RepoConfig(
        provider="local",
        project="test",
        entity_key_serialization_version=3,
        registry="dummy_registry.db",
        online_store=online_store_cfg,
    )

    mock_client = MagicMock()
    pipe = MagicMock()
    pipe.__enter__ = MagicMock(return_value=pipe)
    pipe.__exit__ = MagicMock(return_value=False)
    pipe.execute.return_value = []
    mock_client.pipeline.return_value = pipe

    data = [
        (
            EntityKeyProto(
                join_keys=["entity"], entity_values=[ValueProto(int32_val=1)]
            ),
            {"feature_10": ValueProto(int32_val=100)},
            datetime.now(tz=timezone.utc),
            None,
        )
    ]

    with patch.object(redis_online_store, "_get_client", return_value=mock_client):
        redis_online_store.online_write_batch(config, feature_view, data, progress=None)

    # Only 1 pipeline context opened (no read pipeline for timestamps)
    assert mock_client.pipeline.call_count == 1
    # No hmget (timestamp reads) issued
    pipe.hmget.assert_not_called()
    # hset was called to write the data
    pipe.hset.assert_called_once()


def test_online_write_batch_with_dedup_uses_two_pipelines(
    redis_online_store: RedisOnlineStore, feature_view
):
    """When skip_dedup=False (default), online_write_batch reads timestamps first
    then writes in the same pipeline context (hmget + hset in one `with` block)."""
    config = RepoConfig(
        provider="local",
        project="test",
        entity_key_serialization_version=3,
        registry="dummy_registry.db",
        online_store=RedisOnlineStoreConfig(),  # default: skip_dedup=False
    )

    mock_client = MagicMock()
    pipe = MagicMock()
    pipe.__enter__ = MagicMock(return_value=pipe)
    pipe.__exit__ = MagicMock(return_value=False)
    # hmget returns a list per field queried; execute() returns one list per pipeline command.
    # For one entity querying one ts_key: [[None]] (one hmget result, value is None)
    pipe.execute.side_effect = [[[None]], []]
    mock_client.pipeline.return_value = pipe

    data = [
        (
            EntityKeyProto(
                join_keys=["entity"], entity_values=[ValueProto(int32_val=1)]
            ),
            {"feature_10": ValueProto(int32_val=100)},
            datetime.now(tz=timezone.utc),
            None,
        )
    ]

    with patch.object(redis_online_store, "_get_client", return_value=mock_client):
        redis_online_store.online_write_batch(config, feature_view, data, progress=None)

    # pipeline context opened once (both read and write phases use the same `with` block)
    assert mock_client.pipeline.call_count == 1
    # hmget was issued for the timestamp check
    pipe.hmget.assert_called_once()


def _dedup_config():
    return RepoConfig(
        provider="local",
        project="test",
        entity_key_serialization_version=3,
        registry="dummy_registry.db",
        online_store=RedisOnlineStoreConfig(),  # default: skip_dedup=False
    )


def _single_entity_batch(timestamps_and_values):
    """Build a write batch for one entity key, one row per (timestamp, value) pair."""
    entity_key = EntityKeyProto(
        join_keys=["entity"], entity_values=[ValueProto(int32_val=1)]
    )
    return [
        (entity_key, {"feature_10": ValueProto(int32_val=value)}, timestamp, None)
        for timestamp, value in timestamps_and_values
    ]


def _written_feature_values(hset_calls, feature_view_name, feature_name):
    """Extract the serialized feature value from each queued hset call."""
    f_key = _mmh3(f"{feature_view_name}:{feature_name}")
    return [call.kwargs["mapping"][f_key] for call in hset_calls]


@pytest.mark.parametrize(
    "order",
    ["descending", "ascending", "unordered"],
    ids=["descending", "ascending", "unordered"],
)
def test_online_write_batch_keeps_latest_event_time_within_batch(
    redis_online_store: RedisOnlineStore, feature_view, order
):
    """A batch containing several rows for one entity key must leave the value
    belonging to the latest event timestamp in the store, whatever order the rows
    arrive in.

    Regression test for #5163: previous timestamps were read once up front, so rows
    sharing an entity key all compared against the same pre-batch snapshot and could
    not see each other. Every row passed the staleness guard and the last row queued
    won, so a reverse-chronological batch stored the *oldest* value.
    """
    t1 = datetime(2024, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
    t2 = t1 + timedelta(seconds=5)
    t3 = t2 + timedelta(seconds=5)

    rows = {
        "descending": [(t3, 30), (t2, 20), (t1, 10)],
        "ascending": [(t1, 10), (t2, 20), (t3, 30)],
        "unordered": [(t2, 20), (t3, 30), (t1, 10)],
    }[order]
    data = _single_entity_batch(rows)

    mock_client = MagicMock()
    pipe = MagicMock()
    pipe.__enter__ = MagicMock(return_value=pipe)
    pipe.__exit__ = MagicMock(return_value=False)
    # No pre-existing value: one hmget result per row, each holding None.
    pipe.execute.side_effect = [[[None]] * len(data), []]
    mock_client.pipeline.return_value = pipe

    with patch.object(redis_online_store, "_get_client", return_value=mock_client):
        redis_online_store.online_write_batch(
            _dedup_config(), feature_view, data, progress=None
        )

    written = _written_feature_values(
        pipe.hset.call_args_list, feature_view.name, "feature_10"
    )
    assert written, "no write was queued for the batch"
    # Redis applies queued commands in order, so the surviving value is the last one.
    assert written[-1] == ValueProto(int32_val=30).SerializeToString()


def test_online_write_batch_async_keeps_latest_event_time_within_batch(
    redis_online_store: RedisOnlineStore, feature_view
):
    """online_write_batch_async must honour the same intra-batch ordering guarantee
    as the sync path (#5163)."""
    t1 = datetime(2024, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
    t2 = t1 + timedelta(seconds=5)
    t3 = t2 + timedelta(seconds=5)
    data = _single_entity_batch([(t3, 30), (t2, 20), (t1, 10)])

    async_pipe = AsyncMock()
    async_pipe.__aenter__ = AsyncMock(return_value=async_pipe)
    async_pipe.__aexit__ = AsyncMock(return_value=False)
    async_pipe.execute = AsyncMock(side_effect=[[[None]] * len(data), []])
    async_pipe.hset = MagicMock()

    mock_async_client = AsyncMock()
    mock_async_client.pipeline = MagicMock(return_value=async_pipe)

    async def _run():
        with patch.object(
            redis_online_store,
            "_get_client_async",
            AsyncMock(return_value=mock_async_client),
        ):
            await redis_online_store.online_write_batch_async(
                _dedup_config(), feature_view, data, progress=None
            )

    asyncio.run(_run())

    written = _written_feature_values(
        async_pipe.hset.call_args_list, feature_view.name, "feature_10"
    )
    assert written, "no write was queued for the batch"
    assert written[-1] == ValueProto(int32_val=30).SerializeToString()


def test_online_write_batch_still_skips_rows_older_than_stored_value(
    redis_online_store: RedisOnlineStore, feature_view
):
    """The pre-existing staleness guard must keep working: a row older than the value
    already in Redis is dropped rather than written."""
    stored_ts = Timestamp()
    stored_ts.FromDatetime(datetime(2024, 1, 1, 12, 0, 10, tzinfo=timezone.utc))
    older = datetime(2024, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
    data = _single_entity_batch([(older, 10)])

    mock_client = MagicMock()
    pipe = MagicMock()
    pipe.__enter__ = MagicMock(return_value=pipe)
    pipe.__exit__ = MagicMock(return_value=False)
    pipe.execute.side_effect = [[[stored_ts.SerializeToString()]], []]
    mock_client.pipeline.return_value = pipe

    with patch.object(redis_online_store, "_get_client", return_value=mock_client):
        redis_online_store.online_write_batch(
            _dedup_config(), feature_view, data, progress=None
        )

    pipe.hset.assert_not_called()


@pytest.mark.parametrize(
    "join_keys, offset, written",
    [
        pytest.param(["entity"], 0, False, id="row_same_time"),
        pytest.param(["entity", "__tile_end"], 0, True, id="tile_same_time"),
        pytest.param(["entity", "__tile_end"], -1, False, id="tile_older"),
    ],
)
@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
def test_online_write_batch_with_the_stored_event_time_replaces_only_tiles(
    redis_online_store: RedisOnlineStore,
    feature_view,
    is_async,
    join_keys,
    offset,
    written,
):
    """A tile keeps its hop end as event time when more events are merged into it."""
    stored = datetime(2024, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
    stored_ts = Timestamp()
    stored_ts.FromDatetime(stored)
    entity_key = EntityKeyProto(
        join_keys=join_keys, entity_values=[ValueProto(int64_val=1)] * len(join_keys)
    )
    values = {"feature_10": ValueProto(int32_val=10)}
    data = [(entity_key, values, stored + timedelta(seconds=offset), None)]

    pipe = MagicMock()
    replies = [[[stored_ts.SerializeToString()]], []]
    if is_async:
        pipe.__aenter__ = AsyncMock(return_value=pipe)
        pipe.__aexit__ = AsyncMock(return_value=False)
        pipe.execute = AsyncMock(side_effect=replies)
    else:
        pipe.__enter__.return_value = pipe
        pipe.execute.side_effect = replies
    client = MagicMock()
    client.pipeline.return_value = pipe

    if is_async:
        with patch.object(
            redis_online_store, "_get_client_async", AsyncMock(return_value=client)
        ):
            asyncio.run(
                redis_online_store.online_write_batch_async(
                    _dedup_config(), feature_view, data, progress=None
                )
            )
    else:
        with patch.object(redis_online_store, "_get_client", return_value=client):
            redis_online_store.online_write_batch(
                _dedup_config(), feature_view, data, progress=None
            )

    assert pipe.hset.called == written


@pytest.mark.parametrize(
    "join_keys, stored_offset, rows, expected",
    [
        # Descending pre-epoch batch, nothing stored: the older row must not
        # overwrite the newer one queued before it.
        pytest.param(
            ["entity"], None, [(-1, 20), (-2, 10)], [20], id="batch_before_epoch"
        ),
        # Stored value exactly at the epoch, then a late pre-epoch write.
        pytest.param(["entity"], 0, [(-2, 11)], [], id="stored_epoch_late_write"),
        # Equal-time ordinary row at the epoch is stale, like any other instant.
        pytest.param(["entity"], 0, [(0, 11)], [], id="stored_epoch_equal_row"),
        # Equal-time tile at the epoch still replaces, like any other instant.
        pytest.param(
            ["entity", "__tile_end"], 0, [(0, 11)], [11], id="stored_epoch_equal_tile"
        ),
    ],
)
@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
def test_online_write_batch_keeps_newer_value_at_or_before_epoch(
    redis_online_store: RedisOnlineStore,
    feature_view,
    is_async,
    join_keys,
    stored_offset,
    rows,
    expected,
):
    """Zero is a real event time, not a missing-value marker (#7589).

    A stored epoch timestamp serializes to b"", and pre-1970 event times are
    negative, so defaulting missing history to 0 let older rows overwrite
    newer ones at or before the epoch.
    """
    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    entity_key = EntityKeyProto(
        join_keys=join_keys, entity_values=[ValueProto(int64_val=1)] * len(join_keys)
    )
    data = [
        (
            entity_key,
            {"feature_10": ValueProto(int32_val=value)},
            epoch + timedelta(seconds=offset),
            None,
        )
        for offset, value in rows
    ]
    if stored_offset is None:
        stored = None
    else:
        stored_ts = Timestamp()
        stored_ts.FromDatetime(epoch + timedelta(seconds=stored_offset))
        stored = stored_ts.SerializeToString()
    replies = [[[stored]] * len(data), []]

    pipe = MagicMock()
    if is_async:
        pipe.__aenter__ = AsyncMock(return_value=pipe)
        pipe.__aexit__ = AsyncMock(return_value=False)
        pipe.execute = AsyncMock(side_effect=replies)
    else:
        pipe.__enter__.return_value = pipe
        pipe.execute.side_effect = replies
    client = MagicMock()
    client.pipeline.return_value = pipe

    if is_async:
        with patch.object(
            redis_online_store, "_get_client_async", AsyncMock(return_value=client)
        ):
            asyncio.run(
                redis_online_store.online_write_batch_async(
                    _dedup_config(), feature_view, data, progress=None
                )
            )
    else:
        with patch.object(redis_online_store, "_get_client", return_value=client):
            redis_online_store.online_write_batch(
                _dedup_config(), feature_view, data, progress=None
            )

    written = _written_feature_values(
        pipe.hset.call_args_list, feature_view.name, "feature_10"
    )
    assert written == [
        ValueProto(int32_val=value).SerializeToString() for value in expected
    ]


class _InMemoryRedis:
    """The hash commands that the online store sends, on a dict."""

    def __init__(self):
        self.hashes: dict = {}
        self.replies: list = []

    def pipeline(self, transaction=False):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def hmget(self, name, keys):
        stored = self.hashes.get(name, {})
        keys = keys if isinstance(keys, (list, tuple)) else [keys]
        self.replies.append([stored.get(key) for key in keys])

    def hset(self, name, mapping):
        self.hashes.setdefault(name, {}).update(mapping)
        self.replies.append(len(mapping))

    def execute(self):
        replies, self.replies = self.replies, []
        return replies


@pytest.mark.parametrize("hours", [[1], [1, 2]], ids=["one_window", "two_windows"])
def test_pushes_into_the_same_hop_accumulate_in_a_tiled_view(tmp_path, hours):
    """Every push into a hop counts, in each window of the view."""
    now = datetime.now(timezone.utc)
    # The start of a completed 15 minute hop inside every window
    event_time = pd.Timestamp(now - timedelta(minutes=30)).floor("15min")
    path = str(tmp_path / "events.parquet")
    events = pd.DataFrame({"driver_id": [1], "amount": [0.0], "ts": [event_time]})
    events.to_parquet(path)

    aggregations = [
        Aggregation(column="amount", function="sum", time_window=timedelta(hours=h))
        for h in hours
    ]
    names = [agg.resolved_name(agg.time_window) for agg in aggregations]
    push_source = PushSource(
        name="events", batch_source=FileSource(path=path, timestamp_field="ts")
    )
    driver = Entity(name="driver", join_keys=["driver_id"])
    view = StreamFeatureView(
        name="driver_tiled",
        entities=[driver],
        ttl=timedelta(days=1),
        schema=[Field(name=name, dtype=Float64) for name in names],
        source=push_source,
        timestamp_field="ts",
        aggregations=aggregations,
        enable_tiling=True,
        tiling_hop_size=timedelta(minutes=15),
    )
    store = FeatureStore(
        config=RepoConfig(
            provider="local",
            project="test",
            entity_key_serialization_version=3,
            registry=str(tmp_path / "registry.db"),
            online_store=RedisOnlineStoreConfig(),
        )
    )
    with patch.object(RedisOnlineStore, "_get_client", return_value=_InMemoryRedis()):
        store.apply([driver, push_source, view])
        for amount in (10.0, 7.0, 3.0):
            store.push("events", events.assign(amount=amount))
        response = store.get_online_features(
            features=[f"driver_tiled:{name}" for name in names],
            entity_rows=[{"driver_id": 1}],
        ).to_dict()

    assert response == {"driver_id": [1], **{name: [20.0] for name in names}}


def test_online_write_batch_async_skip_dedup_single_pipeline(
    redis_online_store: RedisOnlineStore, feature_view
):
    """online_write_batch_async with skip_dedup=True must use exactly 1 pipeline."""
    online_store_cfg = RedisOnlineStoreConfig(skip_dedup=True)
    config = RepoConfig(
        provider="local",
        project="test",
        entity_key_serialization_version=3,
        registry="dummy_registry.db",
        online_store=online_store_cfg,
    )

    async_pipe = AsyncMock()
    async_pipe.__aenter__ = AsyncMock(return_value=async_pipe)
    async_pipe.__aexit__ = AsyncMock(return_value=False)
    async_pipe.execute = AsyncMock(return_value=[])

    mock_async_client = AsyncMock()
    mock_async_client.pipeline = MagicMock(return_value=async_pipe)

    data = [
        (
            EntityKeyProto(
                join_keys=["entity"], entity_values=[ValueProto(int32_val=1)]
            ),
            {"feature_10": ValueProto(int32_val=100)},
            datetime.now(tz=timezone.utc),
            None,
        )
    ]

    async def _run():
        with patch.object(
            redis_online_store,
            "_get_client_async",
            AsyncMock(return_value=mock_async_client),
        ):
            await redis_online_store.online_write_batch_async(
                config, feature_view, data, progress=None
            )

    asyncio.run(_run())

    assert mock_async_client.pipeline.call_count == 1
    async_pipe.hmget.assert_not_called()
    async_pipe.hset.assert_called_once()


def test_online_write_batch_async_exists_and_is_coroutine():
    """online_write_batch_async must exist and be an async method (not raise NotImplementedError)."""
    import inspect

    store = RedisOnlineStore()
    assert hasattr(store, "online_write_batch_async")
    assert inspect.iscoroutinefunction(store.online_write_batch_async)


# ---------------------------------------------------------------------------------
# GLIDE client (client: glide)
# ---------------------------------------------------------------------------------

GLIDE_PATH = "feast.infra.online_stores.redis._load_glide_sync"
GLIDE_BATCH_PATH = "feast.infra.online_stores.redis._glide_hmget_batch"


def _online_read_config(client: RedisClient = RedisClient.redis) -> RepoConfig:
    return RepoConfig(
        provider="local",
        project="test",
        entity_key_serialization_version=3,
        registry="dummy_registry.db",
        online_store=RedisOnlineStoreConfig(client=client),
    )


def _pipeline_mock(results):
    pipe = MagicMock()
    pipe.__enter__ = MagicMock(return_value=pipe)
    pipe.__exit__ = MagicMock(return_value=False)
    pipe.execute.return_value = results
    return pipe


def _two_entity_keys() -> list:
    return [
        EntityKeyProto(join_keys=["entity"], entity_values=[ValueProto(int32_val=1)]),
        EntityKeyProto(join_keys=["entity"], entity_values=[ValueProto(int32_val=2)]),
    ]


def test_client_defaults_to_redis_py():
    """Default config must keep using redis-py."""
    assert RedisOnlineStoreConfig().client is RedisClient.redis


def test_default_client_reads_through_redis_pipeline(
    redis_online_store: RedisOnlineStore, feature_view
):
    """Without an opt-in, reads must go through the redis-py pipeline only."""
    pipe = _pipeline_mock([[None] * 4, [None] * 4])
    mock_client = MagicMock()
    mock_client.pipeline.return_value = pipe

    def fail_if_glide_is_loaded():
        raise AssertionError("glide_sync must not be loaded for the default client")

    with (
        patch.object(redis_online_store, "_get_client", return_value=mock_client),
        patch(GLIDE_PATH, side_effect=fail_if_glide_is_loaded),
    ):
        redis_online_store.online_read(
            _online_read_config(), feature_view, _two_entity_keys(), ["feature_10"]
        )

    assert mock_client.pipeline.call_count == 1
    assert pipe.hmget.call_count == 2


def test_glide_client_is_opt_in_per_config(
    redis_online_store: RedisOnlineStore, feature_view
):
    """client: glide must select the GLIDE batch and skip the redis-py pipeline."""
    pipe = _pipeline_mock([[None] * 4, [None] * 4])
    mock_client = MagicMock()
    mock_client.pipeline.return_value = pipe
    fake_glide_batch = MagicMock(return_value=[[None] * 4, [None] * 4])

    with (
        patch.object(redis_online_store, "_get_client", return_value=mock_client),
        patch(GLIDE_PATH, return_value=object()) as load_glide,
        patch.object(redis_online_store, "_get_glide_client", return_value=object()),
        patch(GLIDE_BATCH_PATH, fake_glide_batch),
    ):
        rows = redis_online_store.online_read(
            _online_read_config(RedisClient.glide),
            feature_view,
            _two_entity_keys(),
            ["feature_10"],
        )

    load_glide.assert_called_once()
    glide_commands = fake_glide_batch.call_args.args[2]
    assert len(glide_commands) == 2
    assert mock_client.pipeline.call_count == 0
    # Feature values are still converted with the shared redis-py response handling.
    assert len(rows) == 2


def test_glide_path_issues_same_commands_as_redis_path(
    redis_online_store: RedisOnlineStore, feature_view
):
    """Both clients must read the same entity keys with the same hashed fields."""
    entity_keys = _two_entity_keys()

    pipe = _pipeline_mock([[None] * 4, [None] * 4])
    mock_client = MagicMock()
    mock_client.pipeline.return_value = pipe
    with patch.object(redis_online_store, "_get_client", return_value=mock_client):
        redis_online_store.online_read(
            _online_read_config(), feature_view, entity_keys, ["feature_10"]
        )
    redis_commands = [call.args for call in pipe.hmget.call_args_list]
    fake_glide_batch = MagicMock(return_value=[[None] * 4, [None] * 4])

    with (
        patch(GLIDE_PATH, return_value=object()),
        patch.object(redis_online_store, "_get_glide_client", return_value=object()),
        patch(GLIDE_BATCH_PATH, fake_glide_batch),
    ):
        redis_online_store.online_read(
            _online_read_config(RedisClient.glide),
            feature_view,
            entity_keys,
            ["feature_10"],
        )

    glide_commands = fake_glide_batch.call_args.args[2]
    assert glide_commands == redis_commands
    # The hashed field names and the _ts field come from the existing helpers.
    key, fields = glide_commands[0]
    assert fields[0] == _mmh3(f"{feature_view.name}:feature_10")
    assert fields[-1] == f"_ts:{feature_view.name}"


def test_glide_hmget_batch_is_one_non_atomic_batch():
    """The GLIDE read must be a single non-atomic batch of HMGET commands."""

    class FakeBatch:
        def __init__(self, is_atomic):
            self.is_atomic = is_atomic
            self.commands = []

        def hmget(self, key, fields):
            self.commands.append((key, list(fields)))
            return self

    class FakeGlideClient:
        def __init__(self):
            self.exec_calls = []

        def exec(self, batch, raise_on_error):
            self.exec_calls.append((batch, raise_on_error))
            return [[b"value", None], [None, None]]

    fake_glide_sync = SimpleNamespace(
        Batch=FakeBatch,
        ClusterBatch=FakeBatch,
        GlideClusterClient=type("FakeGlideClusterClient", (), {}),
    )
    glide_client = FakeGlideClient()
    commands: List[Tuple[bytes, List[Union[str, bytes]]]] = [
        (b"key1", ["f1", "_ts:fv"]),
        (b"key2", ["f1", "_ts:fv"]),
    ]

    result = _glide_hmget_batch(fake_glide_sync, glide_client, commands)

    assert len(glide_client.exec_calls) == 1
    batch, raise_on_error = glide_client.exec_calls[0]
    assert batch.is_atomic is False
    assert raise_on_error is True
    assert batch.commands == commands
    assert result == [[b"value", None], [None, None]]


def test_glide_hmget_batch_uses_cluster_batch_for_cluster_clients():
    """Redis Cluster reads must use ClusterBatch, not the standalone Batch."""

    class FakeBatch:
        def __init__(self, is_atomic):
            self.is_atomic = is_atomic

        def hmget(self, key, fields):
            return self

    class FakeClusterBatch(FakeBatch):
        pass

    class FakeGlideClusterClient:
        def __init__(self):
            self.batch_types = []

        def exec(self, batch, raise_on_error):
            self.batch_types.append(type(batch))
            return [[None]]

    fake_glide_sync = SimpleNamespace(
        Batch=FakeBatch,
        ClusterBatch=FakeClusterBatch,
        GlideClusterClient=FakeGlideClusterClient,
    )
    glide_client = FakeGlideClusterClient()

    _glide_hmget_batch(fake_glide_sync, glide_client, [(b"key1", ["f1"])])

    assert glide_client.batch_types == [FakeClusterBatch]


def test_missing_glide_dependency_raises_clear_error(monkeypatch):
    """Opting in without the extra installed must fail with an actionable error."""
    monkeypatch.setitem(sys.modules, "glide_sync", None)

    with pytest.raises(FeastExtrasDependencyImportError) as exc_info:
        _load_glide_sync()

    assert "glide_sync" in str(exc_info.value)
    assert "pip install 'feast[glide]'" in str(exc_info.value)


def test_glide_client_config_parses_connection_string():
    glide_sync = pytest.importorskip("glide_sync")

    config = _glide_client_config(
        glide_sync,
        RedisOnlineStoreConfig(
            connection_string=(
                "redis.example.com:6380,db=2,password=hunter2,username=feast,"
                "ssl=true,socket_timeout=1.5,socket_connect_timeout=2"
            )
        ),
    )

    assert [(address.host, address.port) for address in config.addresses] == [
        ("redis.example.com", 6380)
    ]
    assert config.database_id == 2
    assert config.use_tls is True
    assert config.credentials.password == "hunter2"  # pragma: allowlist secret
    assert config.credentials.username == "feast"
    # redis-py takes timeouts in seconds, GLIDE in milliseconds.
    assert config.request_timeout == 1500
    assert config.advanced_config.connection_timeout == 2000


def test_glide_client_config_defaults_tls_and_timeouts_off():
    glide_sync = pytest.importorskip("glide_sync")

    config = _glide_client_config(
        glide_sync, RedisOnlineStoreConfig(connection_string="localhost:6379")
    )

    assert config.use_tls is False
    assert config.credentials is None
    assert config.database_id is None
    assert config.request_timeout is None
    assert config.advanced_config is None
    assert config.read_from == glide_sync.ReadFrom.PRIMARY
    assert config.client_az is None


def test_glide_client_config_parses_cluster_connection_string():
    glide_sync = pytest.importorskip("glide_sync")

    config = _glide_client_config(
        glide_sync,
        RedisOnlineStoreConfig(
            redis_type=RedisType.redis_cluster,
            connection_string="redis1:6379,redis2:6379,ssl=true,password=hunter2",
        ),
    )

    assert [(address.host, address.port) for address in config.addresses] == [
        ("redis1", 6379),
        ("redis2", 6379),
    ]
    assert config.use_tls is True
    assert config.credentials.password == "hunter2"  # pragma: allowlist secret
    # Cluster nodes do not support SELECT, so db is not forwarded.
    assert config.database_id is None


def test_read_from_defaults_to_primary():
    config = RedisOnlineStoreConfig(client=RedisClient.glide)

    assert config.read_from == GlideReadFrom.primary
    assert config.client_az is None


@pytest.mark.parametrize(
    "options",
    [{"read_from": "prefer_replica"}, {"client_az": "us-east-1a"}],
)
def test_read_from_options_require_glide_client(options):
    """redis-py ignores these options, so setting them without GLIDE must fail."""
    with pytest.raises(ValueError, match="client: glide"):
        RedisOnlineStoreConfig(**options)


def test_replica_read_from_requires_redis_cluster():
    """A standalone GLIDE client sends batches to the primary whatever read_from is."""
    with pytest.raises(ValueError, match="redis_cluster"):
        RedisOnlineStoreConfig(client=RedisClient.glide, read_from="prefer_replica")


@pytest.mark.parametrize(
    "read_from", ["az_affinity", "az_affinity_replicas_and_primary"]
)
def test_az_affinity_read_from_requires_client_az(read_from):
    with pytest.raises(ValueError, match="requires client_az"):
        RedisOnlineStoreConfig(
            client=RedisClient.glide,
            redis_type=RedisType.redis_cluster,
            read_from=read_from,
        )


@pytest.mark.parametrize("read_from", list(GlideReadFrom))
def test_glide_client_config_passes_read_from(read_from):
    glide_sync = pytest.importorskip("glide_sync")

    config = _glide_client_config(
        glide_sync,
        RedisOnlineStoreConfig(
            client=RedisClient.glide,
            redis_type=RedisType.redis_cluster,
            connection_string="redis1:6379,redis2:6379",
            read_from=read_from,
            client_az="us-east-1a",
        ),
    )

    assert config.read_from == glide_sync.ReadFrom[read_from.name.upper()]
    assert config.client_az == "us-east-1a"


def test_glide_client_config_rejects_sentinel():
    """GLIDE has no Sentinel support, so the combination must fail loudly."""
    glide_sync = pytest.importorskip("glide_sync")

    with pytest.raises(ValueError, match="redis_sentinel"):
        _glide_client_config(
            glide_sync,
            RedisOnlineStoreConfig(
                redis_type=RedisType.redis_sentinel,
                connection_string="sentinel1:26379",
            ),
        )


def test_glide_client_config_warns_about_ignored_params(caplog):
    glide_sync = pytest.importorskip("glide_sync")

    with caplog.at_level("WARNING"):
        _glide_client_config(
            glide_sync,
            RedisOnlineStoreConfig(
                connection_string="localhost:6379,skip_full_coverage_check=true"
            ),
        )

    assert "skip_full_coverage_check" in caplog.text


def test_glide_client_config_defaults_to_reading_from_the_primary():
    glide_sync = pytest.importorskip("glide_sync")

    config = _glide_client_config(
        glide_sync, RedisOnlineStoreConfig(connection_string="localhost:6379")
    )

    assert config.read_from == glide_sync.ReadFrom.PRIMARY
    assert config.client_az is None


def test_glide_client_config_reads_from_every_listed_node():
    glide_sync = pytest.importorskip("glide_sync")

    config = _glide_client_config(
        glide_sync,
        RedisOnlineStoreConfig(
            connection_string="primary:6379,replica:6379,read_from=all_nodes"
        ),
    )

    assert [(address.host, address.port) for address in config.addresses] == [
        ("primary", 6379),
        ("replica", 6379),
    ]
    assert config.read_from == glide_sync.ReadFrom.ALL_NODES


def test_glide_client_config_forwards_az_affinity():
    glide_sync = pytest.importorskip("glide_sync")

    config = _glide_client_config(
        glide_sync,
        RedisOnlineStoreConfig(
            redis_type=RedisType.redis_cluster,
            connection_string=(
                "redis1:6379,read_from=AZ_AFFINITY,client_az=us-east-2a"
            ),
        ),
    )

    assert config.read_from == glide_sync.ReadFrom.AZ_AFFINITY
    assert config.client_az == "us-east-2a"


def test_glide_client_config_rejects_unknown_read_from():
    glide_sync = pytest.importorskip("glide_sync")

    with pytest.raises(ValueError, match="read_from 'nearest'"):
        _glide_client_config(
            glide_sync,
            RedisOnlineStoreConfig(
                connection_string="localhost:6379,read_from=nearest"
            ),
        )


def test_glide_module_is_imported_once_per_store(
    redis_online_store: RedisOnlineStore, feature_view
):
    """The glide_sync module is cached on the store, not re-imported per read."""
    with (
        patch(GLIDE_PATH, return_value=object()) as load_glide,
        patch.object(redis_online_store, "_get_glide_client", return_value=object()),
        patch(GLIDE_BATCH_PATH, MagicMock(return_value=[[None] * 4])),
    ):
        for _ in range(2):
            redis_online_store.online_read(
                _online_read_config(RedisClient.glide),
                feature_view,
                _two_entity_keys()[:1],
                ["feature_10"],
            )

    load_glide.assert_called_once()


def test_teardown_closes_the_glide_client(
    redis_online_store: RedisOnlineStore, repo_config: RepoConfig
):
    """teardown must release the native GLIDE client and clear the cache."""
    glide_client = MagicMock()
    redis_online_store._glide_client = glide_client

    redis_online_store.teardown(repo_config, [], [])

    glide_client.close.assert_called_once()
    assert redis_online_store._glide_client is None


def test_teardown_without_a_glide_client_does_not_raise(
    redis_online_store: RedisOnlineStore, repo_config: RepoConfig
):
    """A store that never opted into GLIDE must tear down cleanly."""
    redis_online_store.teardown(repo_config, [], [])

    assert redis_online_store._glide_client is None


def _append_client_and_pipe():
    """Return a mock Redis client and the pipeline it hands out."""
    pipe = MagicMock()
    pipe.__enter__ = MagicMock(return_value=pipe)
    pipe.__exit__ = MagicMock(return_value=False)
    client = MagicMock()
    client.pipeline.return_value = pipe
    return client, pipe


def test_online_append_keeps_each_event_for_an_entity(
    redis_online_store: RedisOnlineStore, feature_view
):
    """Each event is kept, even when its values repeat an earlier event.

    An event with the same time and values as another is stored once.
    """
    feature_view.online_config = OnlineConfig(
        mode="sequence", max_length=10, write_mode="append"
    )
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    data = _single_entity_batch(
        [
            (start, 1),
            (start + timedelta(seconds=1), 2),
            (start + timedelta(seconds=2), 3),
            (start + timedelta(seconds=3), 1),
            (start + timedelta(seconds=3), 1),
        ]
    )
    client, pipe = _append_client_and_pipe()

    with patch.object(redis_online_store, "_get_client", return_value=client):
        redis_online_store.online_append(_dedup_config(), feature_view, data)

    pipe.hset.assert_not_called()
    pipe.zadd.assert_called_once()
    key, events = pipe.zadd.call_args.args
    assert key.startswith(b"seq:test:feature_view_1:")
    start_micros = int(start.timestamp()) * 1_000_000
    values_by_offset = {}
    for member, score in events.items():
        (member_micros,) = struct.unpack(">q", member[:8])
        assert member_micros == score
        values = MapProto.FromString(member[8:])
        values_by_offset[score - start_micros] = values.val["feature_10"].int32_val
    assert values_by_offset == {0: 1, 1_000_000: 2, 2_000_000: 3, 3_000_000: 1}
    pipe.zremrangebyrank.assert_called_once_with(key, 0, -11)
    pipe.zremrangebyscore.assert_not_called()
    pipe.expire.assert_not_called()


@pytest.mark.parametrize("key_ttl_seconds", [None, 60])
def test_online_append_applies_max_length_and_max_age(
    redis_online_store: RedisOnlineStore, feature_view, key_ttl_seconds
):
    """Trims by max_age and max_length. Only key_ttl_seconds sets a key TTL."""
    feature_view.online_config = OnlineConfig(
        mode="sequence", max_length=2, max_age=timedelta(days=1), write_mode="append"
    )
    config = RepoConfig(
        provider="local",
        project="test",
        entity_key_serialization_version=3,
        registry="dummy_registry.db",
        online_store=RedisOnlineStoreConfig(key_ttl_seconds=key_ttl_seconds),
    )
    now = datetime(2026, 1, 2, tzinfo=timezone.utc)
    client, pipe = _append_client_and_pipe()

    with patch.object(redis_online_store, "_get_client", return_value=client):
        with patch("feast.utils._utc_now", return_value=now):
            redis_online_store.online_append(
                config, feature_view, _single_entity_batch([(now, 1)])
            )

    key = pipe.zadd.call_args.args[0]
    cutoff_micros = int((now - timedelta(days=1)).timestamp()) * 1_000_000
    pipe.zremrangebyscore.assert_called_once_with(key, "-inf", f"({cutoff_micros}")
    pipe.zremrangebyrank.assert_called_once_with(key, 0, -3)
    if key_ttl_seconds:
        pipe.expire.assert_called_once_with(name=key, time=key_ttl_seconds)
    else:
        pipe.expire.assert_not_called()


def test_online_append_keeps_a_newer_event_when_a_late_event_repeats_its_values(
    redis_online_store: RedisOnlineStore, feature_view
):
    """A late, older event with the same values doesn't move the newer event's
    time, so the max_age trim can't drop it. Same batch or a later write."""
    feature_view.online_config = OnlineConfig(
        mode="sequence", max_age=timedelta(hours=1), write_mode="append"
    )
    now = datetime(2026, 1, 1, 12, tzinfo=timezone.utc)
    newer = now - timedelta(minutes=5)
    older = now - timedelta(hours=2)
    cutoff_micros = int((now - timedelta(hours=1)).timestamp()) * 1_000_000

    def scores_left_after(writes):
        """Replay the ZADDs and the max_age trim the way Redis applies them."""
        client, pipe = _append_client_and_pipe()
        with patch.object(redis_online_store, "_get_client", return_value=client):
            with patch("feast.utils._utc_now", return_value=now):
                for batch in writes:
                    redis_online_store.online_append(
                        _dedup_config(), feature_view, _single_entity_batch(batch)
                    )
        members: dict = {}
        for call in pipe.zadd.call_args_list:
            members.update(call.args[1])
        return sorted(s for s in members.values() if s >= cutoff_micros)

    newer_micros = int(newer.timestamp()) * 1_000_000
    assert scores_left_after([[(newer, 7), (older, 7)]]) == [newer_micros]
    assert scores_left_after([[(newer, 7)], [(older, 7)]]) == [newer_micros]


def test_online_append_async_uses_async_client(
    redis_online_store: RedisOnlineStore, feature_view
):
    """Queues the same commands on the async client's pipeline."""
    feature_view.online_config = OnlineConfig(
        mode="sequence", max_length=10, write_mode="append"
    )
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    data = _single_entity_batch([(start, 1), (start + timedelta(seconds=1), 2)])

    async_pipe = AsyncMock()
    async_pipe.__aenter__ = AsyncMock(return_value=async_pipe)
    async_pipe.__aexit__ = AsyncMock(return_value=False)
    async_pipe.zadd = MagicMock()
    async_pipe.zremrangebyrank = MagicMock()
    mock_async_client = AsyncMock()
    mock_async_client.pipeline = MagicMock(return_value=async_pipe)

    with patch.object(
        redis_online_store,
        "_get_client_async",
        AsyncMock(return_value=mock_async_client),
    ):
        asyncio.run(
            redis_online_store.online_append_async(_dedup_config(), feature_view, data)
        )

    key, events = async_pipe.zadd.call_args.args
    assert key.startswith(b"seq:test:feature_view_1:")
    assert len(events) == 2
    async_pipe.zremrangebyrank.assert_called_once_with(key, 0, -11)
    async_pipe.execute.assert_awaited_once()


def test_online_read_sequence_reads_what_online_append_wrote(
    redis_online_store: RedisOnlineStore, feature_view
):
    """Reads the key online_append wrote to and decodes its members, newest first."""
    feature_view.online_config = OnlineConfig(
        mode="sequence", max_length=10, write_mode="append"
    )
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    data = _single_entity_batch([(start, 1), (start + timedelta(seconds=1), 2)])
    client, pipe = _append_client_and_pipe()

    with patch.object(redis_online_store, "_get_client", return_value=client):
        redis_online_store.online_append(_dedup_config(), feature_view, data)
        key, events = pipe.zadd.call_args.args
        newest_first = sorted(events, key=events.get, reverse=True)
        pipe.execute.return_value = [newest_first]
        result = redis_online_store.online_read_sequence(
            _dedup_config(), feature_view, [data[0][0]], ["feature_10", "feature_11"]
        )

    pipe.zrevrangebyscore.assert_called_once_with(key, "+inf", "-inf", 0, 10)
    assert [(ts, values["feature_10"].int32_val) for ts, values in result[0]] == [
        (start + timedelta(seconds=1), 2),
        (start, 1),
    ]
    assert result[0][0][1]["feature_11"] == ValueProto()


def test_online_read_sequence_asc_caps_at_max_length_and_skips_old_events(
    redis_online_store: RedisOnlineStore, feature_view
):
    """asc reads from the max_age cutoff up, and never past max_length."""
    feature_view.online_config = OnlineConfig(
        mode="sequence", max_length=10, max_age=timedelta(days=1), write_mode="append"
    )
    now = datetime(2026, 1, 2, tzinfo=timezone.utc)
    entity_key = _single_entity_batch([(now, 1)])[0][0]
    client, pipe = _append_client_and_pipe()
    pipe.execute.return_value = [[]]

    with patch.object(redis_online_store, "_get_client", return_value=client):
        with patch("feast.utils._utc_now", return_value=now):
            result = redis_online_store.online_read_sequence(
                _dedup_config(),
                feature_view,
                [entity_key],
                limit=5,
                offset=8,
                order="asc",
            )
            past_max_length = redis_online_store.online_read_sequence(
                _dedup_config(), feature_view, [entity_key], offset=10
            )

    cutoff_micros = int((now - timedelta(days=1)).timestamp()) * 1_000_000
    key = redis_online_store._sequence_key(_dedup_config(), feature_view, entity_key)
    pipe.zrangebyscore.assert_called_once_with(key, cutoff_micros, "+inf", 8, 2)
    assert result == [[]]
    assert past_max_length == [[]]
    pipe.zrevrangebyscore.assert_not_called()
