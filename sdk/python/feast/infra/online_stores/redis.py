# Copyright 2021 The Feast Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
import json
import logging
import struct
from datetime import datetime, timedelta, timezone
from enum import Enum
from typing import (
    Any,
    ByteString,
    Callable,
    Dict,
    List,
    Literal,
    Optional,
    Sequence,
    Tuple,
    Union,
)

from google.protobuf.timestamp_pb2 import Timestamp
from pydantic import StrictStr, model_validator

from feast import Entity, FeatureView, RepoConfig, utils
from feast.aggregation.tiling.tile_store import TILE_END_JOIN_KEY
from feast.errors import FeastExtrasDependencyImportError
from feast.infra.key_encoding_utils import serialize_entity_key
from feast.infra.online_stores.helpers import (
    _mmh3,
    _redis_key,
    _redis_key_prefix,
    compute_versioned_name,
)
from feast.infra.online_stores.online_store import OnlineStore
from feast.infra.supported_async_methods import SupportedAsyncMethods
from feast.protos.feast.types.EntityKey_pb2 import EntityKey as EntityKeyProto
from feast.protos.feast.types.Value_pb2 import Map as MapProto
from feast.protos.feast.types.Value_pb2 import Value as ValueProto
from feast.protos.feast.types.Value_pb2 import ValueType
from feast.repo_config import FeastConfigBaseModel

try:
    from redis import Redis
    from redis import asyncio as redis_asyncio
    from redis.cluster import ClusterNode, RedisCluster
    from redis.sentinel import Sentinel
except ImportError as e:
    raise FeastExtrasDependencyImportError("redis", str(e))

logger = logging.getLogger(__name__)


def _versioned_fv_name(table: FeatureView, config: RepoConfig) -> str:
    """Return the feature view name with version suffix when versioning is enabled."""
    return compute_versioned_name(
        table, config.registry.enable_online_feature_view_versioning
    )


def _is_stale(
    entity_key: EntityKeyProto, nanos: int, latest_nanos: Optional[int]
) -> bool:
    """Whether a row must be skipped because its key already has a row as recent.

    ``latest_nanos`` is None when nothing is stored or queued yet. Zero is a real
    event time (the Unix epoch), so it must not double as the missing marker:
    pre-1970 rows are older than it, not newer than nothing.

    An online tile keeps the end of its hop as event time each time more events are
    merged into it, so a tile with the same event time replaces the stored one.
    """
    if latest_nanos is None:
        return False
    if TILE_END_JOIN_KEY in entity_key.join_keys:
        return nanos < latest_nanos
    return nanos <= latest_nanos


def _sequence_key_prefix(table: FeatureView, config: RepoConfig) -> bytes:
    """Return ``seq:<project>:<feature view>:``, the start of every sequence key.

    Project names can't contain ``:``, so a scan for this prefix matches one
    project only, even when another project's name ends with this one's.
    """
    return f"seq:{config.project}:{_versioned_fv_name(table, config)}:".encode("utf8")


_REDIS_GLOB_SPECIAL = frozenset(b"\\*?[]")
_VARIABLE_LENGTH_ENTITY_VALUE_TYPES = frozenset(
    {
        ValueType.STRING,
        ValueType.BYTES,
        ValueType.UUID,
        ValueType.TIME_UUID,
    }
)


def _escape_redis_glob(raw: bytes) -> bytes:
    """Escape Redis SCAN glob metacharacters so literal bytes match verbatim."""
    out = bytearray()
    for byte in raw:
        if byte in _REDIS_GLOB_SPECIAL:
            out.append(0x5C)
        out.append(byte)
    return bytes(out)


def _is_entity_key_for_project(
    key: Any,
    prefix: bytes,
    num_join_keys: int,
    project_bytes: bytes,
    entity_key_serialization_version: int,
) -> bool:
    """Return True iff ``key`` is a serialized entity key belonging to ``project_bytes``."""
    if not isinstance(key, bytes) or not key.startswith(prefix):
        return False
    pos = len(prefix)
    key_len = len(key)
    int64_size = 4 if 0 <= entity_key_serialization_version <= 1 else 8
    for _ in range(num_join_keys):
        if pos + 8 > key_len:
            return False
        value_type, value_length = struct.unpack_from("<2I", key, pos)
        pos += 8
        if pos + value_length > key_len:
            return False
        if value_type == ValueType.INT32:
            if value_length != 4:
                return False
        elif value_type == ValueType.INT64:
            if value_length != int64_size:
                return False
        elif value_type == ValueType.UNIX_TIMESTAMP:
            if value_length != 8:
                return False
        elif value_type not in _VARIABLE_LENGTH_ENTITY_VALUE_TYPES:
            return False
        pos += value_length
    return key[pos:] == project_bytes


def _epoch_micros(dt: datetime) -> int:
    """Return microseconds since 1970-01-01 UTC. Naive datetimes are treated as UTC.

    Used as the Redis score: microseconds stay exact there; nanoseconds get rounded.
    """
    ts = Timestamp()
    ts.FromDatetime(utils.make_tzaware(dt))
    return ts.ToMicroseconds()


class RedisType(str, Enum):
    redis = "redis"
    redis_cluster = "redis_cluster"
    redis_sentinel = "redis_sentinel"


class RedisClient(str, Enum):
    redis = "redis"
    glide = "glide"


class GlideReadFrom(str, Enum):
    primary = "primary"
    prefer_replica = "prefer_replica"
    az_affinity = "az_affinity"
    az_affinity_replicas_and_primary = "az_affinity_replicas_and_primary"
    all_nodes = "all_nodes"


_GLIDE_AZ_READ_STRATEGIES = frozenset(
    {GlideReadFrom.az_affinity, GlideReadFrom.az_affinity_replicas_and_primary}
)


class RedisOnlineStoreConfig(FeastConfigBaseModel):
    """Online store config for Redis store"""

    type: Literal["redis"] = "redis"
    """Online store type selector"""

    redis_type: RedisType = RedisType.redis
    """Redis type: redis or redis_cluster"""

    client: RedisClient = RedisClient.redis
    """Redis client used for online reads: ``redis`` (redis-py, default) or ``glide``.

    With ``glide``, the synchronous read paths (``online_read`` and the batched read
    behind ``get_online_features``) issue their HMGET commands as one non-atomic GLIDE
    batch, so the fetch runs off the GIL. Requires the ``glide`` extra (``feast[glide]``).
    Writes and async reads always use redis-py. GLIDE has no Sentinel support, so
    ``client: glide`` cannot be combined with ``redis_type: redis_sentinel``."""

    read_from: GlideReadFrom = GlideReadFrom.primary
    """(Optional) Node selection for GLIDE reads: ``primary`` (default),
    ``prefer_replica``, ``az_affinity``, ``az_affinity_replicas_and_primary``, or
    ``all_nodes``. Only applies with ``client: glide`` and ``redis_type: redis_cluster``.
    The ``az_affinity`` strategies require ``client_az``."""

    client_az: Optional[StrictStr] = None
    """(Optional) Availability zone of the client, used by the ``az_affinity`` read
    strategies. Only applies with ``client: glide``."""

    sentinel_master: StrictStr = "mymaster"
    """Sentinel's master name"""

    connection_string: StrictStr = "localhost:6379"
    """Connection string containing the host, port, and configuration parameters for Redis
     format: host:port,parameter1,parameter2 eg. redis:6379,db=0 """

    key_ttl_seconds: Optional[int] = None
    """(Optional) redis key bin ttl (in seconds) for expiring entities"""

    full_scan_for_deletion: Optional[bool] = True
    """(Optional) whether to scan for deletion of features"""

    skip_dedup: bool = False
    """(Optional) Skip timestamp deduplication check on writes for higher throughput.
    When True, writes proceed in a single pipeline without reading existing timestamps first.
    This may cause older feature values to overwrite newer ones under concurrent writers."""

    @model_validator(mode="after")
    def _validate_glide_read_from(self):
        if self.client != RedisClient.glide and (
            self.read_from != GlideReadFrom.primary or self.client_az is not None
        ):
            raise ValueError(
                "read_from and client_az only apply to client: glide. "
                "Set client: glide to read from replicas."
            )
        if (
            self.read_from != GlideReadFrom.primary
            and self.redis_type != RedisType.redis_cluster
        ):
            # A standalone GLIDE client sends every batch to the primary, so the
            # batched read would silently ignore the strategy.
            raise ValueError(
                f"read_from: {self.read_from.value} requires redis_type: redis_cluster."
            )
        if self.read_from in _GLIDE_AZ_READ_STRATEGIES and not self.client_az:
            raise ValueError(f"read_from: {self.read_from.value} requires client_az.")
        return self


def _seconds_to_millis(value: Any) -> Optional[int]:
    """Convert a redis-py timeout in seconds to GLIDE's millisecond unit."""
    if value is None:
        return None
    return int(float(value) * 1000)


def _load_glide_sync():
    """Import ``valkey-glide-sync`` on demand.

    The native extension is only loaded when ``client: glide`` is configured, so the
    redis extra keeps working for users who did not opt in.
    """
    try:
        import glide_sync
    except ImportError as e:
        raise FeastExtrasDependencyImportError("glide", str(e)) from e
    return glide_sync


_GLIDE_SUPPORTED_CONNECTION_PARAMS = frozenset(
    {
        "ssl",
        "db",
        "password",
        "username",
        "socket_timeout",
        "socket_connect_timeout",
        "read_from",
        "client_az",
    }
)


def _glide_read_from(glide_sync, value: Any):
    """Map a ``read_from`` connection_string value to a GLIDE ``ReadFrom`` member."""
    try:
        return glide_sync.ReadFrom[str(value).upper()]
    except KeyError:
        allowed = ", ".join(member.name.lower() for member in glide_sync.ReadFrom)
        raise ValueError(
            f"Unknown read_from {value!r} in the Redis connection_string. "
            f"Expected one of: {allowed}."
        ) from None


def _glide_client_config(glide_sync, online_store_config: RedisOnlineStoreConfig):
    """Translate a Feast Redis connection string into a GLIDE client configuration."""
    if online_store_config.redis_type == RedisType.redis_sentinel:
        raise ValueError(
            "client: glide does not support redis_type: redis_sentinel. "
            "Use client: redis for Sentinel deployments."
        )

    startup_nodes, params = RedisOnlineStore._parse_connection_string(
        online_store_config.connection_string
    )
    ignored = sorted(set(params) - _GLIDE_SUPPORTED_CONNECTION_PARAMS)
    if ignored:
        logger.warning(
            "client: glide ignores these Redis connection_string parameters: %s",
            ", ".join(ignored),
        )

    credentials = None
    password = params.get("password")
    username = params.get("username")
    if password is not None or username is not None:
        credentials = glide_sync.ServerCredentials(
            # _parse_connection_string json-decodes values, so a numeric password can
            # arrive as an int while GLIDE expects a str.
            password=None if password is None else str(password),
            username=None if username is None else str(username),
        )

    connection_timeout = _seconds_to_millis(params.get("socket_connect_timeout"))
    kwargs: Dict[str, Any] = {
        "addresses": [
            glide_sync.NodeAddress(host=node["host"], port=int(node["port"]))
            for node in startup_nodes
        ],
        "use_tls": bool(params.get("ssl", False)),
        "credentials": credentials,
        "request_timeout": _seconds_to_millis(params.get("socket_timeout")),
        "advanced_config": glide_sync.AdvancedGlideClientConfiguration(
            connection_timeout=connection_timeout
        )
        if connection_timeout is not None
        else None,
        "read_from": glide_sync.ReadFrom[online_store_config.read_from.name.upper()],
        "client_az": online_store_config.client_az,
    }
    if "read_from" in params:
        kwargs["read_from"] = _glide_read_from(glide_sync, params["read_from"])
    if "client_az" in params:
        kwargs["client_az"] = str(params["client_az"])

    if online_store_config.redis_type == RedisType.redis_cluster:
        # Cluster nodes do not support SELECT, so `db` is not passed along.
        return glide_sync.GlideClusterClientConfiguration(**kwargs)

    if "db" in params:
        kwargs["database_id"] = int(params["db"])
    return glide_sync.GlideClientConfiguration(**kwargs)


def _create_glide_client(glide_sync, online_store_config: RedisOnlineStoreConfig):
    """Connect a GLIDE client built from the Redis online store config."""
    config = _glide_client_config(glide_sync, online_store_config)
    if online_store_config.redis_type == RedisType.redis_cluster:
        return glide_sync.GlideClusterClient.create(config)
    return glide_sync.GlideClient.create(config)


def _glide_hmget_batch(
    glide_sync,
    client,
    commands: List[Tuple[bytes, List[Union[str, bytes]]]],
) -> List[List[Optional[bytes]]]:
    """Run one HMGET per ``(key, fields)`` pair in a single non-atomic GLIDE batch.

    Replies keep the order of ``commands``, so callers can slice them exactly like a
    redis-py pipeline result.
    """
    batch = (
        glide_sync.ClusterBatch(is_atomic=False)
        if isinstance(client, glide_sync.GlideClusterClient)
        else glide_sync.Batch(is_atomic=False)
    )
    for key, fields in commands:
        batch.hmget(key, fields)

    result = client.exec(batch, raise_on_error=True)
    return list(result) if result else []


class RedisOnlineStore(OnlineStore):
    """
    Redis implementation of the online store interface.

    See https://github.com/feast-dev/feast/blob/master/docs/specs/online_store_format.md#redis-online-store-format
    for more details about the data model for this implementation.

    Attributes:
        _client: Redis connection.
    """

    _client: Optional[Union[Redis, RedisCluster]] = None
    _client_async: Optional[Union[redis_asyncio.Redis, redis_asyncio.RedisCluster]] = (
        None
    )
    # Only set when `client: glide` is configured, so the native extension stays
    # untouched for users who never opt in.
    _glide_client: Optional[Any] = None
    _glide_sync: Optional[Any] = None

    @property
    def async_supported(self) -> SupportedAsyncMethods:
        return SupportedAsyncMethods(read=True, write=True)

    def delete_entity_values(self, config: RepoConfig, join_keys: List[str]):
        client = self._get_client(config.online_store)
        deleted_count = 0
        prefix = _redis_key_prefix(
            join_keys,
            entity_key_serialization_version=config.entity_key_serialization_version,
        )
        project_bytes = config.project.encode("utf8")
        scan_pattern = b"".join(
            [_escape_redis_glob(prefix), b"*", _escape_redis_glob(project_bytes)]
        )

        with client.pipeline(transaction=False) as pipe:
            for _k in client.scan_iter(scan_pattern):
                if not _is_entity_key_for_project(
                    _k,
                    prefix,
                    len(join_keys),
                    project_bytes,
                    config.entity_key_serialization_version,
                ):
                    continue
                pipe.delete(_k)
                deleted_count += 1
            pipe.execute()

        logger.debug(f"Deleted {deleted_count} rows for entity {', '.join(join_keys)}")

    def delete_table(self, config: RepoConfig, table: FeatureView):
        """
        Delete all rows in Redis for a specific feature view: its fields in the
        entity hashes, and the sequence keys online_append wrote for it.

        Args:
            config: Feast config
            table: Feature view to delete
        """
        client = self._get_client(config.online_store)
        self._delete_hash_fields(client, config, table)
        self._delete_sequence_keys(client, config, table)

    def _delete_hash_fields(self, client: Any, config: RepoConfig, table: FeatureView):
        """
        Delete the feature view's fields from the entity hashes.

        Uses a two-phase pipelined approach to avoid an O(K) synchronous hkeys
        call inside the scan loop (N+1 pattern).
        """
        prefix = _redis_key_prefix(
            table.join_keys,
            entity_key_serialization_version=config.entity_key_serialization_version,
        )
        project_bytes = config.project.encode("utf8")

        fv_name = _versioned_fv_name(table, config)
        fv_name_bytes = bytes(fv_name, "utf8")
        redis_hash_keys = [_mmh3(f"{fv_name}:{f.name}") for f in table.features]
        redis_hash_keys.append(bytes(f"_ts:{fv_name}", "utf8"))

        # Phase 1: collect matching entity keys belonging strictly to config.project
        scan_pattern = b"".join(
            [_escape_redis_glob(prefix), b"*", _escape_redis_glob(project_bytes)]
        )
        all_keys = [
            _k
            for _k in client.scan_iter(scan_pattern)
            if _is_entity_key_for_project(
                _k,
                prefix,
                len(table.join_keys),
                project_bytes,
                config.entity_key_serialization_version,
            )
        ]

        if not all_keys:
            logger.debug(f"Deleted 0 rows for feature view {fv_name}")
            return

        # Phase 2: pipeline hkeys for all collected entity keys (1 round trip)
        with client.pipeline(transaction=False) as pipe:
            for _k in all_keys:
                pipe.hkeys(_k)
            all_hkeys = pipe.execute()

        # Phase 3: pipeline all deletions based on phase 2 results (1 round trip)
        deleted_count = 0
        with client.pipeline(transaction=False) as pipe:
            for _k, field_names in zip(all_keys, all_hkeys):
                _tables = {_hk[4:] for _hk in field_names if _hk.startswith(b"_ts:")}
                if fv_name_bytes not in _tables:
                    continue
                if len(_tables) == 1:
                    pipe.delete(_k)
                else:
                    pipe.hdel(_k, *redis_hash_keys)
                deleted_count += 1
            pipe.execute()

        logger.debug(f"Deleted {deleted_count} rows for feature view {fv_name}")

    def _delete_sequence_keys(
        self, client: Any, config: RepoConfig, table: FeatureView
    ) -> None:
        """Delete the feature view's sequence keys written by online_append,
        in this project only."""
        scan_pattern = _escape_redis_glob(_sequence_key_prefix(table, config)) + b"*"
        keys = list(client.scan_iter(scan_pattern))
        if not keys:
            return

        with client.pipeline(transaction=False) as pipe:
            for key in keys:
                pipe.delete(key)
            pipe.execute()

        logger.debug(f"Deleted {len(keys)} sequence keys for feature view {table.name}")

    def update(
        self,
        config: RepoConfig,
        tables_to_delete: Sequence[FeatureView],
        tables_to_keep: Sequence[FeatureView],
        entities_to_delete: Sequence[Entity],
        entities_to_keep: Sequence[Entity],
        partial: bool,
    ):
        """
        Delete data from feature views that are no longer in use.

        Args:
            config: Feast config
            tables_to_delete: Feature views to delete
            tables_to_keep: Feature views to keep
            entities_to_delete: Entities to delete
            entities_to_keep: Entities to keep
            partial: Whether to do a partial update
        """
        online_store_config = config.online_store

        assert isinstance(online_store_config, RedisOnlineStoreConfig)

        if online_store_config.full_scan_for_deletion:
            for table in tables_to_delete:
                self.delete_table(config, table)

    def teardown(
        self,
        config: RepoConfig,
        tables: Sequence[FeatureView],
        entities: Sequence[Entity],
    ):
        """
        We delete the keys in redis for tables/views being removed.
        """
        join_keys_to_delete = set(tuple(table.join_keys) for table in tables)

        for join_keys in join_keys_to_delete:
            self.delete_entity_values(config, list(join_keys))

        if tables:
            client = self._get_client(config.online_store)
            for table in tables:
                self._delete_sequence_keys(client, config, table)

        # Release the native GLIDE client, if one was ever opened, so teardown does
        # not leave its Rust-side resources and file descriptors behind.
        if self._glide_client:
            self._glide_client.close()
            self._glide_client = None

    @staticmethod
    def _parse_connection_string(connection_string: str):
        """
        Reads Redis connections string using format
        for RedisCluster:
            redis1:6379,redis2:6379,skip_full_coverage_check=true,ssl=true,password=...
        for Redis:
            redis_master:6379,db=0,ssl=true,password=...
        """
        startup_nodes = [
            dict(zip(["host", "port"], c.split(":")))
            for c in connection_string.split(",")
            if "=" not in c
        ]
        params = {}
        for c in connection_string.split(","):
            if "=" in c:
                kv = c.split("=", 1)
                try:
                    kv[1] = json.loads(kv[1])
                except json.JSONDecodeError:
                    ...

                it = iter(kv)
                params.update(dict(zip(it, it)))

        return startup_nodes, params

    def _get_client(self, online_store_config: RedisOnlineStoreConfig):
        """
        Creates the Redis client RedisCluster or Redis depending on configuration
        """
        if not self._client:
            startup_nodes, kwargs = self._parse_connection_string(
                online_store_config.connection_string
            )
            if online_store_config.redis_type == RedisType.redis_cluster:
                kwargs["startup_nodes"] = [
                    ClusterNode(**node) for node in startup_nodes
                ]
                self._client = RedisCluster(**kwargs)
            elif online_store_config.redis_type == RedisType.redis_sentinel:
                sentinel_hosts = []

                for item in startup_nodes:
                    sentinel_hosts.append((item["host"], int(item["port"])))

                sentinel = Sentinel(sentinel_hosts, **kwargs)
                master = sentinel.master_for(online_store_config.sentinel_master)
                self._client = master
            else:
                kwargs["host"] = startup_nodes[0]["host"]
                kwargs["port"] = startup_nodes[0]["port"]
                self._client = Redis(**kwargs)
        return self._client

    async def _get_client_async(self, online_store_config: RedisOnlineStoreConfig):
        if not self._client_async:
            startup_nodes, kwargs = self._parse_connection_string(
                online_store_config.connection_string
            )
            if online_store_config.redis_type == RedisType.redis_cluster:
                kwargs["startup_nodes"] = [
                    redis_asyncio.cluster.ClusterNode(**node) for node in startup_nodes
                ]
                self._client_async = redis_asyncio.RedisCluster(**kwargs)
            elif online_store_config.redis_type == RedisType.redis_sentinel:
                sentinel_hosts = []
                for item in startup_nodes:
                    sentinel_hosts.append((item["host"], int(item["port"])))

                sentinel = redis_asyncio.Sentinel(sentinel_hosts, **kwargs)
                master = sentinel.master_for(online_store_config.sentinel_master)
                self._client_async = master
            else:
                kwargs["host"] = startup_nodes[0]["host"]
                kwargs["port"] = startup_nodes[0]["port"]
                self._client_async = redis_asyncio.Redis(**kwargs)
        return self._client_async

    def _get_glide_sync(self):
        """Returns the cached ``glide_sync`` module, importing it on first use."""
        if self._glide_sync is None:
            self._glide_sync = _load_glide_sync()
        return self._glide_sync

    def _get_glide_client(self, online_store_config: RedisOnlineStoreConfig):
        """Creates and caches a GLIDE client built from the online store config."""
        if not self._glide_client:
            self._glide_client = _create_glide_client(
                self._get_glide_sync(), online_store_config
            )
        return self._glide_client

    def online_write_batch(
        self,
        config: RepoConfig,
        table: FeatureView,
        data: List[
            Tuple[EntityKeyProto, Dict[str, ValueProto], datetime, Optional[datetime]]
        ],
        progress: Optional[Callable[[int], Any]],
    ) -> None:
        online_store_config = config.online_store
        assert isinstance(online_store_config, RedisOnlineStoreConfig)

        client = self._get_client(online_store_config)
        project = config.project

        feature_view = _versioned_fv_name(table, config)
        ts_key = f"_ts:{feature_view}"

        if online_store_config.skip_dedup:
            # Single-pipeline fast path: no timestamp read, directly write all rows.
            # Reduces round trips from 2 to 1. Suitable for initial loads or
            # append-only pipelines where out-of-order writes are not a concern.
            with client.pipeline(transaction=False) as pipe:
                for entity_key, values, timestamp, _ in data:
                    redis_key_bin = _redis_key(
                        project,
                        entity_key,
                        entity_key_serialization_version=config.entity_key_serialization_version,
                    )
                    aware_ts = utils.make_tzaware(timestamp)
                    ts = Timestamp()
                    ts.FromDatetime(aware_ts)
                    entity_hset: Dict[Any, Any] = {ts_key: ts.SerializeToString()}
                    for feature_name, val in values.items():
                        f_key = _mmh3(f"{feature_view}:{feature_name}")
                        entity_hset[f_key] = val.SerializeToString()
                    pipe.hset(redis_key_bin, mapping=entity_hset)
                    if online_store_config.key_ttl_seconds:
                        pipe.expire(
                            name=redis_key_bin,
                            time=online_store_config.key_ttl_seconds,
                        )
                results = pipe.execute()
            if progress:
                progress(len(results))
            return

        keys = []
        # redis pipelining optimization: send multiple commands to redis server without waiting for every reply
        with client.pipeline(transaction=False) as pipe:
            # check if a previous record under the key bin exists
            # TODO: investigate if check and set is a better approach rather than pulling all entity ts and then setting
            # it may be significantly slower but avoids potential (rare) race conditions
            for entity_key, _, _, _ in data:
                redis_key_bin = _redis_key(
                    project,
                    entity_key,
                    entity_key_serialization_version=config.entity_key_serialization_version,
                )
                keys.append(redis_key_bin)
                pipe.hmget(redis_key_bin, ts_key)
            prev_event_timestamps = pipe.execute()
            # flattening the list of lists. `hmget` does the lookup assuming a list of keys in the key bin
            prev_event_timestamps = [i[0] for i in prev_event_timestamps]

            # Latest event timestamp queued so far in this batch, per entity key. The
            # reads above all happened before any write, so without this rows sharing
            # an entity key would each compare against the same pre-batch value, all
            # pass the staleness check, and the last one queued would win regardless
            # of its event time.
            batch_latest_nanos: Dict[bytes, int] = {}

            for (
                redis_key_bin,
                prev_event_time,
                (entity_key, values, timestamp, _),
            ) in zip(keys, prev_event_timestamps, data):
                # Convert incoming timestamp to millisecond-aware datetime
                aware_ts = utils.make_tzaware(timestamp)
                # Build protobuf timestamp with nanos
                ts = Timestamp()
                ts.FromDatetime(aware_ts)
                # New timestamp in nanoseconds
                new_total_nanos = ts.seconds * 1_000_000_000 + ts.nanos
                # Compare against existing timestamp (nanosecond precision).
                # A stored epoch timestamp serializes to b"", which is falsy but
                # present; only None means nothing is stored yet.
                prev_total_nanos: Optional[int] = None
                if prev_event_time is not None:
                    prev_ts = Timestamp()
                    prev_ts.ParseFromString(prev_event_time)
                    prev_total_nanos = prev_ts.seconds * 1_000_000_000 + prev_ts.nanos
                # Whichever is newer: the stored value or an earlier row of this batch
                batch_latest = batch_latest_nanos.get(redis_key_bin)
                if prev_total_nanos is None:
                    latest_seen_nanos = batch_latest
                elif batch_latest is None:
                    latest_seen_nanos = prev_total_nanos
                else:
                    latest_seen_nanos = max(prev_total_nanos, batch_latest)
                # Skip only if older OR exact same instant (tiles: only if older)
                if _is_stale(entity_key, new_total_nanos, latest_seen_nanos):
                    if progress:
                        progress(1)
                    continue
                batch_latest_nanos[redis_key_bin] = new_total_nanos
                # Store full timestamp (seconds + nanos)
                entity_hset = {ts_key: ts.SerializeToString()}

                for feature_name, val in values.items():
                    f_key = _mmh3(f"{feature_view}:{feature_name}")
                    entity_hset[f_key] = val.SerializeToString()

                pipe.hset(redis_key_bin, mapping=entity_hset)

                if online_store_config.key_ttl_seconds:
                    pipe.expire(
                        name=redis_key_bin, time=online_store_config.key_ttl_seconds
                    )
            results = pipe.execute()
            if progress:
                progress(len(results))

    async def online_write_batch_async(
        self,
        config: RepoConfig,
        table: FeatureView,
        data: List[
            Tuple[EntityKeyProto, Dict[str, ValueProto], datetime, Optional[datetime]]
        ],
        progress: Optional[Callable[[int], Any]],
    ) -> None:
        """Async version of online_write_batch using the async Redis client."""
        online_store_config = config.online_store
        assert isinstance(online_store_config, RedisOnlineStoreConfig)

        client = await self._get_client_async(online_store_config)
        project = config.project

        feature_view = _versioned_fv_name(table, config)
        ts_key = f"_ts:{feature_view}"

        if online_store_config.skip_dedup:
            async with client.pipeline(transaction=False) as pipe:
                for entity_key, values, timestamp, _ in data:
                    redis_key_bin = _redis_key(
                        project,
                        entity_key,
                        entity_key_serialization_version=config.entity_key_serialization_version,
                    )
                    aware_ts = utils.make_tzaware(timestamp)
                    ts = Timestamp()
                    ts.FromDatetime(aware_ts)
                    entity_hset: Dict[Any, Any] = {ts_key: ts.SerializeToString()}
                    for feature_name, val in values.items():
                        f_key = _mmh3(f"{feature_view}:{feature_name}")
                        entity_hset[f_key] = val.SerializeToString()
                    pipe.hset(redis_key_bin, mapping=entity_hset)
                    if online_store_config.key_ttl_seconds:
                        pipe.expire(
                            name=redis_key_bin,
                            time=online_store_config.key_ttl_seconds,
                        )
                results = await pipe.execute()
            if progress:
                progress(len(results))
            return

        keys = []
        async with client.pipeline(transaction=False) as pipe:
            for entity_key, _, _, _ in data:
                redis_key_bin = _redis_key(
                    project,
                    entity_key,
                    entity_key_serialization_version=config.entity_key_serialization_version,
                )
                keys.append(redis_key_bin)
                pipe.hmget(redis_key_bin, ts_key)
            prev_event_timestamps = await pipe.execute()

        prev_event_timestamps = [i[0] for i in prev_event_timestamps]

        # See online_write_batch: guards against rows in this batch that share an
        # entity key overwriting each other out of event-time order.
        batch_latest_nanos: Dict[bytes, int] = {}

        async with client.pipeline(transaction=False) as pipe:
            for (
                redis_key_bin,
                prev_event_time,
                (entity_key, values, timestamp, _),
            ) in zip(keys, prev_event_timestamps, data):
                aware_ts = utils.make_tzaware(timestamp)
                ts = Timestamp()
                ts.FromDatetime(aware_ts)
                new_total_nanos = ts.seconds * 1_000_000_000 + ts.nanos

                # See online_write_batch: b"" is a stored epoch timestamp,
                # only None means nothing is stored yet.
                prev_total_nanos: Optional[int] = None
                if prev_event_time is not None:
                    prev_ts = Timestamp()
                    prev_ts.ParseFromString(prev_event_time)
                    prev_total_nanos = prev_ts.seconds * 1_000_000_000 + prev_ts.nanos
                batch_latest = batch_latest_nanos.get(redis_key_bin)
                if prev_total_nanos is None:
                    latest_seen_nanos = batch_latest
                elif batch_latest is None:
                    latest_seen_nanos = prev_total_nanos
                else:
                    latest_seen_nanos = max(prev_total_nanos, batch_latest)
                if _is_stale(entity_key, new_total_nanos, latest_seen_nanos):
                    if progress:
                        progress(1)
                    continue
                batch_latest_nanos[redis_key_bin] = new_total_nanos

                entity_hset = {ts_key: ts.SerializeToString()}
                for feature_name, val in values.items():
                    f_key = _mmh3(f"{feature_view}:{feature_name}")
                    entity_hset[f_key] = val.SerializeToString()

                pipe.hset(redis_key_bin, mapping=entity_hset)
                if online_store_config.key_ttl_seconds:
                    pipe.expire(
                        name=redis_key_bin, time=online_store_config.key_ttl_seconds
                    )

            results = await pipe.execute()
            if progress:
                progress(len(results))

    def online_append(
        self,
        config: RepoConfig,
        table: FeatureView,
        data: List[
            Tuple[EntityKeyProto, Dict[str, ValueProto], datetime, Optional[datetime]]
        ],
        progress: Optional[Callable[[int], Any]] = None,
    ) -> None:
        """
        Appends rows to a sorted set per entity and feature view, instead of
        overwriting the entity's hash.

        - Key: ``seq:<project>:<feature view>:`` + the entity's hash key.
          delete_table and teardown delete these keys too.
        - Member: the event time as an 8-byte big-endian signed integer of
          microseconds, followed by the row's feature values as a serialized
          ``feast.types.Map``. Writing the same event time and values again
          adds nothing, so re-materializing a time range doesn't add duplicates.
        - Score: the event time from _epoch_micros.
        - Limits: after each ZADD, drop events older than max_age, then keep the
          newest max_length. Not atomic: readers should read at most max_length.
        - TTL: only key_ttl_seconds, the same as the hash keys.
        """
        online_store_config = config.online_store
        assert isinstance(online_store_config, RedisOnlineStoreConfig)

        client = self._get_client(online_store_config)
        events_by_key = self._group_append_events(config, table, data)
        max_length, cutoff = self._append_limits(table)
        with client.pipeline(transaction=False) as pipe:
            for redis_key_bin, events in events_by_key.items():
                pipe.zadd(redis_key_bin, events)
                if cutoff is not None:
                    pipe.zremrangebyscore(redis_key_bin, "-inf", f"({cutoff}")
                if max_length:
                    pipe.zremrangebyrank(redis_key_bin, 0, -(max_length + 1))
                if online_store_config.key_ttl_seconds:
                    pipe.expire(
                        name=redis_key_bin, time=online_store_config.key_ttl_seconds
                    )
            pipe.execute()

        if progress:
            progress(len(data))

    async def online_append_async(
        self,
        config: RepoConfig,
        table: FeatureView,
        data: List[
            Tuple[EntityKeyProto, Dict[str, ValueProto], datetime, Optional[datetime]]
        ],
        progress: Optional[Callable[[int], Any]] = None,
    ) -> None:
        """Async version of online_append using the async Redis client."""
        online_store_config = config.online_store
        assert isinstance(online_store_config, RedisOnlineStoreConfig)

        client = await self._get_client_async(online_store_config)
        events_by_key = self._group_append_events(config, table, data)
        max_length, cutoff = self._append_limits(table)
        async with client.pipeline(transaction=False) as pipe:
            for redis_key_bin, events in events_by_key.items():
                pipe.zadd(redis_key_bin, events)
                if cutoff is not None:
                    pipe.zremrangebyscore(redis_key_bin, "-inf", f"({cutoff}")
                if max_length:
                    pipe.zremrangebyrank(redis_key_bin, 0, -(max_length + 1))
                if online_store_config.key_ttl_seconds:
                    pipe.expire(
                        name=redis_key_bin, time=online_store_config.key_ttl_seconds
                    )
            await pipe.execute()

        if progress:
            progress(len(data))

    def _group_append_events(
        self,
        config: RepoConfig,
        table: FeatureView,
        data: List[
            Tuple[EntityKeyProto, Dict[str, ValueProto], datetime, Optional[datetime]]
        ],
    ) -> Dict[bytes, Dict[Union[str, bytes], int]]:
        """Group rows by key, so each key gets one ZADD and one trim per batch."""
        # str | bytes keys match zadd's mapping type in the redis stubs.
        events_by_key: Dict[bytes, Dict[Union[str, bytes], int]] = {}
        for entity_key, values, timestamp, _ in data:
            redis_key_bin = self._sequence_key(config, table, entity_key)
            event_micros = _epoch_micros(timestamp)
            member = struct.pack(">q", event_micros) + MapProto(
                val=values
            ).SerializeToString(deterministic=True)
            events_by_key.setdefault(redis_key_bin, {})[member] = event_micros
        return events_by_key

    def _append_limits(self, table: FeatureView) -> Tuple[Optional[int], Optional[int]]:
        """Return max_length and the max_age cutoff in microseconds."""
        online_config = table.online_config
        max_length = online_config.max_length if online_config else None
        max_age = online_config.max_age if online_config else None
        cutoff = _epoch_micros(utils._utc_now() - max_age) if max_age else None
        return max_length, cutoff

    def _sequence_key(
        self, config: RepoConfig, table: FeatureView, entity_key: EntityKeyProto
    ) -> bytes:
        """Return the sorted set key that holds an entity's events."""
        return _sequence_key_prefix(table, config) + _redis_key(
            config.project,
            entity_key,
            entity_key_serialization_version=config.entity_key_serialization_version,
        )

    def online_read_sequence(
        self,
        config: RepoConfig,
        table: FeatureView,
        entity_keys: List[EntityKeyProto],
        requested_features: Optional[List[str]] = None,
        limit: int = 10,
        offset: int = 0,
        order: str = "desc",
    ) -> List[List[Tuple[datetime, Dict[str, ValueProto]]]]:
        """
        Reads events from the sorted sets written by online_append, one
        ZREVRANGEBYSCORE (desc) or ZRANGEBYSCORE (asc) per entity key, in one
        pipeline.

        - Events older than max_age are skipped, since trimming only runs on write.
        - Reads stop at max_length, since a key can briefly hold more between
          ZADD and the trim.
        - offset counts from the newest (desc) or oldest (asc) event, so new
          writes shift the pages.
        """
        online_store_config = config.online_store
        assert isinstance(online_store_config, RedisOnlineStoreConfig)

        num, min_score = self._sequence_read_args(table, limit, offset, order)
        if num <= 0:
            return [[] for _ in entity_keys]

        client = self._get_client(online_store_config)
        with client.pipeline(transaction=False) as pipe:
            for entity_key in entity_keys:
                self._queue_sequence_read(
                    pipe,
                    self._sequence_key(config, table, entity_key),
                    order,
                    offset,
                    num,
                    min_score,
                )
            results = pipe.execute()

        return self._decode_sequences(results, table, requested_features)

    async def online_read_sequence_async(
        self,
        config: RepoConfig,
        table: FeatureView,
        entity_keys: List[EntityKeyProto],
        requested_features: Optional[List[str]] = None,
        limit: int = 10,
        offset: int = 0,
        order: str = "desc",
    ) -> List[List[Tuple[datetime, Dict[str, ValueProto]]]]:
        """Async version of online_read_sequence using the async Redis client."""
        online_store_config = config.online_store
        assert isinstance(online_store_config, RedisOnlineStoreConfig)

        num, min_score = self._sequence_read_args(table, limit, offset, order)
        if num <= 0:
            return [[] for _ in entity_keys]

        client = await self._get_client_async(online_store_config)
        async with client.pipeline(transaction=False) as pipe:
            for entity_key in entity_keys:
                self._queue_sequence_read(
                    pipe,
                    self._sequence_key(config, table, entity_key),
                    order,
                    offset,
                    num,
                    min_score,
                )
            results = await pipe.execute()

        return self._decode_sequences(results, table, requested_features)

    def _sequence_read_args(
        self, table: FeatureView, limit: int, offset: int, order: str
    ) -> Tuple[int, Union[int, str]]:
        """Validate the arguments. Return the count to read, capped at
        max_length, and the lowest score to read."""
        online_config = table.online_config
        if online_config is None or online_config.mode != "sequence":
            raise ValueError(
                f"Feature view {table.name} must use online_config mode='sequence'."
            )
        if limit < 1:
            raise ValueError("limit must be at least 1.")
        if offset < 0:
            raise ValueError("offset must not be negative.")
        if order not in ("desc", "asc"):
            raise ValueError("order must be either 'desc' or 'asc'.")

        num = limit
        if online_config.max_length:
            num = min(limit, online_config.max_length - offset)
        _, cutoff = self._append_limits(table)
        return num, cutoff if cutoff is not None else "-inf"

    @staticmethod
    def _queue_sequence_read(
        pipe: Any,
        redis_key_bin: bytes,
        order: str,
        offset: int,
        num: int,
        min_score: Union[int, str],
    ) -> None:
        if order == "desc":
            pipe.zrevrangebyscore(redis_key_bin, "+inf", min_score, offset, num)
        else:
            pipe.zrangebyscore(redis_key_bin, min_score, "+inf", offset, num)

    @staticmethod
    def _decode_sequences(
        results: List[List[ByteString]],
        table: FeatureView,
        requested_features: Optional[List[str]],
    ) -> List[List[Tuple[datetime, Dict[str, ValueProto]]]]:
        """Decode members written by _group_append_events into events."""
        feature_names = requested_features or [f.name for f in table.features]
        epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
        sequences = []
        for members in results:
            events = []
            for member in members:
                member = bytes(member)
                (event_micros,) = struct.unpack(">q", member[:8])
                values = MapProto.FromString(member[8:]).val
                events.append(
                    (
                        epoch + timedelta(microseconds=event_micros),
                        {
                            name: values[name] if name in values else ValueProto()
                            for name in feature_names
                        },
                    )
                )
            sequences.append(events)
        return sequences

    def _generate_redis_keys_for_entities(
        self, config: RepoConfig, entity_keys: List[EntityKeyProto]
    ) -> List[bytes]:
        project = config.project
        version = config.entity_key_serialization_version
        project_bytes = project.encode("utf-8")
        return [
            serialize_entity_key(ek, entity_key_serialization_version=version)
            + project_bytes
            for ek in entity_keys
        ]

    def _generate_hset_keys_for_features(
        self,
        feature_view: FeatureView,
        requested_features: Optional[List[str]] = None,
        fv_name_override: Optional[str] = None,
    ) -> Tuple[List[str], List[Union[str, bytes]]]:
        if not requested_features:
            requested_features = [f.name for f in feature_view.features]

        fv_name = fv_name_override or feature_view.name
        hset_keys: List[Union[str, bytes]] = [
            _mmh3(f"{fv_name}:{k}") for k in requested_features
        ]

        ts_key = f"_ts:{fv_name}"
        hset_keys.append(ts_key)
        requested_features.append(ts_key)

        return requested_features, hset_keys

    def _convert_redis_values_to_protobuf(
        self,
        redis_values: Sequence[Sequence[Optional[ByteString]]],
        feature_view: str,
        requested_features: List[str],
    ) -> List[Tuple[Optional[datetime], Optional[Dict[str, ValueProto]]]]:
        return [
            self._get_features_for_entity(values, feature_view, requested_features)
            for values in redis_values
        ]

    def _read_hash_fields(
        self,
        config: RepoConfig,
        commands: List[Tuple[bytes, List[Union[str, bytes]]]],
    ) -> List[List[Optional[ByteString]]]:
        """Fetch one HMGET reply per ``(key, fields)`` pair, in the given order.

        Defaults to a single redis-py pipeline. When ``client: glide`` is configured
        the same commands run as one non-atomic GLIDE batch, so the fetch runs off the
        GIL instead of in Python per command.
        """
        online_store_config = config.online_store
        assert isinstance(online_store_config, RedisOnlineStoreConfig)

        if online_store_config.client == RedisClient.glide:
            return _glide_hmget_batch(
                self._get_glide_sync(),
                self._get_glide_client(online_store_config),
                commands,
            )

        client = self._get_client(online_store_config)
        with client.pipeline(transaction=False) as pipe:
            for redis_key, fields in commands:
                pipe.hmget(redis_key, fields)
            return pipe.execute()

    def online_read(
        self,
        config: RepoConfig,
        table: FeatureView,
        entity_keys: List[EntityKeyProto],
        requested_features: Optional[List[str]] = None,
    ) -> List[Tuple[Optional[datetime], Optional[Dict[str, ValueProto]]]]:
        feature_view = table
        fv_name = _versioned_fv_name(table, config)

        requested_features, hset_keys = self._generate_hset_keys_for_features(
            feature_view, requested_features, fv_name_override=fv_name
        )
        keys = self._generate_redis_keys_for_entities(config, entity_keys)

        redis_values = self._read_hash_fields(
            config, [(redis_key, hset_keys) for redis_key in keys]
        )

        return self._convert_redis_values_to_protobuf(
            redis_values, fv_name, requested_features
        )

    async def online_read_async(
        self,
        config: RepoConfig,
        table: FeatureView,
        entity_keys: List[EntityKeyProto],
        requested_features: Optional[List[str]] = None,
    ) -> List[Tuple[Optional[datetime], Optional[Dict[str, ValueProto]]]]:
        online_store_config = config.online_store
        assert isinstance(online_store_config, RedisOnlineStoreConfig)

        client = await self._get_client_async(online_store_config)
        feature_view = table
        fv_name = _versioned_fv_name(table, config)

        requested_features, hset_keys = self._generate_hset_keys_for_features(
            feature_view, requested_features, fv_name_override=fv_name
        )
        keys = self._generate_redis_keys_for_entities(config, entity_keys)

        async with client.pipeline(transaction=False) as pipe:
            for redis_key_bin in keys:
                pipe.hmget(redis_key_bin, hset_keys)
            redis_values = await pipe.execute()

        return self._convert_redis_values_to_protobuf(
            redis_values, fv_name, requested_features
        )

    def _read_features_per_fv(
        self,
        config: RepoConfig,
        grouped_refs,
        join_key_values,
        entity_name_to_join_key_map,
        online_features_response,
        full_feature_names: bool,
        include_feature_view_version_metadata: bool,
    ) -> None:
        """Batch all per-FV HMGET commands into a single Redis pipeline."""
        work_items = []
        for table, requested_features in grouped_refs:
            table_entity_values, idxs, output_len = utils._get_unique_entities(
                table, join_key_values, entity_name_to_join_key_map
            )
            entity_key_protos = utils._get_entity_key_protos(table_entity_values)
            fv_name = _versioned_fv_name(table, config)
            redis_keys = self._generate_redis_keys_for_entities(
                config, entity_key_protos
            )
            req_features, hset_keys = self._generate_hset_keys_for_features(
                table, requested_features, fv_name_override=fv_name
            )
            work_items.append(
                (table, req_features, fv_name, hset_keys, redis_keys, idxs, output_len)
            )

        if work_items:
            all_results = self._read_hash_fields(
                config,
                [
                    (redis_key, hset_keys)
                    for _, _, _, hset_keys, redis_keys, _, _ in work_items
                    for redis_key in redis_keys
                ],
            )

            offset = 0
            for (
                table,
                req_features,
                fv_name,
                _,
                redis_keys,
                idxs,
                output_len,
            ) in work_items:
                n = len(redis_keys)
                redis_values = all_results[offset : offset + n]
                offset += n

                read_rows = self._convert_redis_values_to_protobuf(
                    redis_values, fv_name, req_features
                )

                utils._populate_response_from_feature_data(
                    req_features,
                    read_rows,
                    idxs,
                    online_features_response,
                    full_feature_names,
                    table,
                    output_len,
                    include_feature_view_version_metadata,
                )

    async def _read_features_per_fv_async(
        self,
        config: RepoConfig,
        grouped_refs,
        join_key_values,
        entity_name_to_join_key_map,
        online_features_response,
        full_feature_names: bool,
        include_feature_view_version_metadata: bool,
    ) -> None:
        """Async version: batch all per-FV HMGET into a single async pipeline."""
        work_items = []
        for table, requested_features in grouped_refs:
            table_entity_values, idxs, output_len = utils._get_unique_entities(
                table, join_key_values, entity_name_to_join_key_map
            )
            entity_key_protos = utils._get_entity_key_protos(table_entity_values)
            fv_name = _versioned_fv_name(table, config)
            redis_keys = self._generate_redis_keys_for_entities(
                config, entity_key_protos
            )
            req_features, hset_keys = self._generate_hset_keys_for_features(
                table, requested_features, fv_name_override=fv_name
            )
            work_items.append(
                (table, req_features, fv_name, hset_keys, redis_keys, idxs, output_len)
            )

        if work_items:
            client = await self._get_client_async(config.online_store)
            async with client.pipeline(transaction=False) as pipe:
                for _, _, _, hset_keys, redis_keys, _, _ in work_items:
                    for redis_key in redis_keys:
                        pipe.hmget(redis_key, hset_keys)
                all_results = await pipe.execute()

            offset = 0
            for (
                table,
                req_features,
                fv_name,
                _,
                redis_keys,
                idxs,
                output_len,
            ) in work_items:
                n = len(redis_keys)
                redis_values = all_results[offset : offset + n]
                offset += n

                read_rows = self._convert_redis_values_to_protobuf(
                    redis_values, fv_name, req_features
                )

                utils._populate_response_from_feature_data(
                    req_features,
                    read_rows,
                    idxs,
                    online_features_response,
                    full_feature_names,
                    table,
                    output_len,
                    include_feature_view_version_metadata,
                )

    def _get_features_for_entity(
        self,
        values: Sequence[Optional[ByteString]],
        feature_view: str,
        requested_features: List[str],
    ) -> Tuple[Optional[datetime], Optional[Dict[str, ValueProto]]]:
        res_val = dict(zip(requested_features, values))

        res_ts = Timestamp()
        ts_key = f"_ts:{feature_view}"
        ts_val = res_val.pop(ts_key)
        if ts_val:
            res_ts.ParseFromString(ts_val)

        res: Dict[str, ValueProto] = {}
        for feature_name, val_bin in res_val.items():
            val = ValueProto()
            if val_bin:
                val.ParseFromString(val_bin)
            res[feature_name] = val

        if not res:
            return None, None

        total_seconds = res_ts.seconds + res_ts.nanos / 1_000_000_000.0
        timestamp = datetime.fromtimestamp(total_seconds, tz=timezone.utc)

        return timestamp, res
