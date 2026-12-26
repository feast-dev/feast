from __future__ import absolute_import

from collections import defaultdict
from datetime import datetime
from typing import (
    Any,
    Callable,
    Dict,
    List,
    Literal,
    NamedTuple,
    Optional,
    Sequence,
    Tuple,
)

import pymysql
from pydantic import NonNegativeInt, StrictStr
from pymysql.connections import Connection
from pymysql.cursors import Cursor

from feast import Entity, FeatureView, RepoConfig, utils
from feast.infra.key_encoding_utils import serialize_entity_key
from feast.infra.online_stores.helpers import compute_table_id
from feast.infra.online_stores.online_store import OnlineStore
from feast.protos.feast.types.EntityKey_pb2 import EntityKey as EntityKeyProto
from feast.protos.feast.types.Value_pb2 import Value as ValueProto
from feast.repo_config import FeastConfigBaseModel
from feast.utils import to_naive_utc

# Default for ``max_batched_result_rows``: the largest request, measured as entity
# rows x feature views, that is read in one batched statement. The batched result
# holds every feature view's rows at once, so its peak memory grows with the number
# of views. Past the limit the generic path is used instead, which reads and
# releases a single view at a time. Same default as the other batching stores.
MAX_BATCHED_RESULT_ROWS = 2048


class _BatchedRead(NamedTuple):
    """One feature view's share of a batched online read."""

    table: FeatureView
    requested_features: List[str]
    keys: List[str]
    idxs: Tuple[List[int], ...]
    output_len: int


class MySQLOnlineStoreConfig(FeastConfigBaseModel):
    """
    Configuration for the MySQL online store.
    NOTE: The class *must* end with the `OnlineStoreConfig` suffix.
    """

    type: Literal["mysql"] = "mysql"

    host: Optional[StrictStr] = None
    user: Optional[StrictStr] = None
    password: Optional[StrictStr] = None
    database: Optional[StrictStr] = None
    port: Optional[int] = None
    batch_write: Optional[bool] = False
    batch_size: Optional[int] = None
    max_batched_result_rows: NonNegativeInt = MAX_BATCHED_RESULT_ROWS
    """Largest request, as entity rows x feature views, read in one batched statement.
    Set to 0 to always read one feature view at a time."""


class MySQLOnlineStore(OnlineStore):
    """
    An online store implementation that uses MySQL.
    NOTE: The class *must* end with the `OnlineStore` suffix.
    """

    _conn: Optional[Connection] = None

    def _get_conn(self, config: RepoConfig) -> Connection:
        online_store_config = config.online_store
        assert isinstance(online_store_config, MySQLOnlineStoreConfig)

        if not self._conn:
            self._conn = pymysql.connect(
                host=online_store_config.host or "127.0.0.1",
                user=online_store_config.user or "test",
                password=online_store_config.password or "test",
                database=online_store_config.database or "feast",
                port=online_store_config.port or 3306,
                autocommit=(not online_store_config.batch_write),
            )
        else:
            # MySQL closes connections that sit idle longer than wait_timeout
            # (8 hours by default) and pymysql doesn't reconnect by itself, so
            # without this every call after an idle night fails.
            self._conn.ping(reconnect=True)
        return self._conn

    def online_write_batch(
        self,
        config: RepoConfig,
        table: FeatureView,
        data: List[
            Tuple[EntityKeyProto, Dict[str, ValueProto], datetime, Optional[datetime]]
        ],
        progress: Optional[Callable[[int], Any]],
    ) -> None:
        conn = self._get_conn(config)
        cur = conn.cursor()

        project = config.project
        versioning = config.registry.enable_online_feature_view_versioning

        batch_write = config.online_store.batch_write
        if not batch_write:
            for entity_key, values, timestamp, created_ts in data:
                entity_key_bin = serialize_entity_key(
                    entity_key,
                    entity_key_serialization_version=3,
                ).hex()
                timestamp = to_naive_utc(timestamp)
                if created_ts is not None:
                    created_ts = to_naive_utc(created_ts)

                for feature_name, val in values.items():
                    self.write_to_table(
                        created_ts,
                        cur,
                        entity_key_bin,
                        feature_name,
                        project,
                        table,
                        timestamp,
                        val,
                        versioning,
                    )
                conn.commit()
                if progress:
                    progress(1)
        else:
            batch_size = config.online_store.bacth_size
            if not batch_size or batch_size < 2:
                raise ValueError("Batch size must be at least 2")
            insert_values = []
            for entity_key, values, timestamp, created_ts in data:
                entity_key_bin = serialize_entity_key(
                    entity_key,
                    entity_key_serialization_version=2,
                ).hex()
                timestamp = to_naive_utc(timestamp)
                if created_ts is not None:
                    created_ts = to_naive_utc(created_ts)

                for feature_name, val in values.items():
                    serialized_val = val.SerializeToString()
                    insert_values.append(
                        (
                            entity_key_bin,
                            feature_name,
                            serialized_val,
                            timestamp,
                            created_ts,
                        )
                    )

                    if len(insert_values) >= batch_size:
                        try:
                            self._execute_batch(
                                cur, project, table, insert_values, versioning
                            )
                            conn.commit()
                            if progress:
                                progress(len(insert_values))
                        except Exception as e:
                            conn.rollback()
                            raise e
                        insert_values.clear()

            if insert_values:
                try:
                    self._execute_batch(cur, project, table, insert_values, versioning)
                    conn.commit()
                    if progress:
                        progress(len(insert_values))
                except Exception as e:
                    conn.rollback()
                    raise e

    def _execute_batch(
        self, cur, project, table, insert_values, enable_versioning=False
    ):
        table_name = _table_id(project, table, enable_versioning)
        try:
            cur.executemany(_upsert_sql(table_name), insert_values)
        except Exception as e:
            first_sample = insert_values[0] if insert_values else None
            raise RuntimeError(
                f"Failed to execute batch insert into table '{table_name}' "
                f"(rows={len(insert_values)}, sample={first_sample}): {e}"
            ) from e

    @staticmethod
    def write_to_table(
        created_ts,
        cur,
        entity_key_bin,
        feature_name,
        project,
        table,
        timestamp,
        val,
        enable_versioning=False,
    ) -> None:
        cur.execute(
            _upsert_sql(_table_id(project, table, enable_versioning)),
            (
                entity_key_bin,
                feature_name,
                val.SerializeToString(),
                timestamp,
                created_ts,
            ),
        )

    def online_read(
        self,
        config: RepoConfig,
        table: FeatureView,
        entity_keys: List[EntityKeyProto],
        requested_features: Optional[List[str]] = None,
    ) -> List[Tuple[Optional[datetime], Optional[Dict[str, ValueProto]]]]:
        conn = self._get_conn(config)
        cur = conn.cursor()

        selected = set(requested_features) if requested_features is not None else None
        result: List[Tuple[Optional[datetime], Optional[Dict[str, Any]]]] = []

        project = config.project
        versioning = config.registry.enable_online_feature_view_versioning
        for entity_key in entity_keys:
            entity_key_bin = serialize_entity_key(
                entity_key,
                entity_key_serialization_version=3,
            ).hex()

            cur.execute(
                f"SELECT feature_name, value, event_ts FROM {_table_id(project, table, versioning)} WHERE entity_key = %s",
                (entity_key_bin,),
            )

            res = {}
            res_ts: Optional[datetime] = None
            records = cur.fetchall()
            if records:
                for feature_name, val_bin, ts in records:
                    if selected is not None and feature_name not in selected:
                        continue
                    val = ValueProto()
                    val.ParseFromString(val_bin)
                    res[feature_name] = val
                    res_ts = ts

            if not res:
                result.append((None, None))
            else:
                result.append((res_ts, res))
        return result

    def _read_features_per_fv(
        self,
        config: RepoConfig,
        grouped_refs: List,
        join_key_values: Dict,
        entity_name_to_join_key_map: Dict,
        online_features_response,
        full_feature_names: bool,
        include_feature_view_version_metadata: bool,
    ) -> None:
        """Read every requested feature view with a single statement.

        The generic path runs one query per entity key for each feature view. Each
        feature view lives in its own table here, so the reads can be combined with
        UNION ALL and split apart again afterwards.
        """
        if not self._should_batch(config, grouped_refs, join_key_values):
            return super()._read_features_per_fv(
                config,
                grouped_refs,
                join_key_values,
                entity_name_to_join_key_map,
                online_features_response,
                full_feature_names,
                include_feature_view_version_metadata,
            )

        # Feature views can be keyed on different entities, so the keys are resolved
        # per view rather than shared.
        reads = []
        for table, requested_features in grouped_refs:
            table_entity_values, idxs, output_len = utils._get_unique_entities(
                table, join_key_values, entity_name_to_join_key_map
            )
            keys = [
                # The same key online_read looks up, whatever version is configured.
                serialize_entity_key(
                    entity_key,
                    entity_key_serialization_version=3,
                ).hex()
                for entity_key in utils._get_entity_key_protos(table_entity_values)
            ]
            reads.append(
                _BatchedRead(table, requested_features, keys, idxs, output_len)
            )

        # One bucket per feature view, mapping an entity key to its feature rows.
        buckets: List[Dict[str, List[Tuple]]] = [defaultdict(list) for _ in reads]
        query, params = self._construct_batched_query_and_params(config, reads)
        if query:
            with self._get_conn(config).cursor() as cur:
                cur.execute(query, params)
                for tag, entity_key, feature_name, val_bin, ts in cur:
                    buckets[tag][entity_key].append((feature_name, val_bin, ts))

        for read, bucket in zip(reads, buckets):
            utils._populate_response_from_feature_data(
                read.requested_features,
                self._rows_from_bucket(read, bucket),
                read.idxs,
                online_features_response,
                full_feature_names,
                read.table,
                read.output_len,
                include_feature_view_version_metadata,
            )

    @staticmethod
    def _should_batch(
        config: RepoConfig, grouped_refs: List, join_key_values: Dict
    ) -> bool:
        """Whether to read this request's feature views in one batched statement.

        The size is estimated from the request shape: the number of entity rows is
        an upper bound on the unique keys any one view will read. See
        :data:`MAX_BATCHED_RESULT_ROWS`.
        """
        if len(grouped_refs) < 2:
            return False
        entity_rows = max(
            (len(values) for values in join_key_values.values()), default=0
        )
        limit = config.online_store.max_batched_result_rows
        return entity_rows * len(grouped_refs) <= limit

    @staticmethod
    def _construct_batched_query_and_params(
        config: RepoConfig, reads: List[_BatchedRead]
    ) -> Tuple[str, List[str]]:
        """UNION ALL the per feature view reads into one statement.

        Each branch selects a constant tag, since two feature views can return the
        same entity key and feature name. A view with no keys or no features to look
        up has no branch; the query is empty if that holds for every view.
        """
        versioning = config.registry.enable_online_feature_view_versioning
        branches: List[str] = []
        params: List[str] = []
        for tag, read in enumerate(reads):
            if not read.keys or not read.requested_features:
                continue
            # MySQL refuses a UNION of columns whose collations differ, which tables
            # created under different server defaults have. Hence the explicit one.
            # The feature filter uses the converted column to stay out of the index
            # range: MySQL plans two IN lists as keys x features ranges, and scans the
            # whole table once those exceed range_optimizer_max_mem_size.
            branches.append(
                f"SELECT {tag} AS fv_tag, "
                "CONVERT(entity_key USING utf8mb4) COLLATE utf8mb4_bin AS entity_key, "
                "CONVERT(feature_name USING utf8mb4) COLLATE utf8mb4_bin AS feature_name, "
                "value, event_ts "
                f"FROM {_table_id(config.project, read.table, versioning)} "
                f"WHERE entity_key IN ({_placeholders(read.keys)}) "
                "AND CONVERT(feature_name USING utf8mb4) COLLATE utf8mb4_bin "
                f"IN ({_placeholders(read.requested_features)})"
            )
            params.extend(read.keys)
            params.extend(read.requested_features)
        return " UNION ALL ".join(branches), params

    @staticmethod
    def _rows_from_bucket(
        read: _BatchedRead, bucket: Dict[str, List[Tuple]]
    ) -> List[Tuple[Optional[datetime], Optional[Dict[str, ValueProto]]]]:
        """Build what online_read returns for one view, in the order of its keys."""
        # SQL compares names by collation, and even utf8mb4_bin ignores trailing
        # spaces. Compare exactly, as online_read does.
        selected = set(read.requested_features)
        result: List[Tuple[Optional[datetime], Optional[Dict[str, ValueProto]]]] = []
        for key in read.keys:
            res: Dict[str, ValueProto] = {}
            res_ts: Optional[datetime] = None
            for feature_name, val_bin, ts in bucket.get(key, ()):
                if feature_name not in selected:
                    continue
                val = ValueProto()
                val.ParseFromString(val_bin)
                res[feature_name] = val
                res_ts = ts
            result.append((res_ts, res) if res else (None, None))
        return result

    def update(
        self,
        config: RepoConfig,
        tables_to_delete: Sequence[FeatureView],
        tables_to_keep: Sequence[FeatureView],
        entities_to_delete: Sequence[Entity],
        entities_to_keep: Sequence[Entity],
        partial: bool,
    ) -> None:
        conn = self._get_conn(config)
        cur = conn.cursor()
        project = config.project
        versioning = config.registry.enable_online_feature_view_versioning

        # We don't create any special state for the entities in this implementation.
        for table in tables_to_keep:
            table_name = _table_id(project, table, versioning)
            index_name = f"{table_name}_ek"
            cur.execute(
                f"""CREATE TABLE IF NOT EXISTS {table_name} (entity_key VARCHAR(512),
                feature_name VARCHAR(256),
                value BLOB,
                event_ts timestamp NULL DEFAULT NULL,
                created_ts timestamp NULL DEFAULT NULL,
                PRIMARY KEY(entity_key, feature_name))"""
            )

            index_exists = cur.execute(
                f"""
                SELECT 1 FROM information_schema.statistics
                WHERE table_schema = DATABASE() AND table_name = '{table_name}' AND index_name = '{index_name}'
                """
            )
            if not index_exists:
                cur.execute(
                    f"ALTER TABLE {table_name} ADD INDEX {index_name} (entity_key);"
                )

        for table in tables_to_delete:
            if versioning:
                _drop_all_version_tables(cur, project, table)
            else:
                _drop_table_and_index(cur, _table_id(project, table))

    def teardown(
        self,
        config: RepoConfig,
        tables: Sequence[FeatureView],
        entities: Sequence[Entity],
    ) -> None:
        conn = self._get_conn(config)
        cur = conn.cursor()
        project = config.project
        versioning = config.registry.enable_online_feature_view_versioning

        for table in tables:
            if versioning:
                _drop_all_version_tables(cur, project, table)
            else:
                _drop_table_and_index(cur, _table_id(project, table))


def _placeholders(values: Sequence[str]) -> str:
    return ", ".join(["%s"] * len(values))


def _upsert_sql(table_name: str) -> str:
    # Only replace a stored row with one at least as new, so a late or
    # backfilled write can't roll the entity back to an older value.
    # MySQL applies these assignments left to right, so event_ts has to be
    # last: the checks before it need to see the stored event_ts.
    is_newer = "event_ts IS NULL OR VALUES(event_ts) >= event_ts"
    return f"""
        INSERT INTO {table_name}
        (entity_key, feature_name, value, event_ts, created_ts)
        VALUES (%s, %s, %s, %s, %s)
        ON DUPLICATE KEY UPDATE
            value = IF({is_newer}, VALUES(value), value),
            created_ts = IF({is_newer}, VALUES(created_ts), created_ts),
            event_ts = IF({is_newer}, VALUES(event_ts), event_ts);
    """


def _drop_table_and_index(cur: Cursor, table_name: str) -> None:
    cur.execute(f"DROP TABLE IF EXISTS {table_name}")


def _drop_all_version_tables(cur: Cursor, project: str, table: FeatureView) -> None:
    """Drop the base table and all versioned tables (e.g. _v1, _v2, ...)."""
    base = f"{project}_{table.name}"
    cur.execute(
        "SELECT table_name FROM information_schema.tables "
        "WHERE table_schema = DATABASE() AND (table_name = %s OR table_name REGEXP %s)",
        (base, f"^{base}_v[0-9]+$"),
    )
    for (name,) in cur.fetchall():
        _drop_table_and_index(cur, name)


def _table_id(project: str, table: FeatureView, enable_versioning: bool = False) -> str:
    return compute_table_id(project, table, enable_versioning)
