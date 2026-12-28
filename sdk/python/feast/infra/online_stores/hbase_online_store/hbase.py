import base64
import json
import struct
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Literal, Optional, Sequence, Tuple

from happybase import ConnectionPool
from happybase.connection import DEFAULT_PROTOCOL, DEFAULT_TRANSPORT
from pydantic import StrictStr

from feast import Entity, utils
from feast.feature_view import FeatureView
from feast.infra.online_stores.helpers import compute_entity_id
from feast.infra.online_stores.online_store import OnlineStore
from feast.infra.utils.hbase_utils import HBaseConnector, HbaseConstants
from feast.protos.feast.types.EntityKey_pb2 import EntityKey as EntityKeyProto
from feast.protos.feast.types.Value_pb2 import Value as ValueProto
from feast.repo_config import FeastConfigBaseModel, RepoConfig


class HbaseOnlineStoreConfig(FeastConfigBaseModel):
    """Online store config for Hbase store"""

    type: Literal["hbase"] = "hbase"
    """Online store type selector"""

    host: StrictStr
    """Hostname of Hbase Thrift server"""

    port: StrictStr
    """Port in which Hbase Thrift server is running"""

    connection_pool_size: int = 4
    """Number of connections to Hbase Thrift server to keep in the connection pool"""

    protocol: StrictStr = DEFAULT_PROTOCOL
    """Protocol used to communicate with Hbase Thrift server"""

    transport: StrictStr = DEFAULT_TRANSPORT
    """Transport used to communicate with Hbase Thrift server"""


class HbaseOnlineStore(OnlineStore):
    """
    Online feature store for Hbase.

    Attributes:
        _conn: Happybase Connection to connect to hbase thrift server.
    """

    _conn: ConnectionPool = None

    def _get_conn(self, config: RepoConfig):
        """
        Get or Create Hbase Connection from Repoconfig.

        Args:
            config: The RepoConfig for the current FeatureStore.
        """

        store_config = config.online_store
        assert isinstance(store_config, HbaseOnlineStoreConfig)

        if not self._conn:
            self._conn = ConnectionPool(
                host=store_config.host,
                port=int(store_config.port),
                size=int(store_config.connection_pool_size),
                protocol=store_config.protocol,
                transport=store_config.transport,
            )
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
        """
        Write a batch of feature rows to Hbase online store.

        Args:
            config: The RepoConfig for the current FeatureStore.
            table: Feast FeatureView.
            data: a list of quadruplets containing Feature data. Each quadruplet contains an Entity Key,
            a dict containing feature values, an event timestamp for the row, and
            the created timestamp for the row if it exists.
            progress: Optional function to be called once every mini-batch of rows is written to
            the online store. Can be used to display progress.
        """

        if not data:
            return

        hbase = HBaseConnector(self._get_conn(config))
        project = config.project
        table_name = self._table_id(project, table)

        # Keep a per-entity list of non-decreasing updates so partial feature
        # writes within the same batch merge cleanly while each entry is still
        # checked against the stored timestamp inside the CAS loop.
        pending: Dict[
            bytes, List[Tuple[Optional[int], Optional[int], Dict[str, bytes]]]
        ] = {}
        for entity_key, values, timestamp, created_ts in data:
            row_key = self._hbase_row_key(
                entity_key,
                feature_view_name=table.name,
                config=config,
            )
            event_ts_sec: Optional[int] = None
            if isinstance(timestamp, datetime):
                event_ts_sec = int(utils.make_tzaware(timestamp).timestamp())
            created_ts_sec: Optional[int] = None
            if isinstance(created_ts, datetime):
                created_ts_sec = int(utils.make_tzaware(created_ts).timestamp())

            incoming_features = {
                feature_name: val.SerializeToString()
                for feature_name, val in values.items()
            }

            updates = pending.get(row_key)
            if updates is None:
                pending[row_key] = [(event_ts_sec, created_ts_sec, incoming_features)]
                continue

            last_ts, last_created_ts, last_features = updates[-1]
            if (
                last_ts is not None
                and event_ts_sec is not None
                and event_ts_sec < last_ts
            ):
                continue
            if last_ts == event_ts_sec:
                merged_features = dict(last_features)
                merged_features.update(incoming_features)
                merged_created_ts = (
                    created_ts_sec if created_ts_sec is not None else last_created_ts
                )
                updates[-1] = (event_ts_sec, merged_created_ts, merged_features)
            else:
                updates.append((event_ts_sec, created_ts_sec, incoming_features))

        row_data_col = HbaseConstants.DEFAULT_ROW_DATA.encode("utf-8")
        existing_rows = dict(hbase.rows(table_name, row_keys=list(pending)))

        for row_key, updates in pending.items():
            existing_row: Optional[Dict[bytes, bytes]] = existing_rows.get(row_key)
            while True:
                expected_raw: Optional[bytes]
                if existing_row and row_data_col in existing_row:
                    raw_row = existing_row[row_data_col]
                    expected_raw = raw_row
                    existing_ts, existing_created_ts, existing_features = _decode_row(
                        raw_row
                    )
                elif existing_row:
                    expected_raw = None
                    existing_ts, existing_created_ts, existing_features = (
                        _decode_legacy_row(existing_row)
                    )
                else:
                    expected_raw = None
                    existing_ts = None
                    existing_created_ts = None
                    existing_features = {}

                accepted = [
                    entry
                    for entry in updates
                    if existing_ts is None
                    or entry[0] is None
                    or entry[0] >= existing_ts
                ]
                if not accepted:
                    break

                merged_features = dict(existing_features)
                final_ts = existing_ts
                final_created_ts = existing_created_ts
                for entry_ts, entry_created_ts, entry_features in accepted:
                    merged_features.update(entry_features)
                    if entry_ts is not None:
                        final_ts = entry_ts
                    if entry_created_ts is not None:
                        final_created_ts = entry_created_ts

                new_raw = _encode_row(final_ts, final_created_ts, merged_features)

                if hbase.check_and_put(
                    table_name, row_key, row_data_col, expected_raw, new_raw
                ):
                    break

                existing_row = hbase.row(table_name, row_key)

        if progress:
            progress(len(data))

    def online_read(
        self,
        config: RepoConfig,
        table: FeatureView,
        entity_keys: List[EntityKeyProto],
        requested_features: Optional[List[str]] = None,
    ) -> List[Tuple[Optional[datetime], Optional[Dict[str, ValueProto]]]]:
        """
        Retrieve feature values from the Hbase online store.

        Args:
            config: The RepoConfig for the current FeatureStore.
            table: Feast FeatureView.
            entity_keys: a list of entity keys that should be read from the FeatureStore.
            requested_features: a list of requested feature names.
        """
        hbase = HBaseConnector(self._get_conn(config))
        project = config.project
        table_name = self._table_id(project, table)
        # None means every feature of the view, which is how online tiling
        # reads its tiles.
        selected = set(requested_features) if requested_features is not None else None

        result: List[Tuple[Optional[datetime], Optional[Dict[str, ValueProto]]]] = []

        row_keys = [
            self._hbase_row_key(
                entity_key,
                feature_view_name=table.name,
                config=config,
            )
            for entity_key in entity_keys
        ]
        # HBase only returns the rows that exist, so look each one up by key
        # to keep the results aligned with entity_keys.
        rows = dict(hbase.rows(table_name, row_keys=row_keys))

        row_data_col = HbaseConstants.DEFAULT_ROW_DATA.encode("utf-8")
        for row_key in row_keys:
            row = rows.get(row_key, {})
            res = {}
            res_ts = None
            if row_data_col in row:
                event_ts_sec, _, stored_features = _decode_row(row[row_data_col])
                if event_ts_sec is not None:
                    res_ts = datetime.fromtimestamp(event_ts_sec, tz=timezone.utc)
                for f_name, raw_val in stored_features.items():
                    if selected is None or f_name in selected:
                        v = ValueProto()
                        v.ParseFromString(raw_val)
                        res[f_name] = v
            else:
                for feature_name, feature_value in row.items():
                    f_name = HbaseConstants.get_feature_from_col(feature_name)
                    if f_name == HbaseConstants.EVENT_TS:
                        ts = struct.unpack(">L", feature_value)[0]
                        res_ts = datetime.fromtimestamp(ts, tz=timezone.utc)
                    elif f_name == HbaseConstants.CREATED_TS:
                        continue
                    elif selected is None or f_name in selected:
                        v = ValueProto()
                        v.ParseFromString(feature_value)
                        res[f_name] = v
            if not res:
                result.append((None, None))
            else:
                result.append((res_ts, res))
        return result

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
        Update tables from the Hbase Online Store.

        Args:
            config: The RepoConfig for the current FeatureStore.
            tables_to_delete: Tables to delete from the Hbase Online Store.
            tables_to_keep: Tables to keep in the Hbase Online Store.
        """
        hbase = HBaseConnector(self._get_conn(config))
        project = config.project

        # We don't create any special state for the entites in this implementation.
        for table in tables_to_keep:
            table_name = self._table_id(project, table)
            if not hbase.check_if_table_exist(table_name):
                hbase.create_table_with_default_cf(table_name)

        for table in tables_to_delete:
            table_name = self._table_id(project, table)
            hbase.delete_table(table_name)

    def teardown(
        self,
        config: RepoConfig,
        tables: Sequence[FeatureView],
        entities: Sequence[Entity],
    ):
        """
        Delete tables from the Hbase Online Store.

        Args:
            config: The RepoConfig for the current FeatureStore.
            tables: Tables to delete from the feature repo.
        """
        hbase = HBaseConnector(self._get_conn(config))
        project = config.project

        for table in tables:
            table_name = self._table_id(project, table)
            hbase.delete_table(table_name)

    def _hbase_row_key(
        self,
        entity_key: EntityKeyProto,
        feature_view_name: str,
        config: RepoConfig,
    ) -> bytes:
        """
        Computes the HBase row key for a given entity key and feature view name.

        Args:
            entity_key (EntityKeyProto): The entity key to compute the row key for.
            feature_view_name (str): The name of the feature view to compute the row key for.
            config (RepoConfig): The configuration for the Feast repository.

        Returns:
            bytes: The HBase row key for the given entity key and feature view name.
        """
        entity_id = compute_entity_id(
            entity_key,
            entity_key_serialization_version=config.entity_key_serialization_version,
        )
        # Even though `entity_id` uniquely identifies an entity, we use the same table
        # for multiple feature_views with the same set of entities.
        # To uniquely identify the row for a feature_view, we suffix the name of the feature_view itself.
        # This also ensures that features for entities from various feature_views are
        # colocated.
        return f"{entity_id}#{feature_view_name}".encode()

    def _table_id(self, project: str, table: FeatureView) -> str:
        """
        Returns table name given the project_name and the feature_view.

        Args:
            project: Name of the feast project.
            table: Feast FeatureView.
        """
        return f"{project}:{table.name}"


def _encode_row(
    event_ts_sec: Optional[int],
    created_ts_sec: Optional[int],
    features: Dict[str, bytes],
) -> bytes:
    payload = {
        HbaseConstants.EVENT_TS: event_ts_sec,
        HbaseConstants.CREATED_TS: created_ts_sec,
        "features": {
            name: base64.b64encode(val).decode("ascii")
            for name, val in features.items()
        },
    }
    return json.dumps(payload, separators=(",", ":")).encode("utf-8")


def _decode_row(
    raw: bytes,
) -> Tuple[Optional[int], Optional[int], Dict[str, bytes]]:
    payload = json.loads(raw.decode("utf-8"))
    event_ts_sec = payload.get(HbaseConstants.EVENT_TS)
    created_ts_sec = payload.get(HbaseConstants.CREATED_TS)
    features = {
        name: base64.b64decode(encoded)
        for name, encoded in payload.get("features", {}).items()
    }
    return event_ts_sec, created_ts_sec, features


def _decode_legacy_row(
    row: Dict[bytes, bytes],
) -> Tuple[Optional[int], Optional[int], Dict[str, bytes]]:
    event_ts_sec: Optional[int] = None
    created_ts_sec: Optional[int] = None
    features: Dict[str, bytes] = {}
    for col, raw_val in row.items():
        f_name = HbaseConstants.get_feature_from_col(col)
        if f_name == HbaseConstants.EVENT_TS:
            event_ts_sec = struct.unpack(">L", raw_val)[0]
        elif f_name == HbaseConstants.CREATED_TS:
            if len(raw_val) == 4:
                created_ts_sec = struct.unpack(">L", raw_val)[0]
        elif f_name == HbaseConstants.ROW_DATA:
            continue
        else:
            features[f_name] = raw_val
    return event_ts_sec, created_ts_sec, features
