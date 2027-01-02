#
#  Copyright 2019 The Feast Authors
#
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at
#
#      https://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
#

"""
Hazelcast online store for Feast.
"""

import base64
import threading
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Literal, Optional, Sequence, Tuple

from hazelcast.client import HazelcastClient
from hazelcast.core import HazelcastJsonValue
from hazelcast.discovery import HazelcastCloudDiscovery
from pydantic import StrictStr

from feast import Entity, FeatureView, RepoConfig, utils
from feast.infra.key_encoding_utils import serialize_entity_key
from feast.infra.online_stores.helpers import compute_table_id
from feast.infra.online_stores.online_store import OnlineStore
from feast.protos.feast.types.EntityKey_pb2 import EntityKey as EntityKeyProto
from feast.protos.feast.types.Value_pb2 import Value as ValueProto
from feast.repo_config import FeastConfigBaseModel

# Exception messages
EXCEPTION_HAZELCAST_UNEXPECTED_CONFIGURATION_CLASS = (
    "Unexpected configuration object (not a HazelcastOnlineStoreConfig instance)"
)

# Hazelcast schema names for each field
D_FEATURE_NAME = "feature_name"
D_FEATURE_VALUE = "feature_value"
D_ENTITY_KEY = "entity_key"
D_EVENT_TS = "event_ts"
D_CREATED_TS = "created_ts"


class HazelcastInvalidConfig(Exception):
    def __init__(self, msg: str):
        super().__init__(msg)


class HazelcastOnlineStoreConfig(FeastConfigBaseModel):
    """Online store config for Hazelcast store"""

    type: Literal["hazelcast"] = "hazelcast"
    """Online store type selector"""

    cluster_name: StrictStr = "dev"
    """Name of the cluster you want to connect. The default cluster name is `dev`"""

    cluster_members: Optional[List[str]] = ["localhost:5701"]
    """List of member addresses which is connected to your cluster"""

    discovery_token: Optional[StrictStr] = ""
    """The discovery token of your Hazelcast Viridian cluster"""

    ssl_cafile_path: Optional[StrictStr] = ""
    """Absolute path of CA certificates in PEM format."""

    ssl_certfile_path: Optional[StrictStr] = ""
    """Absolute path of the client certificate in PEM format."""

    ssl_keyfile_path: Optional[StrictStr] = ""
    """Absolute path of the private key file for the client certificate in the PEM format."""

    ssl_password: Optional[StrictStr] = ""
    """Password for decrypting the keyfile if it is encrypted."""

    key_ttl_seconds: Optional[int] = 0
    """Hazelcast key bin TTL (in seconds) for expiring entities"""


class HazelcastOnlineStore(OnlineStore):
    """
    Hazelcast online store implementation for Feast

    Attributes:
        _client: Hazelcast client connection.
        _lock: Prevent race condition while creating the client connection
    """

    _client: Optional[HazelcastClient] = None
    _lock = threading.Lock()

    def _get_client(self, config: HazelcastOnlineStoreConfig):
        """
        Establish the client connection to Hazelcast cluster, if not yet created,
        and return it.

        The established client connection could be Hazelcast Viridian and SSL enabled based on user config.

        Args:
            config: The HazelcastOnlineStoreConfig for the online store.
        """
        if self._client is None:
            with self._lock:
                if self._client is None:
                    if config.discovery_token != "":
                        HazelcastCloudDiscovery._CLOUD_URL_BASE = (
                            "api.viridian.hazelcast.com"
                        )
                        self._client = HazelcastClient(
                            cluster_name=config.cluster_name,
                            cloud_discovery_token=config.discovery_token,
                            statistics_enabled=True,
                            ssl_enabled=True,
                            ssl_cafile=config.ssl_cafile_path,
                            ssl_certfile=config.ssl_certfile_path,
                            ssl_keyfile=config.ssl_keyfile_path,
                            ssl_password=config.ssl_password,
                        )
                    elif config.ssl_cafile_path != "":
                        self._client = HazelcastClient(
                            cluster_name=config.cluster_name,
                            statistics_enabled=True,
                            ssl_enabled=True,
                            ssl_cafile=config.ssl_cafile_path,
                            ssl_certfile=config.ssl_certfile_path,
                            ssl_keyfile=config.ssl_keyfile_path,
                            ssl_password=config.ssl_password,
                        )
                    else:
                        self._client = HazelcastClient(
                            statistics_enabled=True,
                            cluster_members=config.cluster_members,
                            cluster_name=config.cluster_name,
                        )
        return self._client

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
        if not isinstance(online_store_config, HazelcastOnlineStoreConfig):
            raise HazelcastInvalidConfig(
                EXCEPTION_HAZELCAST_UNEXPECTED_CONFIGURATION_CLASS
            )

        client = self._get_client(online_store_config)
        fv_map = client.get_map(
            _map_name(
                config.project,
                table,
                config.registry.enable_online_feature_view_versioning,
            )
        )

        pending: Dict[str, Tuple[float, Dict[str, Any]]] = {}
        total_entries = 0
        for entity_key, values, event_ts, created_ts in data:
            entity_key_str = base64.b64encode(
                serialize_entity_key(
                    entity_key,
                    entity_key_serialization_version=3,
                )
            ).decode("utf-8")
            event_ts_utc = utils.make_tzaware(event_ts).timestamp()
            created_ts_utc = 0.0
            if created_ts is not None:
                created_ts_utc = utils.make_tzaware(created_ts).timestamp()
            for feature_name, value in values.items():
                total_entries += 1
                hz_combined_key = entity_key_str + feature_name
                prev_pending = pending.get(hz_combined_key)
                if prev_pending is not None and event_ts_utc < prev_pending[0]:
                    continue
                feature_value = base64.b64encode(value.SerializeToString()).decode(
                    "utf-8"
                )
                pending[hz_combined_key] = (
                    event_ts_utc,
                    {
                        D_ENTITY_KEY: entity_key_str,
                        D_FEATURE_NAME: feature_name,
                        D_FEATURE_VALUE: feature_value,
                        D_EVENT_TS: event_ts_utc,
                        D_CREATED_TS: created_ts_utc,
                    },
                )

        if not pending:
            return

        existing = fv_map.get_all(list(pending)).result()
        ttl = online_store_config.key_ttl_seconds

        for hz_combined_key, (event_ts_utc, payload) in pending.items():
            new_value = HazelcastJsonValue(payload)
            existing_raw = existing.get(hz_combined_key)
            while True:
                if existing_raw is None:
                    prev = fv_map.put_if_absent(
                        hz_combined_key, new_value, ttl
                    ).result()
                    if prev is None:
                        break
                    existing_raw = prev
                    continue

                if event_ts_utc < existing_raw.loads()[D_EVENT_TS]:
                    break

                if fv_map.replace_if_same(
                    hz_combined_key, existing_raw, new_value
                ).result():
                    if ttl:
                        fv_map.set_ttl(hz_combined_key, ttl).result()
                    break

                existing_raw = fv_map.get(hz_combined_key).result()

        if progress:
            progress(total_entries)

    def online_read(
        self,
        config: RepoConfig,
        table: FeatureView,
        entity_keys: List[EntityKeyProto],
        requested_features: Optional[List[str]] = None,
    ) -> List[Tuple[Optional[datetime], Optional[Dict[str, ValueProto]]]]:
        online_store_config = config.online_store
        if not isinstance(online_store_config, HazelcastOnlineStoreConfig):
            raise HazelcastInvalidConfig(
                EXCEPTION_HAZELCAST_UNEXPECTED_CONFIGURATION_CLASS
            )

        client = self._get_client(online_store_config)
        entries: List[Tuple[Optional[datetime], Optional[Dict[str, ValueProto]]]] = []
        fv_map = client.get_map(
            _map_name(
                config.project,
                table,
                config.registry.enable_online_feature_view_versioning,
            )
        )

        # One list of map keys per requested entity, in request order, so the
        # result stays aligned with entity_keys even if a key is repeated.
        feature_keys_per_entity: List[List[str]] = []
        for entity_key in entity_keys:
            entity_key_str = base64.b64encode(
                serialize_entity_key(
                    entity_key,
                    entity_key_serialization_version=3,
                )
            ).decode("utf-8")
            if requested_features:
                feature_keys = [
                    entity_key_str + feature for feature in requested_features
                ]
            else:
                feature_keys = [entity_key_str + f.name for f in table.features]
            feature_keys_per_entity.append(feature_keys)

        hz_keys = list(
            dict.fromkeys(k for keys in feature_keys_per_entity for k in keys)
        )
        # get_all only returns the keys that exist in the map. Skip the round
        # trip when there is nothing to look up.
        data = (
            {
                key: value.loads()
                for key, value in fv_map.get_all(hz_keys).result().items()
            }
            if hz_keys
            else {}
        )

        for feature_keys in feature_keys_per_entity:
            # A feature can be missing for an entity that has others, e.g. one
            # added to the feature view after the entity was materialized.
            rows = [data[f_key] for f_key in feature_keys if f_key in data]
            if not rows:
                entries.append((None, None))
                continue
            entry = {}
            for row in rows:
                value = ValueProto()
                value.ParseFromString(base64.b64decode(row[D_FEATURE_VALUE]))
                entry[row[D_FEATURE_NAME]] = value
            # Features can be materialized at different times; report the
            # most recent one rather than whichever row happens to come last.
            event_ts = datetime.fromtimestamp(
                max(row[D_EVENT_TS] for row in rows), tz=timezone.utc
            )
            entries.append((event_ts, entry))
        return entries

    def update(
        self,
        config: RepoConfig,
        tables_to_delete: Sequence[FeatureView],
        tables_to_keep: Sequence[FeatureView],
        entities_to_delete: Sequence[Entity],
        entities_to_keep: Sequence[Entity],
        partial: bool,
    ):
        online_store_config = config.online_store
        if not isinstance(online_store_config, HazelcastOnlineStoreConfig):
            raise HazelcastInvalidConfig(
                EXCEPTION_HAZELCAST_UNEXPECTED_CONFIGURATION_CLASS
            )

        client = self._get_client(online_store_config)
        project = config.project

        for table in tables_to_keep:
            map_name = _map_name(
                project, table, config.registry.enable_online_feature_view_versioning
            )
            client.sql.execute(
                f"""CREATE OR REPLACE MAPPING {map_name} (
                        __key VARCHAR,
                        {D_ENTITY_KEY} VARCHAR,
                        {D_FEATURE_NAME} VARCHAR,
                        {D_FEATURE_VALUE} VARCHAR,
                        {D_EVENT_TS} DECIMAL,
                        {D_CREATED_TS} DECIMAL
                    )
                    TYPE IMap
                    OPTIONS (
                        'keyFormat' = 'varchar',
                        'valueFormat' = 'json-flat'
                    )
                """
            ).result()

        for table in tables_to_delete:
            map_name = _map_name(
                config.project,
                table,
                config.registry.enable_online_feature_view_versioning,
            )
            client.sql.execute(f"DELETE FROM {map_name}").result()
            client.sql.execute(f"DROP MAPPING IF EXISTS {map_name}").result()

    def teardown(
        self,
        config: RepoConfig,
        tables: Sequence[FeatureView],
        entities: Sequence[Entity],
    ):
        online_store_config = config.online_store
        if not isinstance(online_store_config, HazelcastOnlineStoreConfig):
            raise HazelcastInvalidConfig(
                EXCEPTION_HAZELCAST_UNEXPECTED_CONFIGURATION_CLASS
            )

        client = self._get_client(online_store_config)
        project = config.project

        for table in tables:
            map_name = _map_name(
                project, table, config.registry.enable_online_feature_view_versioning
            )
            client.sql.execute(f"DELETE FROM {map_name}")
            client.sql.execute(f"DROP MAPPING IF EXISTS {map_name}")


def _map_name(project: str, table: FeatureView, enable_versioning: bool = False) -> str:
    """Hazelcast map backing a feature view.

    Delegates to ``compute_table_id`` so that, with versioning enabled, each feature
    view version gets its own map (``{project}_{name}_v{N}``). Hazelcast already
    namespaced as ``{project}_{name}``, so the unversioned name is unchanged.
    """
    return compute_table_id(project, table, enable_versioning)
