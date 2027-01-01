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
import asyncio
import logging
import time as _time_mod
from abc import ABC, abstractmethod
from datetime import datetime
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple, Union

from google.protobuf.timestamp_pb2 import Timestamp

from feast import Entity, utils
from feast.batch_feature_view import BatchFeatureView
from feast.errors import SequenceReadNotSupported, VersionedOnlineReadNotSupported
from feast.feature_service import FeatureService
from feast.feature_view import FeatureView
from feast.filter_models import ComparisonFilter, CompoundFilter
from feast.infra.infra_object import InfraObject
from feast.infra.registry.base_registry import BaseRegistry
from feast.infra.supported_async_methods import SupportedAsyncMethods
from feast.online_response import OnlineResponse
from feast.protos.feast.core.Registry_pb2 import Registry as RegistryProto
from feast.protos.feast.types.EntityKey_pb2 import EntityKey as EntityKeyProto
from feast.protos.feast.types.Value_pb2 import RepeatedValue
from feast.protos.feast.types.Value_pb2 import Value as ValueProto
from feast.repo_config import RepoConfig
from feast.stream_feature_view import StreamFeatureView
from feast.value_type import ValueType

logger = logging.getLogger(__name__)


class OnlineStore(ABC):
    """
    The interface that Feast uses to interact with the storage system that handles online features.
    """

    @property
    def async_supported(self) -> SupportedAsyncMethods:
        return SupportedAsyncMethods()

    @abstractmethod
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
        Writes a batch of feature rows to the online store.

        If a tz-naive timestamp is passed to this method, it is assumed to be UTC.

        Args:
            config: The config for the current feature store.
            table: Feature view to which these feature rows correspond.
            data: A list of quadruplets containing feature data. Each quadruplet contains an entity
                key, a dict containing feature values, an event timestamp for the row, and the created
                timestamp for the row if it exists.
            progress: Function to be called once a batch of rows is written to the online store, used
                to show progress.
        """
        pass

    async def online_write_batch_async(
        self,
        config: RepoConfig,
        table: FeatureView,
        data: List[
            Tuple[EntityKeyProto, Dict[str, ValueProto], datetime, Optional[datetime]]
        ],
        progress: Optional[Callable[[int], Any]],
    ) -> None:
        """
        Writes a batch of feature rows to the online store asynchronously.

        If a tz-naive timestamp is passed to this method, it is assumed to be UTC.

        Args:
            config: The config for the current feature store.
            table: Feature view to which these feature rows correspond.
            data: A list of quadruplets containing feature data. Each quadruplet contains an entity
                key, a dict containing feature values, an event timestamp for the row, and the created
                timestamp for the row if it exists.
            progress: Function to be called once a batch of rows is written to the online store, used
                to show progress.
        """
        raise NotImplementedError(
            f"Online store {self.__class__.__name__} does not support online write batch async"
        )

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
        Appends rows without overwriting earlier values for the same entity key.

        Called instead of online_write_batch when the feature view's online_config
        sets write_mode="append". Tz-naive timestamps are treated as UTC.

        Args:
            config: The config for the current feature store.
            table: The feature view the rows belong to.
            data: Rows as (entity key, feature values, event timestamp,
                created timestamp or None).
            progress: Called with the number of rows written, to show progress.
        """
        raise NotImplementedError(
            f"Online store {self.__class__.__name__} does not support online append"
        )

    async def online_append_async(
        self,
        config: RepoConfig,
        table: FeatureView,
        data: List[
            Tuple[EntityKeyProto, Dict[str, ValueProto], datetime, Optional[datetime]]
        ],
        progress: Optional[Callable[[int], Any]] = None,
    ) -> None:
        """
        Appends rows without overwriting earlier values for the same entity key Asynchronously.

        Called instead of online_write_batch when the feature view's online_config
        sets write_mode="append". Tz-naive timestamps are treated as UTC.

        Args:
            config: The config for the current feature store.
            table: The feature view the rows belong to.
            data: Rows as (entity key, feature values, event timestamp,
                created timestamp or None).
            progress: Called with the number of rows written, to show progress.
        """
        raise NotImplementedError(
            f"Online store {self.__class__.__name__} does not support online append async"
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
        Reads a page of appended events for each entity key, ordered by event time.

        Only works for feature views with online_config mode="sequence".

        Args:
            config: The config for the current feature store.
            table: The feature view whose events should be read.
            entity_keys: The entity keys to read events for.
            requested_features: The features to return. Defaults to all features.
            limit: The maximum number of events to return per entity key.
            offset: The number of events to skip per entity key.
            order: "desc" for newest first, "asc" for oldest first.

        Returns:
            A list of the same length as entity_keys. Each item is a list of
            (event timestamp, feature values) tuples, empty if there are no events.
        """
        raise NotImplementedError(
            f"Online store {self.__class__.__name__} does not support online read sequence"
        )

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
        """
        Reads a page of appended events for each entity key asynchronously.

        See online_read_sequence for the arguments and return value.
        """
        raise NotImplementedError(
            f"Online store {self.__class__.__name__} does not support online read sequence async"
        )

    @abstractmethod
    def online_read(
        self,
        config: RepoConfig,
        table: FeatureView,
        entity_keys: List[EntityKeyProto],
        requested_features: Optional[List[str]] = None,
    ) -> List[Tuple[Optional[datetime], Optional[Dict[str, ValueProto]]]]:
        """
        Reads features values for the given entity keys.

        Args:
            config: The config for the current feature store.
            table: The feature view whose feature values should be read.
            entity_keys: The list of entity keys for which feature values should be read.
            requested_features: The list of features that should be read.

        Returns:
            A list of the same length as entity_keys. Each item in the list is a tuple where the first
            item is the event timestamp for the row, and the second item is a dict mapping feature names
            to values, which are returned in proto format.
        """
        pass

    async def online_read_async(
        self,
        config: RepoConfig,
        table: FeatureView,
        entity_keys: List[EntityKeyProto],
        requested_features: Optional[List[str]] = None,
    ) -> List[Tuple[Optional[datetime], Optional[Dict[str, ValueProto]]]]:
        """
        Reads features values for the given entity keys asynchronously.

        Args:
            config: The config for the current feature store.
            table: The feature view whose feature values should be read.
            entity_keys: The list of entity keys for which feature values should be read.
            requested_features: The list of features that should be read.

        Returns:
            A list of the same length as entity_keys. Each item in the list is a tuple where the first
            item is the event timestamp for the row, and the second item is a dict mapping feature names
            to values, which are returned in proto format.
        """
        raise NotImplementedError(
            f"Online store {self.__class__.__name__} does not support online read async"
        )

    def get_online_features(
        self,
        config: RepoConfig,
        features: Union[List[str], FeatureService],
        entity_rows: Union[
            List[Dict[str, Any]],
            Mapping[str, Union[Sequence[Any], Sequence[ValueProto], RepeatedValue]],
        ],
        registry: BaseRegistry,
        project: str,
        full_feature_names: bool = False,
        include_feature_view_version_metadata: bool = False,
        sequence_length: int = 1,
        sequence_offset: int = 0,
        sequence_order: str = "desc",
    ) -> OnlineResponse:
        if isinstance(entity_rows, list):
            # An empty batch carries no column names; downstream handles zero rows.
            columnar: Dict[str, List[Any]] = (
                {k: [] for k in entity_rows[0].keys()} if entity_rows else {}
            )
            for entity_row in entity_rows:
                for key, value in entity_row.items():
                    try:
                        columnar[key].append(value)
                    except KeyError as e:
                        raise ValueError(
                            "All entity_rows must have the same keys."
                        ) from e

            entity_rows = columnar

        (
            join_key_values,
            grouped_refs,
            entity_name_to_join_key_map,
            requested_on_demand_feature_views,
            feature_refs,
            requested_result_row_names,
            online_features_response,
        ) = utils._prepare_entities_to_read_from_online_store(
            registry=registry,
            project=project,
            features=features,
            entity_values=entity_rows,
            full_feature_names=full_feature_names,
            native_entity_values=True,
        )

        # Check for versioned reads on unsupported stores
        self._check_versioned_read_support(grouped_refs)
        latest_refs, sequence_refs = self._split_sequence_refs(
            grouped_refs, sequence_length, sequence_offset, sequence_order
        )
        _track_read = False
        try:
            from feast.metrics import _config as _metrics_config

            _track_read = _metrics_config.online_features
        except Exception:
            pass

        if _track_read:
            import time as _time

            _read_start = _time.monotonic()

        use_precomputed = (
            isinstance(features, FeatureService)
            and getattr(features, "precompute_online", False)
            and not requested_on_demand_feature_views
            and not sequence_refs
        )

        precomputed_ok = False
        if use_precomputed and grouped_refs:
            assert isinstance(features, FeatureService)
            first_table = grouped_refs[0][0]
            first_entity_values, first_idxs, output_len = utils._get_unique_entities(
                first_table, join_key_values, entity_name_to_join_key_map
            )
            entity_key_protos = utils._get_entity_key_protos(first_entity_values)

            blobs = self.read_precomputed_vectors(
                config, features.name, project, entity_key_protos
            )
            expected_names = self._compute_expected_feature_names(
                grouped_refs, full_feature_names
            )
            precomputed_ok = self._try_precomputed_fast_path(
                blobs,
                expected_names,
                online_features_response,
                full_feature_names,
                output_len,
                first_idxs,
                grouped_refs,
                registry,
                project,
                feature_service=features,
            )
            if not precomputed_ok:
                raise RuntimeError(
                    f"FeatureService '{features.name}' has precompute_online=True "
                    f"but pre-computed vectors could not be read. "
                    f"Run `feast precompute {features.name}` or materialize to "
                    f"populate vectors."
                )

        if not precomputed_ok:
            # Route tiled views to the base tile path before any backend-specific
            # batching, which reads ordinary entity keys rather than hop tiles.
            tiled_refs, plain_refs = self._split_tiled_refs(latest_refs)
            self._read_tiled_features_per_fv(
                config,
                tiled_refs,
                join_key_values,
                entity_name_to_join_key_map,
                online_features_response,
                full_feature_names,
                include_feature_view_version_metadata,
            )
            self._read_features_per_fv(
                config,
                plain_refs,
                join_key_values,
                entity_name_to_join_key_map,
                online_features_response,
                full_feature_names,
                include_feature_view_version_metadata,
            )
            self._read_sequence_features_per_fv(
                config,
                sequence_refs,
                join_key_values,
                entity_name_to_join_key_map,
                online_features_response,
                full_feature_names,
                include_feature_view_version_metadata,
                sequence_length,
                sequence_offset,
                sequence_order,
            )

        if _track_read:
            from feast.metrics import track_online_store_read

            track_online_store_read(_time.monotonic() - _read_start)

        feature_types = self._build_feature_types(grouped_refs)

        if requested_on_demand_feature_views:
            odfv_output_names = utils._augment_response_with_on_demand_transforms(
                online_features_response,
                feature_refs,
                requested_on_demand_feature_views,
                full_feature_names,
                feature_types=feature_types,
            )
            # The stored types describe the transformation inputs. An on demand
            # output that reuses an input's name replaces it, so its type no longer applies.
            feature_types = {
                name: value_type
                for name, value_type in feature_types.items()
                if name not in odfv_output_names
            }

        if sequence_length > 1:
            requested_result_row_names = requested_result_row_names | {
                name + utils.SEQUENCE_TIMESTAMPS_SUFFIX
                for name in requested_result_row_names
            }
        utils._drop_unneeded_columns(
            online_features_response, requested_result_row_names
        )
        return OnlineResponse(online_features_response, feature_types=feature_types)

    _versioned_read_supported: Optional[bool] = None

    def _check_versioned_read_support(self, grouped_refs):
        """Raise an error if versioned reads are attempted on unsupported stores."""
        if self._versioned_read_supported is None:
            self._versioned_read_supported = self._is_versioned_read_supported()

        if self._versioned_read_supported:
            return
        for table, _ in grouped_refs:
            version_tag = getattr(table.projection, "version_tag", None)
            if version_tag is not None:
                raise VersionedOnlineReadNotSupported(
                    self.__class__.__name__, version_tag
                )

    def _is_versioned_read_supported(self) -> bool:
        """Check if this store type supports versioned reads (resolved once, cached)."""
        from feast.infra.online_stores.sqlite import SqliteOnlineStore

        supported_types: list[type] = [SqliteOnlineStore]
        for module, cls_name in (
            ("feast.infra.online_stores.mysql_online_store.mysql", "MySQLOnlineStore"),
            (
                "feast.infra.online_stores.postgres_online_store.postgres",
                "PostgreSQLOnlineStore",
            ),
            ("feast.infra.online_stores.faiss_online_store", "FaissOnlineStore"),
            ("feast.infra.online_stores.redis", "RedisOnlineStore"),
            ("feast.infra.online_stores.dynamodb", "DynamoDBOnlineStore"),
            (
                "feast.infra.online_stores.milvus_online_store.milvus",
                "MilvusOnlineStore",
            ),
            (
                "feast.infra.online_stores.hazelcast_online_store.hazelcast_online_store",
                "HazelcastOnlineStore",
            ),
        ):
            try:
                import importlib

                mod = importlib.import_module(module)
                supported_types.append(getattr(mod, cls_name))
            except Exception:
                pass
        return isinstance(self, tuple(supported_types))

    @staticmethod
    def _split_tiled_refs(grouped_refs: List) -> Tuple[List, List]:
        """Split grouped refs into (tiled, non-tiled).

        Tiled views are served from hop tiles keyed on entity-and-hop, so they
        must be routed to the base tile path *before* any backend-specific
        batching (which reads ordinary entity keys). Keeping this split in the
        base class means stores that override :meth:`_read_features_per_fv` /
        :meth:`_read_features_per_fv_async` never receive tiled views and cannot
        read their tiles as ordinary keys.
        """
        from feast.aggregation.tiling.serving import is_tiled_feature_view

        tiled: List = []
        non_tiled: List = []
        for ref in grouped_refs:
            (tiled if is_tiled_feature_view(ref[0]) else non_tiled).append(ref)
        return tiled, non_tiled

    def _read_tiled_features_per_fv(
        self,
        config: RepoConfig,
        grouped_refs: List,
        join_key_values: Dict,
        entity_name_to_join_key_map: Dict,
        online_features_response,
        full_feature_names: bool,
        include_feature_view_version_metadata: bool,
    ) -> None:
        """Serve tiled feature views by merging stored hop tiles at request time.

        Always runs on the base class (never overridden), so backends that batch
        ordinary reads do not bypass the tile path. A tiling-enabled view may
        instead have been populated by materialize(), which writes finalized
        windows under the ordinary entity key rather than hop tiles; for any
        entity the tile path cannot serve, fall back to a normal read so that
        materialized data stays readable.
        """
        from feast.aggregation.tiling.serving import read_tiled_feature_view

        for table, requested_features in grouped_refs:
            table_entity_values, idxs, output_len = utils._get_unique_entities(
                table, join_key_values, entity_name_to_join_key_map
            )
            entity_key_protos = utils._get_entity_key_protos(table_entity_values)

            read_rows = read_tiled_feature_view(
                self, config, table, requested_features, entity_key_protos
            )
            missing = [i for i, (_, values) in enumerate(read_rows) if not values]
            if missing:
                fallback = self.online_read(
                    config=config,
                    table=table,
                    entity_keys=entity_key_protos,
                    requested_features=requested_features,
                )
                for i in missing:
                    read_rows[i] = fallback[i]

            utils._populate_response_from_feature_data(
                requested_features,
                read_rows,
                idxs,
                online_features_response,
                full_feature_names,
                table,
                output_len,
                include_feature_view_version_metadata,
            )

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
        """Read non-tiled features one feature-view at a time (generic path).

        Subclasses may override to batch reads more efficiently (e.g. Redis
        pipeline). Tiled views are served separately by
        :meth:`_read_tiled_features_per_fv` before this runs, so overrides never
        receive tiled views.
        """
        for table, requested_features in grouped_refs:
            table_entity_values, idxs, output_len = utils._get_unique_entities(
                table, join_key_values, entity_name_to_join_key_map
            )
            entity_key_protos = utils._get_entity_key_protos(table_entity_values)

            read_rows = self.online_read(
                config=config,
                table=table,
                entity_keys=entity_key_protos,
                requested_features=requested_features,
            )

            utils._populate_response_from_feature_data(
                requested_features,
                read_rows,
                idxs,
                online_features_response,
                full_feature_names,
                table,
                output_len,
                include_feature_view_version_metadata,
            )

    async def _read_tiled_features_per_fv_async(
        self,
        config: RepoConfig,
        grouped_refs: List,
        join_key_values: Dict,
        entity_name_to_join_key_map: Dict,
        online_features_response,
        full_feature_names: bool,
        include_feature_view_version_metadata: bool,
    ) -> None:
        """Async version of :meth:`_read_tiled_features_per_fv`.

        Always runs on the base class so stores that override
        :meth:`_read_features_per_fv_async` to batch ordinary reads do not
        bypass the tile path.
        """
        from feast.aggregation.tiling.serving import read_tiled_feature_view_async

        async def query_table(table, requested_features):
            table_entity_values, idxs, output_len = utils._get_unique_entities(
                table, join_key_values, entity_name_to_join_key_map
            )
            entity_key_protos = utils._get_entity_key_protos(table_entity_values)

            read_rows = await read_tiled_feature_view_async(
                self, config, table, requested_features, entity_key_protos
            )
            missing = [i for i, (_, values) in enumerate(read_rows) if not values]
            if missing:
                fallback = await self.online_read_async(
                    config=config,
                    table=table,
                    entity_keys=entity_key_protos,
                    requested_features=requested_features,
                )
                for i in missing:
                    read_rows[i] = fallback[i]
            return idxs, read_rows, output_len

        all_responses = await asyncio.gather(
            *[
                query_table(table, requested_features)
                for table, requested_features in grouped_refs
            ]
        )

        for (idxs, read_rows, output_len), (table, requested_features) in zip(
            all_responses, grouped_refs
        ):
            utils._populate_response_from_feature_data(
                requested_features,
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
        grouped_refs: List,
        join_key_values: Dict,
        entity_name_to_join_key_map: Dict,
        online_features_response,
        full_feature_names: bool,
        include_feature_view_version_metadata: bool,
    ) -> None:
        """Async version of :meth:`_read_features_per_fv`.

        Reads all (non-tiled) feature views concurrently via ``asyncio.gather``.
        Subclasses may override to batch reads more efficiently. Tiled views are
        served separately by :meth:`_read_tiled_features_per_fv_async` before
        this runs, so overrides never receive tiled views.
        """

        async def query_table(table, requested_features):
            table_entity_values, idxs, output_len = utils._get_unique_entities(
                table, join_key_values, entity_name_to_join_key_map
            )
            entity_key_protos = utils._get_entity_key_protos(table_entity_values)

            read_rows = await self.online_read_async(
                config=config,
                table=table,
                entity_keys=entity_key_protos,
                requested_features=requested_features,
            )
            return idxs, read_rows, output_len

        all_responses = await asyncio.gather(
            *[
                query_table(table, requested_features)
                for table, requested_features in grouped_refs
            ]
        )

        for (idxs, read_rows, output_len), (table, requested_features) in zip(
            all_responses, grouped_refs
        ):
            utils._populate_response_from_feature_data(
                requested_features,
                read_rows,
                idxs,
                online_features_response,
                full_feature_names,
                table,
                output_len,
                include_feature_view_version_metadata,
            )

    @staticmethod
    def _split_sequence_refs(
        grouped_refs: List,
        sequence_length: int,
        sequence_offset: int,
        sequence_order: str,
    ) -> Tuple[List, List]:
        """Check the sequence arguments, then split grouped_refs into
        latest-mode and sequence-mode feature views.

        Latest-mode views ignore the sequence arguments, so one request can mix
        both. A sequence_length above 1 with no sequence-mode view raises.
        """
        if sequence_length < 0:
            raise ValueError("sequence_length must not be negative.")
        if sequence_offset < 0:
            raise ValueError("sequence_offset must not be negative.")
        if sequence_order not in ("desc", "asc"):
            raise ValueError("sequence_order must be either 'desc' or 'asc'.")

        latest_refs, sequence_refs = [], []
        for table, requested_features in grouped_refs:
            online_config = getattr(table, "online_config", None)
            if online_config is not None and online_config.mode == "sequence":
                sequence_refs.append((table, requested_features))
            else:
                latest_refs.append((table, requested_features))

        if sequence_length > 1 and latest_refs and not sequence_refs:
            raise SequenceReadNotSupported([table.name for table, _ in latest_refs])
        return latest_refs, sequence_refs

    def _read_sequence_features_per_fv(
        self,
        config: RepoConfig,
        sequence_refs: List,
        join_key_values: Dict,
        entity_name_to_join_key_map: Dict,
        online_features_response,
        full_feature_names: bool,
        include_feature_view_version_metadata: bool,
        sequence_length: int,
        sequence_offset: int,
        sequence_order: str,
    ) -> None:
        """Read sequence-mode feature views with online_read_sequence.

        A sequence_length of 0 or 1 returns one value per feature, read from
        the event at sequence_offset. Above 1, each value is a list of events.
        """
        for table, requested_features in sequence_refs:
            table_entity_values, idxs, output_len = utils._get_unique_entities(
                table, join_key_values, entity_name_to_join_key_map
            )
            sequences = self.online_read_sequence(
                config=config,
                table=table,
                entity_keys=utils._get_entity_key_protos(table_entity_values),
                requested_features=requested_features,
                limit=max(sequence_length, 1),
                offset=sequence_offset,
                order=sequence_order,
            )
            utils._populate_response_from_sequence_data(
                requested_features,
                sequences,
                idxs,
                online_features_response,
                full_feature_names,
                table,
                output_len,
                include_feature_view_version_metadata,
                as_lists=sequence_length > 1,
            )

    async def _read_sequence_features_per_fv_async(
        self,
        config: RepoConfig,
        sequence_refs: List,
        join_key_values: Dict,
        entity_name_to_join_key_map: Dict,
        online_features_response,
        full_feature_names: bool,
        include_feature_view_version_metadata: bool,
        sequence_length: int,
        sequence_offset: int,
        sequence_order: str,
    ) -> None:
        """Async version of :meth:`_read_sequence_features_per_fv`.

        Reads all feature views concurrently via ``asyncio.gather``.
        """

        async def query_table(table, requested_features):
            table_entity_values, idxs, output_len = utils._get_unique_entities(
                table, join_key_values, entity_name_to_join_key_map
            )
            sequences = await self.online_read_sequence_async(
                config=config,
                table=table,
                entity_keys=utils._get_entity_key_protos(table_entity_values),
                requested_features=requested_features,
                limit=max(sequence_length, 1),
                offset=sequence_offset,
                order=sequence_order,
            )
            return idxs, sequences, output_len

        all_responses = await asyncio.gather(
            *[
                query_table(table, requested_features)
                for table, requested_features in sequence_refs
            ]
        )

        for (idxs, sequences, output_len), (table, requested_features) in zip(
            all_responses, sequence_refs
        ):
            utils._populate_response_from_sequence_data(
                requested_features,
                sequences,
                idxs,
                online_features_response,
                full_feature_names,
                table,
                output_len,
                include_feature_view_version_metadata,
                as_lists=sequence_length > 1,
            )

    async def read_precomputed_vectors_async(
        self,
        config: RepoConfig,
        feature_service_name: str,
        project: str,
        entity_keys: List[EntityKeyProto],
    ) -> List[Optional[bytes]]:
        """Async version of :meth:`read_precomputed_vectors`.

        The default implementation delegates to the sync method via the event
        loop executor.  Online stores with native async support should override.
        """
        loop = asyncio.get_event_loop()
        return await loop.run_in_executor(
            None,
            self.read_precomputed_vectors,
            config,
            feature_service_name,
            project,
            entity_keys,
        )

    async def get_online_features_async(
        self,
        config: RepoConfig,
        features: Union[List[str], FeatureService],
        entity_rows: Union[
            List[Dict[str, Any]],
            Mapping[str, Union[Sequence[Any], Sequence[ValueProto], RepeatedValue]],
        ],
        registry: BaseRegistry,
        project: str,
        full_feature_names: bool = False,
        include_feature_view_version_metadata: bool = False,
        sequence_length: int = 1,
        sequence_offset: int = 0,
        sequence_order: str = "desc",
    ) -> OnlineResponse:
        if isinstance(entity_rows, list):
            # An empty batch carries no column names; downstream handles zero rows.
            columnar: Dict[str, List[Any]] = (
                {k: [] for k in entity_rows[0].keys()} if entity_rows else {}
            )
            for entity_row in entity_rows:
                for key, value in entity_row.items():
                    try:
                        columnar[key].append(value)
                    except KeyError as e:
                        raise ValueError(
                            "All entity_rows must have the same keys."
                        ) from e

            entity_rows = columnar

        (
            join_key_values,
            grouped_refs,
            entity_name_to_join_key_map,
            requested_on_demand_feature_views,
            feature_refs,
            requested_result_row_names,
            online_features_response,
        ) = utils._prepare_entities_to_read_from_online_store(
            registry=registry,
            project=project,
            features=features,
            entity_values=entity_rows,
            full_feature_names=full_feature_names,
            native_entity_values=True,
        )

        # Check for versioned reads on unsupported stores
        self._check_versioned_read_support(grouped_refs)
        latest_refs, sequence_refs = self._split_sequence_refs(
            grouped_refs, sequence_length, sequence_offset, sequence_order
        )

        _track_read = False
        try:
            from feast.metrics import _config as _metrics_config

            _track_read = _metrics_config.online_features
        except Exception:
            pass

        if _track_read:
            import time as _time

            _read_start = _time.monotonic()

        use_precomputed = (
            isinstance(features, FeatureService)
            and getattr(features, "precompute_online", False)
            and not requested_on_demand_feature_views
            and not sequence_refs
        )

        precomputed_ok = False
        if use_precomputed and grouped_refs:
            assert isinstance(features, FeatureService)
            first_table = grouped_refs[0][0]
            first_entity_values, first_idxs, output_len = utils._get_unique_entities(
                first_table, join_key_values, entity_name_to_join_key_map
            )
            entity_key_protos = utils._get_entity_key_protos(first_entity_values)

            blobs = await self.read_precomputed_vectors_async(
                config, features.name, project, entity_key_protos
            )
            expected_names = self._compute_expected_feature_names(
                grouped_refs, full_feature_names
            )
            precomputed_ok = self._try_precomputed_fast_path(
                blobs,
                expected_names,
                online_features_response,
                full_feature_names,
                output_len,
                first_idxs,
                grouped_refs,
                registry,
                project,
                feature_service=features,
            )
            if not precomputed_ok:
                raise RuntimeError(
                    f"FeatureService '{features.name}' has precompute_online=True "
                    f"but pre-computed vectors could not be read. "
                    f"Run `feast precompute {features.name}` or materialize to "
                    f"populate vectors."
                )

        if not precomputed_ok:
            # Route tiled views to the base tile path before any backend-specific
            # batching, which reads ordinary entity keys rather than hop tiles.
            tiled_refs, plain_refs = self._split_tiled_refs(latest_refs)
            await self._read_tiled_features_per_fv_async(
                config,
                tiled_refs,
                join_key_values,
                entity_name_to_join_key_map,
                online_features_response,
                full_feature_names,
                include_feature_view_version_metadata,
            )
            await self._read_features_per_fv_async(
                config,
                plain_refs,
                join_key_values,
                entity_name_to_join_key_map,
                online_features_response,
                full_feature_names,
                include_feature_view_version_metadata,
            )
            await self._read_sequence_features_per_fv_async(
                config,
                sequence_refs,
                join_key_values,
                entity_name_to_join_key_map,
                online_features_response,
                full_feature_names,
                include_feature_view_version_metadata,
                sequence_length,
                sequence_offset,
                sequence_order,
            )

        if _track_read:
            from feast.metrics import track_online_store_read

            track_online_store_read(_time.monotonic() - _read_start)

        feature_types = self._build_feature_types(grouped_refs)

        if requested_on_demand_feature_views:
            odfv_output_names = utils._augment_response_with_on_demand_transforms(
                online_features_response,
                feature_refs,
                requested_on_demand_feature_views,
                full_feature_names,
                feature_types=feature_types,
            )
            # The stored types describe the transformation inputs. An on demand
            # output that reuses an input's name replaces it, so its type no longer applies.
            feature_types = {
                name: value_type
                for name, value_type in feature_types.items()
                if name not in odfv_output_names
            }

        if sequence_length > 1:
            requested_result_row_names = requested_result_row_names | {
                name + utils.SEQUENCE_TIMESTAMPS_SUFFIX
                for name in requested_result_row_names
            }
        utils._drop_unneeded_columns(
            online_features_response, requested_result_row_names
        )
        return OnlineResponse(online_features_response, feature_types=feature_types)

    @staticmethod
    def _build_feature_types(
        grouped_refs: List,
    ) -> Dict[str, ValueType]:
        """Build a mapping of feature names to ValueType from grouped feature view refs.

        Includes both bare names and prefixed names (feature_view__feature) so that
        lookups succeed regardless of the full_feature_names setting.
        """
        feature_types: Dict[str, ValueType] = {}
        for table, requested_features in grouped_refs:
            table_name = table.projection.name_to_use()
            for field in table.features:
                if field.name in requested_features:
                    vtype = field.dtype.to_value_type()
                    feature_types[field.name] = vtype
                    feature_types[f"{table_name}__{field.name}"] = vtype
        return feature_types

    @staticmethod
    def _compute_expected_feature_names(
        grouped_refs: List, full_feature_names: bool
    ) -> List[str]:
        """Derive the deterministic feature name list for schema comparison."""
        names: List[str] = []
        for table, requested_features in grouped_refs:
            table_name = table.projection.name_to_use()
            for fn in requested_features:
                if fn.startswith("_ts:"):
                    continue
                names.append(f"{table_name}__{fn}" if full_feature_names else fn)
        return names

    @staticmethod
    def _try_precomputed_fast_path(
        blobs: List[Optional[bytes]],
        expected_feature_names: List[str],
        online_features_response: Any,
        full_feature_names: bool,
        num_rows: int,
        entity_row_indices: Sequence[Sequence[int]],
        grouped_refs: List,
        registry: BaseRegistry,
        project: str,
        feature_service: Optional[Any] = None,
    ) -> bool:
        """Build the response from pre-computed vectors.

        ``entity_row_indices`` maps each deduplicated entity vector to its original
        request rows, preserving input order and repeated entities in the response.

        Returns True if the fast path succeeded for ALL entities, False otherwise
        (caller should fall back to per-FV reads).
        """
        from feast.protos.feast.core.PrecomputedFeatureVector_pb2 import (
            PrecomputedFeatureVector,
        )
        from feast.protos.feast.serving.ServingService_pb2 import (
            FieldStatus,
            GetOnlineFeaturesResponse,
        )

        for i, blob in enumerate(blobs):
            if blob is None:
                logger.warning(
                    "Pre-computed vector blob is None for entity index %d", i
                )
                return False

        n_features = len(expected_feature_names)
        expected_set = set(expected_feature_names)

        # Pre-compute feature-index-to-FV-name mapping once (not per entity).
        feat_fv_names: List[Optional[str]] = []
        for fname in expected_feature_names:
            feat_fv_names.append(fname.split("__", 1)[0] if "__" in fname else None)

        # Pre-compute FV TTLs once.
        fv_ttls: Dict[str, Optional[int]] = {}
        for table, _ in grouped_refs:
            ttl = table.ttl
            fv_ttls[table.projection.name_to_use()] = (
                int(ttl.total_seconds()) if ttl else None
            )

        # Check if any FV actually has a TTL — skip TTL logic entirely if not.
        any_ttl = any(v is not None for v in fv_ttls.values())

        # Parse all blobs, validate schema, build reorder map.
        # Schema is typically identical for all entities, so validate against the
        # first and then just verify the rest match the first (not the expected list).
        first_stored_names: Optional[List[str]] = None
        reorder_map: Optional[List[int]] = None
        vectors: List[PrecomputedFeatureVector] = []

        # A nameless vector is validated by fingerprint and takes its names, in
        # stored order, from the FeatureService it was built for.
        service_names: Optional[List[str]] = None
        service_fingerprint: Optional[str] = None
        if feature_service is not None and hasattr(
            feature_service, "precompute_schema_fingerprint"
        ):
            service_names = feature_service.precompute_feature_names()
            service_fingerprint = feature_service.precompute_schema_fingerprint()

        for blob in blobs:
            vec = PrecomputedFeatureVector()
            vec.ParseFromString(blob)  # type: ignore[arg-type]
            vectors.append(vec)

            stored_names = list(vec.feature_names)
            if not stored_names:
                if (
                    service_names is None
                    or vec.schema_fingerprint != service_fingerprint
                ):
                    logger.warning(
                        "Pre-computed vector fingerprint mismatch at index %d: stored=%s, expected=%s",
                        len(vectors) - 1,
                        vec.schema_fingerprint,
                        service_fingerprint,
                    )
                    return False
                stored_names = service_names

            if first_stored_names is None:
                first_stored_names = stored_names
                # Vectors always store "<fv>__<feature>"; the caller's expected
                # names are bare unless full_feature_names was requested.
                comparable_names = (
                    first_stored_names
                    if full_feature_names
                    else [n.split("__", 1)[-1] for n in first_stored_names]
                )
                if set(comparable_names) != expected_set:
                    logger.warning(
                        "Pre-computed vector schema mismatch: stored=%s, expected=%s",
                        first_stored_names,
                        expected_feature_names,
                    )
                    return False
                if comparable_names != expected_feature_names:
                    name_to_idx = {n: i for i, n in enumerate(comparable_names)}
                    reorder_map = [name_to_idx[n] for n in expected_feature_names]
                feat_fv_names = [
                    first_stored_names[reorder_map[i] if reorder_map else i].split(
                        "__", 1
                    )[0]
                    for i in range(n_features)
                ]
            else:
                if (
                    len(stored_names) != n_features
                    or stored_names != first_stored_names
                ):
                    logger.warning(
                        "Pre-computed vector schema varies across entities at index %d",
                        len(vectors) - 1,
                    )
                    return False

        PRESENT = FieldStatus.PRESENT
        OUTSIDE_MAX_AGE = FieldStatus.OUTSIDE_MAX_AGE
        null_value = ValueProto()
        null_ts = Timestamp()

        feat_values = [[null_value] * num_rows for _ in range(n_features)]
        feat_statuses = [[FieldStatus.NOT_FOUND] * num_rows for _ in range(n_features)]
        ts_list = [null_ts] * num_rows

        now_secs = _time_mod.time() if any_ttl else 0.0

        for entity_idx, vec in enumerate(vectors):
            destination_row_indices = entity_row_indices[entity_idx]
            for row_idx in destination_row_indices:
                ts_list[row_idx] = vec.precomputed_at

            # Build per-FV expiry flags once per entity (not per feature).
            fv_expired: Optional[Dict[str, bool]] = None
            if any_ttl:
                fv_ts_map: Dict[str, Timestamp] = {
                    fvt.feature_view_name: fvt.event_timestamp
                    for fvt in vec.fv_timestamps
                }
                fv_expired = {}
                for fv_name, ttl_val in fv_ttls.items():
                    if ttl_val is not None:
                        event_ts = fv_ts_map.get(fv_name)
                        if event_ts:
                            event_secs = event_ts.seconds + event_ts.nanos / 1e9
                            fv_expired[fv_name] = (now_secs - event_secs) > ttl_val
                        else:
                            fv_expired[fv_name] = False
                    else:
                        fv_expired[fv_name] = False

            stored_values = vec.values
            for out_idx in range(n_features):
                src_idx = reorder_map[out_idx] if reorder_map else out_idx
                status = PRESENT

                if fv_expired:
                    feat_fv = feat_fv_names[out_idx]
                    if feat_fv and fv_expired.get(feat_fv, False):
                        status = OUTSIDE_MAX_AGE

                for row_idx in destination_row_indices:
                    feat_values[out_idx][row_idx] = stored_values[src_idx]
                    feat_statuses[out_idx][row_idx] = status

        online_features_response.metadata.feature_names.val.extend(
            expected_feature_names
        )
        for f_idx in range(n_features):
            online_features_response.results.append(
                GetOnlineFeaturesResponse.FeatureVector(
                    values=feat_values[f_idx],
                    statuses=feat_statuses[f_idx],
                    event_timestamps=ts_list,
                )
            )
        return True

    def write_precomputed_vector(
        self,
        config: RepoConfig,
        feature_service_name: str,
        project: str,
        entity_key: EntityKeyProto,
        vector_bytes: bytes,
    ) -> None:
        """Write a pre-computed feature vector blob for a single entity.

        Stores the blob as a ``bytes_val`` feature under a synthetic FeatureView
        named ``__precomputed__{service_name}``, using the generic
        ``online_write_batch`` API so this works for every online store without
        store-specific overrides.
        """
        from feast.field import Field
        from feast.types import Bytes

        synthetic_fv = FeatureView(
            name=f"__precomputed__{feature_service_name}",
            entities=[],
            schema=[Field(name="vector", dtype=Bytes)],
            source=None,
        )
        val = ValueProto(bytes_val=vector_bytes)
        ts = datetime.utcnow()
        self.online_write_batch(
            config=config,
            table=synthetic_fv,
            data=[(entity_key, {"vector": val}, ts, None)],
            progress=None,
        )

    def read_precomputed_vectors(
        self,
        config: RepoConfig,
        feature_service_name: str,
        project: str,
        entity_keys: List[EntityKeyProto],
    ) -> List[Optional[bytes]]:
        """Read pre-computed feature vector blobs for a batch of entities.

        Returns a list aligned with *entity_keys*.  Each element is either the
        serialized ``PrecomputedFeatureVector`` bytes or ``None`` when no
        pre-computed vector exists for that entity.

        Reads from the synthetic FeatureView written by
        :meth:`write_precomputed_vector` using the generic ``online_read`` API,
        so this works for every online store without store-specific overrides.
        """
        from feast.field import Field
        from feast.types import Bytes

        synthetic_fv = FeatureView(
            name=f"__precomputed__{feature_service_name}",
            entities=[],
            schema=[Field(name="vector", dtype=Bytes)],
            source=None,
        )
        try:
            rows = self.online_read(
                config=config,
                table=synthetic_fv,
                entity_keys=entity_keys,
                requested_features=["vector"],
            )
        except Exception:
            return [None] * len(entity_keys)

        result: List[Optional[bytes]] = []
        for _ts, feature_dict in rows:
            if feature_dict and "vector" in feature_dict:
                val = feature_dict["vector"]
                if val.HasField("bytes_val"):
                    result.append(val.bytes_val)
                else:
                    result.append(None)
            else:
                result.append(None)
        return result

    @abstractmethod
    def update(
        self,
        config: RepoConfig,
        tables_to_delete: Sequence[FeatureView],
        tables_to_keep: Sequence[
            Union[BatchFeatureView, StreamFeatureView, FeatureView]
        ],
        entities_to_delete: Sequence[Entity],
        entities_to_keep: Sequence[Entity],
        partial: bool,
    ):
        """
        Reconciles cloud resources with the specified set of Feast objects.

        Args:
            config: The config for the current feature store.
            tables_to_delete: Feature views whose corresponding infrastructure should be deleted.
            tables_to_keep: Feature views whose corresponding infrastructure should not be deleted, and
                may need to be updated.
            entities_to_delete: Entities whose corresponding infrastructure should be deleted.
            entities_to_keep: Entities whose corresponding infrastructure should not be deleted, and
                may need to be updated.
            partial: If true, tables_to_delete and tables_to_keep are not exhaustive lists, so
                infrastructure corresponding to other feature views should be not be touched.
        """
        pass

    def plan(
        self, config: RepoConfig, desired_registry_proto: RegistryProto
    ) -> List[InfraObject]:
        """
        Returns the set of InfraObjects required to support the desired registry.

        Args:
            config: The config for the current feature store.
            desired_registry_proto: The desired registry, in proto form.
        """
        return []

    @abstractmethod
    def teardown(
        self,
        config: RepoConfig,
        tables: Sequence[FeatureView],
        entities: Sequence[Entity],
    ):
        """
        Tears down all cloud resources for the specified set of Feast objects.

        Args:
            config: The config for the current feature store.
            tables: Feature views whose corresponding infrastructure should be deleted.
            entities: Entities whose corresponding infrastructure should be deleted.
        """
        pass

    def retrieve_online_documents(
        self,
        config: RepoConfig,
        table: FeatureView,
        requested_features: List[str],
        embedding: List[float],
        top_k: int,
        distance_metric: Optional[str] = None,
    ) -> List[
        Tuple[
            Optional[datetime],
            Optional[EntityKeyProto],
            Optional[ValueProto],
            Optional[ValueProto],
            Optional[ValueProto],
        ]
    ]:
        """
        Retrieves online feature values for the specified embeddings.

        Args:
            distance_metric: distance metric to use for retrieval.
            config: The config for the current feature store.
            table: The feature view whose feature values should be read.
            requested_features: The list of features whose embeddings should be used for retrieval.
            embedding: The embeddings to use for retrieval.
            top_k: The number of documents to retrieve.

        Returns:
            object: A list of top k closest documents to the specified embedding. Each item in the list is a tuple
            where the first item is the event timestamp for the row, and the second item is a dict of feature
            name to embeddings.
        """
        if not requested_features:
            raise ValueError("Requested_features must be specified")
        raise NotImplementedError(
            f"Online store {self.__class__.__name__} does not support online retrieval"
        )

    def retrieve_online_documents_v2(
        self,
        config: RepoConfig,
        table: FeatureView,
        requested_features: List[str],
        embedding: Optional[List[float]],
        top_k: int,
        distance_metric: Optional[str] = None,
        query_string: Optional[str] = None,
        filters: Optional[Union[ComparisonFilter, CompoundFilter]] = None,
        include_feature_view_version_metadata: bool = False,
    ) -> List[
        Tuple[
            Optional[datetime],
            Optional[EntityKeyProto],
            Optional[Dict[str, ValueProto]],
        ]
    ]:
        """
        Retrieves online feature values for the specified embeddings.

        Args:
            distance_metric: distance metric to use for retrieval.
            config: The config for the current feature store.
            table: The feature view whose feature values should be read.
            requested_features: The list of features whose embeddings should be used for retrieval.
            embedding: The embeddings to use for retrieval (optional)
            top_k: The number of documents to retrieve.
            query_string: The query string to search for using keyword search (bm25) (optional)
            filters: Optional metadata filters (ComparisonFilter or CompoundFilter)
                to narrow results before ranking.

        Returns:
            object: A list of top k closest documents to the specified embedding. Each item in the list is a tuple
            where the first item is the event timestamp for the row, and the second item is a dict of feature
            name to embeddings.
        """
        assert embedding is not None or query_string is not None, (
            "Either embedding or query_string must be specified"
        )
        raise NotImplementedError(
            f"Online store {self.__class__.__name__} does not support online retrieval"
        )

    async def initialize(self, config: RepoConfig) -> None:
        pass

    async def close(self) -> None:
        pass
