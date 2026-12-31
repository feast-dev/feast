# Copyright 2019 The Feast Authors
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
import functools
import logging
from datetime import datetime, timedelta, timezone
from enum import Enum
from pathlib import Path
from threading import RLock
from typing import Any, Dict, List, Optional, Union
from urllib.parse import urlparse

from google.protobuf.duration_pb2 import Duration
from google.protobuf.internal.containers import RepeatedCompositeFieldContainer
from google.protobuf.message import Message

from feast.base_feature_view import BaseFeatureView
from feast.data_source import DataSource
from feast.entity import Entity
from feast.errors import (
    ConflictingFeatureViewNames,
    DataSourceNotFoundException,
    EntityNotFoundException,
    FeatureServiceNotFoundException,
    FeatureViewNotFoundException,
    FeatureViewPinConflict,
    FeatureViewVersionNotFound,
    PermissionNotFoundException,
    ProjectNotFoundException,
    ProjectObjectNotFoundException,
    SavedDatasetNotFound,
    ValidationReferenceNotFound,
)
from feast.feature_service import FeatureService
from feast.feature_view import FeatureView, FeatureViewState
from feast.importer import import_class
from feast.infra.infra_object import Infra
from feast.infra.registry import proto_registry_utils
from feast.infra.registry.base_registry import BaseRegistry
from feast.infra.registry.registry_store import NoopRegistryStore
from feast.labeling.label_view import LabelView
from feast.on_demand_feature_view import OnDemandFeatureView
from feast.permissions.auth_model import AuthConfig, NoAuthConfig
from feast.permissions.permission import Permission
from feast.project import Project
from feast.project_metadata import ProjectMetadata
from feast.proto_utils import serialize_data_source
from feast.protos.feast.core.FeatureViewVersion_pb2 import FeatureViewVersionRecord
from feast.protos.feast.core.Registry_pb2 import Registry as RegistryProto
from feast.repo_config import RegistryConfig
from feast.repo_contents import RepoContents
from feast.saved_dataset import SavedDataset, ValidationReference
from feast.stream_feature_view import StreamFeatureView
from feast.utils import _utc_now, to_naive_utc
from feast.version_utils import (
    generate_version_id,
    parse_version,
    version_tag,
)

REGISTRY_SCHEMA_VERSION = "1"

REGISTRY_STORE_CLASS_FOR_TYPE = {
    "GCSRegistryStore": "feast.infra.registry.gcs.GCSRegistryStore",
    "S3RegistryStore": "feast.infra.registry.s3.S3RegistryStore",
    "FileRegistryStore": "feast.infra.registry.file.FileRegistryStore",
    "AzureRegistryStore": "feast.infra.registry.contrib.azure.azure_registry_store.AzBlobRegistryStore",
    "HDFSRegistryStore": "feast.infra.registry.contrib.hdfs.hdfs_registry_store.HDFSRegistryStore",
}

REGISTRY_STORE_CLASS_FOR_SCHEME = {
    "gs": "GCSRegistryStore",
    "s3": "S3RegistryStore",
    "file": "FileRegistryStore",
    "hdfs": "HDFSRegistryStore",
    "": "FileRegistryStore",
}


class FeastObjectType(Enum):
    PROJECT = "project"
    DATA_SOURCE = "data source"
    ENTITY = "entity"
    FEATURE_VIEW = "feature view"
    ON_DEMAND_FEATURE_VIEW = "on demand feature view"
    STREAM_FEATURE_VIEW = "stream feature view"
    LABEL_VIEW = "label view"
    FEATURE_SERVICE = "feature service"
    PERMISSION = "permission"

    @staticmethod
    def get_objects_from_registry(
        registry: "BaseRegistry", project: str
    ) -> Dict["FeastObjectType", List[Any]]:
        return {
            FeastObjectType.PROJECT: [
                project_obj
                for project_obj in registry.list_projects()
                if project_obj.name == project
            ],
            FeastObjectType.DATA_SOURCE: registry.list_data_sources(project=project),
            FeastObjectType.ENTITY: registry.list_entities(project=project),
            FeastObjectType.FEATURE_VIEW: registry.list_feature_views(project=project),
            FeastObjectType.ON_DEMAND_FEATURE_VIEW: registry.list_on_demand_feature_views(
                project=project
            ),
            FeastObjectType.STREAM_FEATURE_VIEW: registry.list_stream_feature_views(
                project=project,
            ),
            FeastObjectType.LABEL_VIEW: registry.list_label_views(project=project),
            FeastObjectType.FEATURE_SERVICE: registry.list_feature_services(
                project=project
            ),
            FeastObjectType.PERMISSION: registry.list_permissions(project=project),
        }

    @staticmethod
    def get_objects_from_repo_contents(
        repo_contents: RepoContents,
    ) -> Dict["FeastObjectType", List[Any]]:
        return {
            FeastObjectType.PROJECT: repo_contents.projects,
            FeastObjectType.DATA_SOURCE: repo_contents.data_sources,
            FeastObjectType.ENTITY: repo_contents.entities,
            FeastObjectType.FEATURE_VIEW: repo_contents.feature_views,
            FeastObjectType.ON_DEMAND_FEATURE_VIEW: repo_contents.on_demand_feature_views,
            FeastObjectType.STREAM_FEATURE_VIEW: repo_contents.stream_feature_views,
            FeastObjectType.LABEL_VIEW: repo_contents.label_views,
            FeastObjectType.FEATURE_SERVICE: repo_contents.feature_services,
            FeastObjectType.PERMISSION: repo_contents.permissions,
        }


FEAST_OBJECT_TYPES = [feast_object_type for feast_object_type in FeastObjectType]

logger = logging.getLogger(__name__)


def get_registry_store_class_from_type(registry_store_type: str):
    if not registry_store_type.endswith("RegistryStore"):
        raise Exception('Registry store class name should end with "RegistryStore"')
    if registry_store_type in REGISTRY_STORE_CLASS_FOR_TYPE:
        registry_store_type = REGISTRY_STORE_CLASS_FOR_TYPE[registry_store_type]
    module_name, registry_store_class_name = registry_store_type.rsplit(".", 1)

    return import_class(module_name, registry_store_class_name, "RegistryStore")


def get_registry_store_class_from_scheme(registry_path: str):
    uri = urlparse(registry_path)
    if uri.scheme == "" or (
        len(uri.scheme) == 1 and registry_path[1:3] in (":\\", ":/")
    ):
        registry_store_type = REGISTRY_STORE_CLASS_FOR_SCHEME["file"]
        return get_registry_store_class_from_type(registry_store_type)

    if uri.scheme not in REGISTRY_STORE_CLASS_FOR_SCHEME:
        raise Exception(
            f"Registry path {registry_path} has unsupported scheme {uri.scheme}. "
            f"Supported schemes are file, s3, gs and hdfs."
        )
    else:
        registry_store_type = REGISTRY_STORE_CLASS_FOR_SCHEME[uri.scheme]
        return get_registry_store_class_from_type(registry_store_type)


def _synchronized_mutation(method):
    """Serializes a registry mutation with cache refreshes and other mutations.

    Mutations load the cached registry proto, modify it in memory and commit it
    back to the store. An uncached read (allow_cache=False) reloads the cached
    proto from the store and would otherwise be able to replace it in between,
    so that the commit persists the stale proto and the mutation is silently
    lost. Holding the refresh lock for the whole mutation-to-commit interval
    prevents that interleaving.
    """

    @functools.wraps(method)
    def wrapper(self, *args, **kwargs):
        with self._refresh_lock:
            return method(self, *args, **kwargs)

    return wrapper


class Registry(BaseRegistry):
    def apply_user_metadata(
        self,
        project: str,
        feature_view: BaseFeatureView,
        metadata_bytes: Optional[bytes],
    ):
        pass

    def get_user_metadata(
        self, project: str, feature_view: BaseFeatureView
    ) -> Optional[bytes]:
        pass

    def set_project_metadata(self, project: str, key: str, value: str):
        """Set a custom project metadata key-value pair in the registry backend."""
        if hasattr(self._registry_store, "set_project_metadata"):
            self._registry_store.set_project_metadata(project, key, value)
        else:
            raise NotImplementedError(
                "set_project_metadata not implemented for this registry backend"
            )

    def get_project_metadata(self, project: str, key: str) -> Optional[str]:
        """Get a custom project metadata value by key from the registry backend."""
        if hasattr(self._registry_store, "get_project_metadata"):
            return self._registry_store.get_project_metadata(project, key)
        else:
            raise NotImplementedError(
                "get_project_metadata not implemented for this registry backend"
            )

    # The cached_registry_proto object is used for both reads and writes. In particular,
    # all write operations refresh the cache and modify it in memory; the write must
    # then be persisted to the underlying RegistryStore with a call to commit().
    cached_registry_proto: RegistryProto
    cached_registry_proto_created: datetime
    cached_registry_proto_ttl: timedelta

    def __init__(
        self,
        project: str,
        registry_config: Optional[RegistryConfig],
        repo_path: Optional[Path],
        auth_config: AuthConfig = NoAuthConfig(),
    ):
        """
        Create the Registry object.

        Args:
            registry_config: RegistryConfig object containing the destination path and cache ttl,
            repo_path: Path to the base of the Feast repository
            or where it will be created if it does not exist yet.
        """

        self._refresh_lock = RLock()
        self._auth_config = auth_config

        registry_proto = RegistryProto()
        registry_proto.registry_schema_version = REGISTRY_SCHEMA_VERSION
        self.cached_registry_proto = registry_proto
        self.cached_registry_proto_created = _utc_now()

        self.purge_feast_metadata = (
            registry_config.purge_feast_metadata
            if registry_config is not None
            else False
        )

        self.enable_online_versioning = (
            registry_config.enable_online_feature_view_versioning
            if registry_config is not None
            else False
        )

        self.serve_features_while_materializing = (
            registry_config.serve_features_while_materializing
            if registry_config is not None
            else False
        )

        self.materialization_intervals_retention_mode = (
            registry_config.materialization_intervals_retention_mode
            if registry_config is not None
            else "keep_all"
        )
        self.materialization_intervals_retention_value = (
            registry_config.materialization_intervals_retention_value
            if registry_config is not None
            else None
        )

        self.cache_mode = (
            registry_config.cache_mode if registry_config is not None else "sync"
        )

        self._file_mtime = None
        self._file_path = None

        if registry_config:
            registry_store_type = registry_config.registry_store_type
            registry_path = registry_config.path
            if registry_store_type is None:
                cls = get_registry_store_class_from_scheme(registry_path)
            else:
                cls = get_registry_store_class_from_type(str(registry_store_type))

            self._registry_store = cls(registry_config, repo_path)
            self.cached_registry_proto_ttl = timedelta(
                seconds=(
                    registry_config.cache_ttl_seconds
                    if registry_config.cache_ttl_seconds is not None
                    else 0
                )
            )

            from feast.infra.registry.file import FileRegistryStore

            if isinstance(self._registry_store, FileRegistryStore):
                self._file_path = self._registry_store._filepath
                if self._file_path.exists():
                    self._file_mtime = self._file_path.stat().st_mtime

            try:
                registry_proto = self._registry_store.get_registry_proto()
                self.cached_registry_proto = registry_proto
                self.cached_registry_proto_created = _utc_now()
                # Sync feast_metadata to projects table
                # when purge_feast_metadata is set to True, Delete data from
                # feast_metadata table and list_project_metadata will not return any data
                self._sync_feast_metadata_to_projects_table()
            except FileNotFoundError:
                logger.info("Registry file not found. Creating new registry.")
                self.commit()

    def _sync_feast_metadata_to_projects_table(self):
        """
        Sync feast_metadata to projects table
        """
        feast_metadata_projects = []
        projects_set = []
        # List of project in project_metadata
        for project_metadata in self.cached_registry_proto.project_metadata:
            project = ProjectMetadata.from_proto(project_metadata)
            feast_metadata_projects.append(project.project_name)
        if len(feast_metadata_projects) > 0:
            # List of project in projects
            for project_metadata in self.cached_registry_proto.projects:
                project = Project.from_proto(project_metadata)
                projects_set.append(project.name)

            # Find object in feast_metadata_projects but not in projects
            projects_to_sync = set(feast_metadata_projects) - set(projects_set)
            # Sync feast_metadata to projects table
            for project_name in projects_to_sync:
                project = Project(name=project_name)
                self.cached_registry_proto.projects.append(project.to_proto())

            if self.purge_feast_metadata:
                self.cached_registry_proto.project_metadata = []

    def clone(self) -> "Registry":
        new_registry = Registry("project", None, None, self._auth_config)
        new_registry.cached_registry_proto_ttl = timedelta(seconds=0)
        new_registry.cached_registry_proto = (
            self.cached_registry_proto.__deepcopy__()
            if self.cached_registry_proto
            else RegistryProto()
        )
        new_registry.cached_registry_proto_created = _utc_now()
        new_registry._registry_store = NoopRegistryStore()
        return new_registry

    @_synchronized_mutation
    def update_infra(self, infra: Infra, project: str, commit: bool = True):
        self._prepare_registry_for_changes(project)
        assert self.cached_registry_proto

        self.cached_registry_proto.infra.CopyFrom(infra.to_proto())
        if commit:
            self.commit()

    def get_infra(self, project: str, allow_cache: bool = False) -> Infra:
        registry_proto = self._get_registry_proto(
            project=project, allow_cache=allow_cache
        )
        return Infra.from_proto(registry_proto.infra)

    @_synchronized_mutation
    def apply_entity(self, entity: Entity, project: str, commit: bool = True):
        entity.is_valid()

        now = _utc_now()
        if not entity.created_timestamp:
            entity.created_timestamp = now
        entity.last_updated_timestamp = now

        entity_proto = entity.to_proto()
        entity_proto.spec.project = project
        self._prepare_registry_for_changes(project)
        assert self.cached_registry_proto

        for idx, existing_entity_proto in enumerate(
            self.cached_registry_proto.entities
        ):
            if (
                existing_entity_proto.spec.name == entity_proto.spec.name
                and existing_entity_proto.spec.project == project
            ):
                entity.created_timestamp = (
                    existing_entity_proto.meta.created_timestamp.ToDatetime()
                )
                entity_proto = entity.to_proto()
                entity_proto.spec.project = project
                del self.cached_registry_proto.entities[idx]
                break
        self.cached_registry_proto.entities.append(entity_proto)
        if commit:
            self.commit()

    def list_entities(
        self,
        project: str,
        allow_cache: bool = False,
        tags: Optional[dict[str, str]] = None,
    ) -> List[Entity]:
        registry_proto = self._get_registry_proto(
            project=project, allow_cache=allow_cache
        )
        return proto_registry_utils.list_entities(registry_proto, project, tags)

    def list_data_sources(
        self,
        project: str,
        allow_cache: bool = False,
        tags: Optional[dict[str, str]] = None,
    ) -> List[DataSource]:
        registry_proto = self._get_registry_proto(
            project=project, allow_cache=allow_cache
        )
        return proto_registry_utils.list_data_sources(registry_proto, project, tags)

    @_synchronized_mutation
    def apply_data_source(
        self, data_source: DataSource, project: str, commit: bool = True
    ):
        """Apply a data source to the registry with project-scoped deduplication.

        Filters existing data sources by both name and project (fixes feast-dev/feast#6206),
        preserving the original created_timestamp if the source already exists in the
        target project.
        """
        now = _utc_now()
        if not data_source.created_timestamp:
            data_source.created_timestamp = now
        data_source.last_updated_timestamp = now

        registry = self._prepare_registry_for_changes(project)

        for idx, existing_data_source_proto in enumerate(registry.data_sources):
            if (
                existing_data_source_proto.name == data_source.name
                and existing_data_source_proto.project == project
            ):
                existing_data_source = DataSource.from_proto(existing_data_source_proto)
                # Check if the data source has actually changed
                if existing_data_source == data_source:
                    return
                else:
                    # Preserve created_timestamp from existing data source
                    data_source.created_timestamp = (
                        existing_data_source.created_timestamp
                    )
                    del registry.data_sources[idx]
                    break

        data_source_proto = data_source.to_proto()
        data_source_proto.project = project
        data_source_proto.data_source_class_type = (
            f"{data_source.__class__.__module__}.{data_source.__class__.__name__}"
        )
        self.cached_registry_proto.data_sources.append(data_source_proto)
        if commit:
            self.commit()

    @_synchronized_mutation
    def delete_data_source(self, name: str, project: str, commit: bool = True):
        self._prepare_registry_for_changes(project)
        assert self.cached_registry_proto

        for idx, data_source_proto in enumerate(
            self.cached_registry_proto.data_sources
        ):
            if data_source_proto.name == name and data_source_proto.project == project:
                del self.cached_registry_proto.data_sources[idx]
                if commit:
                    self.commit()
                return
        raise DataSourceNotFoundException(name)

    @_synchronized_mutation
    def apply_feature_service(
        self, feature_service: FeatureService, project: str, commit: bool = True
    ):
        feature_service.prepare_for_apply(self, project, allow_cache=True)
        now = _utc_now()
        if not feature_service.created_timestamp:
            feature_service.created_timestamp = now
        feature_service.last_updated_timestamp = now

        feature_service_proto = feature_service.to_proto()
        feature_service_proto.spec.project = project

        registry = self._prepare_registry_for_changes(project)

        for idx, existing_feature_service_proto in enumerate(registry.feature_services):
            if (
                existing_feature_service_proto.spec.name
                == feature_service_proto.spec.name
                and existing_feature_service_proto.spec.project == project
            ):
                feature_service.created_timestamp = (
                    existing_feature_service_proto.meta.created_timestamp.ToDatetime()
                )
                feature_service_proto = feature_service.to_proto()
                feature_service_proto.spec.project = project
                del registry.feature_services[idx]
        self.cached_registry_proto.feature_services.append(feature_service_proto)
        if commit:
            self.commit()

    def list_feature_services(
        self,
        project: str,
        allow_cache: bool = False,
        tags: Optional[dict[str, str]] = None,
    ) -> List[FeatureService]:
        registry_proto = self._get_registry_proto(
            project=project, allow_cache=allow_cache
        )
        return proto_registry_utils.list_feature_services(registry_proto, project, tags)

    def get_feature_service(
        self, name: str, project: str, allow_cache: bool = False
    ) -> FeatureService:
        registry_proto = self._get_registry_proto(
            project=project, allow_cache=allow_cache
        )
        return proto_registry_utils.get_feature_service(registry_proto, name, project)

    def get_entity(self, name: str, project: str, allow_cache: bool = False) -> Entity:
        registry_proto = self._get_registry_proto(
            project=project, allow_cache=allow_cache
        )
        return proto_registry_utils.get_entity(registry_proto, name, project)

    def _infer_fv_type_string(self, feature_view) -> str:
        if isinstance(feature_view, LabelView):
            return "label_view"
        elif isinstance(feature_view, StreamFeatureView):
            return "stream_feature_view"
        elif isinstance(feature_view, FeatureView):
            return "feature_view"
        elif isinstance(feature_view, OnDemandFeatureView):
            return "on_demand_feature_view"
        else:
            raise ValueError(f"Unexpected feature view type: {type(feature_view)}")

    def _proto_class_for_type(self, fv_type: str):
        from feast.protos.feast.core.FeatureView_pb2 import (
            FeatureView as FeatureViewProto,
        )
        from feast.protos.feast.core.LabelView_pb2 import (
            LabelView as LabelViewProto,
        )
        from feast.protos.feast.core.OnDemandFeatureView_pb2 import (
            OnDemandFeatureView as OnDemandFeatureViewProto,
        )
        from feast.protos.feast.core.StreamFeatureView_pb2 import (
            StreamFeatureView as StreamFeatureViewProto,
        )

        if fv_type == "label_view":
            return LabelViewProto, LabelView
        elif fv_type == "stream_feature_view":
            return StreamFeatureViewProto, StreamFeatureView
        elif fv_type == "feature_view":
            return FeatureViewProto, FeatureView
        elif fv_type == "on_demand_feature_view":
            return OnDemandFeatureViewProto, OnDemandFeatureView
        else:
            raise ValueError(f"Unknown feature view type: {fv_type}")

    def _next_version_number(self, name: str, project: str) -> int:
        history = self.cached_registry_proto.feature_view_version_history
        max_ver = -1
        for record in history.records:
            if record.feature_view_name == name and record.project_id == project:
                if record.version_number > max_ver:
                    max_ver = record.version_number
        return max_ver + 1

    def _get_version_record(
        self, name: str, project: str, version_number: int
    ) -> Optional[FeatureViewVersionRecord]:
        history = self.cached_registry_proto.feature_view_version_history
        for record in history.records:
            if (
                record.feature_view_name == name
                and record.project_id == project
                and record.version_number == version_number
            ):
                return record
        return None

    def _update_metadata_fields(
        self, existing_proto: Any, updated_fv: BaseFeatureView
    ) -> None:
        """Update non-version-significant fields without creating new version."""
        from feast.feature_view import FeatureView
        from feast.labeling.label_view import LabelView

        # Metadata fields
        existing_proto.spec.description = updated_fv.description
        existing_proto.spec.tags.clear()
        existing_proto.spec.tags.update(updated_fv.tags)
        existing_proto.spec.owner = updated_fv.owner
        if hasattr(existing_proto.spec, "org") and hasattr(updated_fv, "org"):
            existing_proto.spec.org = getattr(updated_fv, "org") or ""
        if hasattr(existing_proto.spec, "version") and hasattr(updated_fv, "version"):
            existing_proto.spec.version = getattr(updated_fv, "version")

        # Configuration fields (FeatureView / LabelView TTL)
        # Note: don't gate this on `updated_fv.ttl` being truthy -- None and
        # timedelta(0) are both the documented way to express "no ttl", and
        # are falsy, so that check would silently drop the update exactly
        # when a user clears an existing ttl.
        if hasattr(existing_proto.spec, "ttl") and hasattr(updated_fv, "ttl"):
            if isinstance(updated_fv, FeatureView):
                ttl_duration = updated_fv.get_ttl_duration()
                existing_proto.spec.ttl.CopyFrom(
                    ttl_duration if ttl_duration is not None else Duration()
                )
            elif isinstance(updated_fv, LabelView):
                ttl_duration = Duration()
                if updated_fv.ttl is not None:
                    try:
                        ttl_duration.FromTimedelta(updated_fv.ttl)
                    except (ValueError, OverflowError) as e:
                        raise ValueError(f"Invalid TTL value: {updated_fv.ttl}") from e
                existing_proto.spec.ttl.CopyFrom(ttl_duration)
        if hasattr(existing_proto.spec, "online") and hasattr(updated_fv, "online"):
            existing_proto.spec.online = getattr(updated_fv, "online")
        if hasattr(existing_proto.spec, "offline") and hasattr(updated_fv, "offline"):
            existing_proto.spec.offline = getattr(updated_fv, "offline")
        if hasattr(existing_proto.spec, "enable_validation") and hasattr(
            updated_fv, "enable_validation"
        ):
            existing_proto.spec.enable_validation = getattr(
                updated_fv, "enable_validation"
            )
        if hasattr(existing_proto.spec, "online_config") and isinstance(
            updated_fv, FeatureView
        ):
            if updated_fv.online_config is None:
                existing_proto.spec.ClearField("online_config")
            else:
                existing_proto.spec.online_config.CopyFrom(
                    updated_fv.online_config.to_proto()
                )

        # Persist aggregations/tiling too, so a re-apply that leaves the schema
        # unchanged (e.g. sum -> avg, or a tiling tweak) is not dropped here.
        if hasattr(existing_proto.spec, "aggregations") and hasattr(
            updated_fv, "aggregations"
        ):
            del existing_proto.spec.aggregations[:]
            existing_proto.spec.aggregations.extend(
                agg.to_proto() for agg in updated_fv.aggregations
            )
        if hasattr(existing_proto.spec, "enable_tiling") and hasattr(
            updated_fv, "enable_tiling"
        ):
            existing_proto.spec.enable_tiling = getattr(updated_fv, "enable_tiling")
        if hasattr(existing_proto.spec, "tiling_hop_size") and hasattr(
            updated_fv, "tiling_hop_size"
        ):
            if getattr(updated_fv, "tiling_hop_size") is None:
                existing_proto.spec.ClearField("tiling_hop_size")
            else:
                existing_proto.spec.tiling_hop_size.FromTimedelta(
                    updated_fv.tiling_hop_size
                )

        # Enabled/disabled state
        if hasattr(existing_proto.spec, "disabled") and hasattr(updated_fv, "enabled"):
            existing_proto.spec.disabled = not getattr(updated_fv, "enabled")

        # Lifecycle state — skip STATE_UNSPECIFIED so that ``feast apply``
        # does not accidentally reset an AVAILABLE_ONLINE view.
        if hasattr(existing_proto.meta, "state") and hasattr(updated_fv, "state"):
            state_val = getattr(updated_fv, "state")
            if (
                isinstance(state_val, FeatureViewState)
                and state_val != FeatureViewState.STATE_UNSPECIFIED
            ):
                existing_proto.meta.state = state_val.to_proto()

        # OnDemandFeatureView configuration
        if hasattr(existing_proto.spec, "write_to_online_store") and hasattr(
            updated_fv, "write_to_online_store"
        ):
            existing_proto.spec.write_to_online_store = getattr(
                updated_fv, "write_to_online_store"
            )
        if hasattr(existing_proto.spec, "singleton") and hasattr(
            updated_fv, "singleton"
        ):
            existing_proto.spec.singleton = getattr(updated_fv, "singleton")
        # track_metrics is stored as an internal tag, which the tags update
        # above has cleared.
        if isinstance(updated_fv, OnDemandFeatureView) and updated_fv.track_metrics:
            existing_proto.spec.tags[OnDemandFeatureView._TRACK_METRICS_TAG] = "true"

        # StreamFeatureView tiling configuration
        if hasattr(existing_proto.spec, "enable_tiling") and hasattr(
            updated_fv, "enable_tiling"
        ):
            existing_proto.spec.enable_tiling = updated_fv.enable_tiling
        if hasattr(existing_proto.spec, "tiling_hop_size") and hasattr(
            updated_fv, "tiling_hop_size"
        ):
            if updated_fv.tiling_hop_size is None:
                existing_proto.spec.ClearField("tiling_hop_size")
            else:
                existing_proto.spec.tiling_hop_size.FromTimedelta(
                    updated_fv.tiling_hop_size
                )

        # LabelView-specific configuration
        if hasattr(existing_proto.spec, "labeler_field") and hasattr(
            updated_fv, "labeler_field"
        ):
            existing_proto.spec.labeler_field = updated_fv.labeler_field
        if hasattr(existing_proto.spec, "conflict_policy") and hasattr(
            updated_fv, "conflict_policy"
        ):
            existing_proto.spec.conflict_policy = updated_fv.conflict_policy.to_proto()

        if hasattr(existing_proto.spec, "reference_feature_view") and hasattr(
            updated_fv, "reference_feature_view"
        ):
            existing_proto.spec.reference_feature_view = (
                updated_fv.reference_feature_view or ""
            )

        # Data sources (treat as configuration)
        if (
            hasattr(existing_proto.spec, "batch_source")
            and hasattr(updated_fv, "batch_source")
            and updated_fv.batch_source
        ):
            existing_proto.spec.batch_source.CopyFrom(
                updated_fv.batch_source.to_proto()
            )
        if hasattr(existing_proto.spec, "stream_source") and hasattr(
            updated_fv, "stream_source"
        ):
            if updated_fv.stream_source:
                existing_proto.spec.stream_source.CopyFrom(
                    updated_fv.stream_source.to_proto()
                )
            else:
                existing_proto.spec.ClearField("stream_source")
        # LabelViewSpec has a single optional `source` field instead
        if isinstance(updated_fv, LabelView):
            source_proto = serialize_data_source(updated_fv.source)
            if source_proto is not None:
                existing_proto.spec.source.CopyFrom(source_proto)
            else:
                existing_proto.spec.ClearField("source")

        # Update or clear version pin
        if hasattr(existing_proto.meta, "current_version_number") and hasattr(
            updated_fv, "current_version_number"
        ):
            if updated_fv.current_version_number is not None:
                existing_proto.meta.current_version_number = (
                    updated_fv.current_version_number
                )
            else:
                # Unpin: reset to proto default (0).
                # from_proto interprets cvn=0 with spec.version="latest" as None.
                existing_proto.meta.current_version_number = 0

        # Update timestamp
        existing_proto.meta.last_updated_timestamp.FromDatetime(_utc_now())

    def _save_version_record(
        self,
        name: str,
        project: str,
        version_number: int,
        fv_type: str,
        proto_bytes: bytes,
    ):
        now = _utc_now()
        record = FeatureViewVersionRecord(
            feature_view_name=name,
            project_id=project,
            version_number=version_number,
            feature_view_type=fv_type,
            feature_view_proto=proto_bytes,
            description="",
            version_id=generate_version_id(),
        )
        record.created_timestamp.FromDatetime(now)
        self.cached_registry_proto.feature_view_version_history.records.append(record)

    def list_feature_view_versions(
        self, name: str, project: str
    ) -> List[Dict[str, Any]]:
        history = self.cached_registry_proto.feature_view_version_history
        results = []
        for record in history.records:
            if record.feature_view_name == name and record.project_id == project:
                results.append(
                    {
                        "version": version_tag(record.version_number),
                        "version_number": record.version_number,
                        "feature_view_type": record.feature_view_type,
                        "created_timestamp": record.created_timestamp.ToDatetime(),
                        "version_id": record.version_id,
                    }
                )
        results.sort(key=lambda r: r["version_number"])
        return results

    def get_feature_view_by_version(
        self, name: str, project: str, version_number: int, allow_cache: bool = False
    ) -> BaseFeatureView:
        record = self._get_version_record(name, project, version_number)
        if record is None:
            raise FeatureViewVersionNotFound(name, version_tag(version_number), project)
        proto_class, python_class = self._proto_class_for_type(record.feature_view_type)
        snap_proto = proto_class.FromString(record.feature_view_proto)
        fv = python_class.from_proto(snap_proto)
        fv.current_version_number = version_number
        return fv

    @_synchronized_mutation
    def apply_feature_view(
        self,
        feature_view: BaseFeatureView,
        project: str,
        commit: bool = True,
        no_promote: bool = False,
    ):
        feature_view.ensure_valid()

        now = _utc_now()
        if not feature_view.created_timestamp:
            feature_view.created_timestamp = now
        feature_view.last_updated_timestamp = now

        fv_type_str = self._infer_fv_type_string(feature_view)
        is_latest, pin_version = parse_version(feature_view.version)

        if not is_latest:
            # Explicit version: check if it exists (pin/revert) or not (forward declaration).
            # Note: The file registry is last-write-wins for true concurrent races —
            # this is a pre-existing limitation for all file registry operations.
            # For multi-client environments, use the SQL registry.
            record = self._get_version_record(feature_view.name, project, pin_version)

            if record is not None:
                # Version exists → pin/revert to that snapshot
                # Check that the user hasn't also modified the definition.
                # Compare user's FV (with version="latest") against active FV.
                self._prepare_registry_for_changes(project)
                try:
                    active_fv = proto_registry_utils.get_any_feature_view(
                        self.cached_registry_proto, feature_view.name, project
                    )
                    user_fv_copy = feature_view.__copy__()
                    user_fv_copy.version = "latest"
                    active_fv.version = "latest"
                    # Clear metadata that differs due to registry state
                    user_fv_copy.created_timestamp = active_fv.created_timestamp
                    user_fv_copy.last_updated_timestamp = (
                        active_fv.last_updated_timestamp
                    )
                    user_fv_copy.current_version_number = (
                        active_fv.current_version_number
                    )
                    if hasattr(active_fv, "materialization_intervals"):
                        user_fv_copy.materialization_intervals = (
                            active_fv.materialization_intervals
                        )
                    if user_fv_copy != active_fv:
                        raise FeatureViewPinConflict(
                            feature_view.name, version_tag(pin_version)
                        )
                except FeatureViewNotFoundException:
                    pass

                proto_class, python_class = self._proto_class_for_type(
                    record.feature_view_type
                )
                snap_proto = proto_class.FromString(record.feature_view_proto)
                restored_fv = python_class.from_proto(snap_proto)
                restored_fv.version = feature_view.version
                restored_fv.current_version_number = pin_version
                restored_fv.last_updated_timestamp = now
                # Apply the restored FV using the standard path below
                feature_view = restored_fv
            else:
                # Version doesn't exist → forward declaration: create it
                feature_view.current_version_number = pin_version
                feature_view_proto = feature_view.to_proto()
                feature_view_proto.spec.project = project
                snapshot_proto_bytes = feature_view_proto.SerializeToString()
                self._prepare_registry_for_changes(project)
                self._save_version_record(
                    feature_view.name,
                    project,
                    pin_version,
                    fv_type_str,
                    snapshot_proto_bytes,
                )
                # Fall through to apply the FV as active (with current_version_number set)

        feature_view_proto = feature_view.to_proto()
        feature_view_proto.spec.project = project
        self._prepare_registry_for_changes(project)
        assert self.cached_registry_proto

        self._check_conflicting_feature_view_names(feature_view, project)
        existing_feature_views_of_same_type: RepeatedCompositeFieldContainer
        if isinstance(feature_view, LabelView):
            existing_feature_views_of_same_type = self.cached_registry_proto.label_views
        elif isinstance(feature_view, StreamFeatureView):
            existing_feature_views_of_same_type = (
                self.cached_registry_proto.stream_feature_views
            )
        elif isinstance(feature_view, FeatureView):
            existing_feature_views_of_same_type = (
                self.cached_registry_proto.feature_views
            )
        elif isinstance(feature_view, OnDemandFeatureView):
            existing_feature_views_of_same_type = (
                self.cached_registry_proto.on_demand_feature_views
            )
        else:
            raise ValueError(f"Unexpected feature view type: {type(feature_view)}")

        old_proto_bytes = None
        for idx, existing_feature_view_proto in enumerate(
            existing_feature_views_of_same_type
        ):
            if (
                existing_feature_view_proto.spec.name == feature_view_proto.spec.name
                and existing_feature_view_proto.spec.project == project
            ):
                existing_feature_view = feature_view.__class__.from_proto(
                    existing_feature_view_proto
                )
                if not feature_view._schema_or_udf_changed(existing_feature_view):
                    # Update non-version-significant fields in place
                    self._update_metadata_fields(
                        existing_feature_view_proto, feature_view
                    )
                    if commit:
                        self.commit()
                    return
                else:
                    old_proto_bytes = existing_feature_view_proto.SerializeToString()
                    # Save a copy before deletion for no_promote restore
                    existing_proto_copy = type(existing_feature_view_proto)()
                    existing_proto_copy.CopyFrom(existing_feature_view_proto)
                    existing_feature_view = type(feature_view).from_proto(
                        existing_feature_view_proto
                    )
                    feature_view.created_timestamp = (
                        existing_feature_view.created_timestamp
                    )
                    if isinstance(feature_view, (FeatureView, StreamFeatureView)):
                        feature_view.update_materialization_intervals(
                            existing_feature_view.materialization_intervals
                        )
                    feature_view_proto = feature_view.to_proto()
                    feature_view_proto.spec.project = project
                    del existing_feature_views_of_same_type[idx]
                    break

        # Version history tracking
        if is_latest:
            if old_proto_bytes is not None:
                # FV changed: save old as a version if first time, then save new
                next_ver = self._next_version_number(feature_view.name, project)
                if next_ver == 0:
                    self._save_version_record(
                        feature_view.name, project, 0, fv_type_str, old_proto_bytes
                    )
                    next_ver = 1

                if no_promote:
                    # Save version snapshot but keep the old active definition
                    no_promote_fv = feature_view.__copy__()
                    no_promote_fv.current_version_number = next_ver
                    no_promote_proto = no_promote_fv.to_proto()
                    no_promote_proto.spec.project = project
                    no_promote_proto_bytes = no_promote_proto.SerializeToString()
                    self._save_version_record(
                        feature_view.name,
                        project,
                        next_ver,
                        fv_type_str,
                        no_promote_proto_bytes,
                    )
                    # Re-insert the old active definition (was deleted above)
                    existing_feature_views_of_same_type.append(existing_proto_copy)
                    if commit:
                        self.commit()
                    return

                feature_view.current_version_number = next_ver
                feature_view_proto = feature_view.to_proto()
                feature_view_proto.spec.project = project
                new_proto_bytes = feature_view_proto.SerializeToString()
                self._save_version_record(
                    feature_view.name, project, next_ver, fv_type_str, new_proto_bytes
                )
            else:
                # New FV: save as v0
                feature_view.current_version_number = 0
                feature_view_proto = feature_view.to_proto()
                feature_view_proto.spec.project = project
                new_proto_bytes = feature_view_proto.SerializeToString()
                self._save_version_record(
                    feature_view.name, project, 0, fv_type_str, new_proto_bytes
                )

        existing_feature_views_of_same_type.append(feature_view_proto)
        if commit:
            self.commit()

    def list_stream_feature_views(
        self,
        project: str,
        allow_cache: bool = False,
        tags: Optional[dict[str, str]] = None,
        skip_udf: bool = False,
    ) -> List[StreamFeatureView]:
        registry_proto = self._get_registry_proto(
            project=project, allow_cache=allow_cache
        )
        return proto_registry_utils.list_stream_feature_views(
            registry_proto, project, tags, skip_udf=skip_udf
        )

    def list_on_demand_feature_views(
        self,
        project: str,
        allow_cache: bool = False,
        tags: Optional[dict[str, str]] = None,
        skip_udf: bool = False,
    ) -> List[OnDemandFeatureView]:
        registry_proto = self._get_registry_proto(
            project=project, allow_cache=allow_cache
        )
        return proto_registry_utils.list_on_demand_feature_views(
            registry_proto, project, tags, skip_udf=skip_udf
        )

    def get_on_demand_feature_view(
        self, name: str, project: str, allow_cache: bool = False
    ) -> OnDemandFeatureView:
        registry_proto = self._get_registry_proto(
            project=project, allow_cache=allow_cache
        )
        return proto_registry_utils.get_on_demand_feature_view(
            registry_proto, name, project
        )

    def list_label_views(
        self,
        project: str,
        allow_cache: bool = False,
        tags: Optional[dict[str, str]] = None,
    ) -> List[LabelView]:
        registry_proto = self._get_registry_proto(
            project=project, allow_cache=allow_cache
        )
        return proto_registry_utils.list_label_views(registry_proto, project, tags)

    def get_label_view(
        self, name: str, project: str, allow_cache: bool = False
    ) -> LabelView:
        registry_proto = self._get_registry_proto(
            project=project, allow_cache=allow_cache
        )
        return proto_registry_utils.get_label_view(registry_proto, name, project)

    @_synchronized_mutation
    def delete_label_view(self, name: str, project: str, commit: bool = True):
        self._prepare_registry_for_changes(project)
        assert self.cached_registry_proto

        for idx, existing_label_view_proto in enumerate(
            self.cached_registry_proto.label_views
        ):
            if (
                existing_label_view_proto.spec.name == name
                and existing_label_view_proto.spec.project == project
            ):
                del self.cached_registry_proto.label_views[idx]
                if commit:
                    self.commit()
                return
        raise FeatureViewNotFoundException(name, project)

    def get_data_source(
        self, name: str, project: str, allow_cache: bool = False
    ) -> DataSource:
        registry_proto = self._get_registry_proto(
            project=project, allow_cache=allow_cache
        )
        return proto_registry_utils.get_data_source(registry_proto, name, project)

    @_synchronized_mutation
    def apply_materialization(
        self,
        feature_view: Union[FeatureView, OnDemandFeatureView, LabelView],
        project: str,
        start_date: datetime,
        end_date: datetime,
        commit: bool = True,
    ):
        if isinstance(feature_view, LabelView):
            raise ValueError(
                f"Cannot apply materialization for LabelView {feature_view.name}. "
                f"Use FeatureStore.push() to write labels."
            )

        self._prepare_registry_for_changes(project)
        assert self.cached_registry_proto

        for idx, existing_feature_view_proto in enumerate(
            self.cached_registry_proto.feature_views
        ):
            if (
                existing_feature_view_proto.spec.name == feature_view.name
                and existing_feature_view_proto.spec.project == project
            ):
                existing_feature_view = FeatureView.from_proto(
                    existing_feature_view_proto
                )
                existing_feature_view.add_materialization_interval(
                    start_date,
                    end_date,
                    self.materialization_intervals_retention_mode,
                    self.materialization_intervals_retention_value,
                )
                existing_feature_view.last_updated_timestamp = _utc_now()
                # Transition state to AVAILABLE_ONLINE after materialization.
                if hasattr(existing_feature_view, "state"):
                    existing_feature_view.state = FeatureViewState.AVAILABLE_ONLINE
                feature_view_proto = existing_feature_view.to_proto()
                feature_view_proto.spec.project = project
                del self.cached_registry_proto.feature_views[idx]
                self.cached_registry_proto.feature_views.append(feature_view_proto)
                if commit:
                    self.commit()
                return

        for idx, existing_stream_feature_view_proto in enumerate(
            self.cached_registry_proto.stream_feature_views
        ):
            if (
                existing_stream_feature_view_proto.spec.name == feature_view.name
                and existing_stream_feature_view_proto.spec.project == project
            ):
                existing_stream_feature_view = StreamFeatureView.from_proto(
                    existing_stream_feature_view_proto
                )
                existing_stream_feature_view.add_materialization_interval(
                    start_date,
                    end_date,
                    self.materialization_intervals_retention_mode,
                    self.materialization_intervals_retention_value,
                )
                existing_stream_feature_view.last_updated_timestamp = _utc_now()
                # Transition state to AVAILABLE_ONLINE after materialization.
                if hasattr(existing_stream_feature_view, "state"):
                    existing_stream_feature_view.state = (
                        FeatureViewState.AVAILABLE_ONLINE
                    )
                stream_feature_view_proto = existing_stream_feature_view.to_proto()
                stream_feature_view_proto.spec.project = project
                del self.cached_registry_proto.stream_feature_views[idx]
                self.cached_registry_proto.stream_feature_views.append(
                    stream_feature_view_proto
                )
                if commit:
                    self.commit()
                return

    def list_all_feature_views(
        self,
        project: str,
        allow_cache: bool = False,
        tags: Optional[dict[str, str]] = None,
        skip_udf: bool = False,
        updated_since: Optional[datetime] = None,
    ) -> List[BaseFeatureView]:
        registry_proto = self._get_registry_proto(
            project=project, allow_cache=allow_cache
        )
        feature_views = proto_registry_utils.list_all_feature_views(
            registry_proto, project, tags, skip_udf=skip_udf
        )
        if updated_since is not None:
            # last_updated_timestamp from proto is offset-naive UTC; normalise for comparison
            cutoff = to_naive_utc(updated_since)
            feature_views = [
                fv
                for fv in feature_views
                if fv.last_updated_timestamp is not None
                and fv.last_updated_timestamp >= cutoff
            ]
        return feature_views

    def get_any_feature_view(
        self, name: str, project: str, allow_cache: bool = False
    ) -> BaseFeatureView:
        registry_proto = self._get_registry_proto(
            project=project, allow_cache=allow_cache
        )
        return proto_registry_utils.get_any_feature_view(registry_proto, name, project)

    def list_feature_views(
        self,
        project: str,
        allow_cache: bool = False,
        tags: Optional[dict[str, str]] = None,
        skip_udf: bool = False,
    ) -> List[FeatureView]:
        registry_proto = self._get_registry_proto(
            project=project, allow_cache=allow_cache
        )
        return proto_registry_utils.list_feature_views(
            registry_proto, project, tags, skip_udf=skip_udf
        )

    def get_feature_view(
        self, name: str, project: str, allow_cache: bool = False
    ) -> FeatureView:
        registry_proto = self._get_registry_proto(
            project=project, allow_cache=allow_cache
        )
        return proto_registry_utils.get_feature_view(registry_proto, name, project)

    def get_stream_feature_view(
        self, name: str, project: str, allow_cache: bool = False
    ) -> StreamFeatureView:
        registry_proto = self._get_registry_proto(
            project=project, allow_cache=allow_cache
        )
        return proto_registry_utils.get_stream_feature_view(
            registry_proto, name, project
        )

    @_synchronized_mutation
    def delete_feature_service(self, name: str, project: str, commit: bool = True):
        self._prepare_registry_for_changes(project)
        assert self.cached_registry_proto

        for idx, feature_service_proto in enumerate(
            self.cached_registry_proto.feature_services
        ):
            if (
                feature_service_proto.spec.name == name
                and feature_service_proto.spec.project == project
            ):
                del self.cached_registry_proto.feature_services[idx]
                if commit:
                    self.commit()
                return
        raise FeatureServiceNotFoundException(name, project)

    @_synchronized_mutation
    def delete_feature_view(self, name: str, project: str, commit: bool = True):
        self._prepare_registry_for_changes(project)
        assert self.cached_registry_proto

        found = False
        for idx, existing_feature_view_proto in enumerate(
            self.cached_registry_proto.feature_views
        ):
            if (
                existing_feature_view_proto.spec.name == name
                and existing_feature_view_proto.spec.project == project
            ):
                del self.cached_registry_proto.feature_views[idx]
                found = True
                break

        if not found:
            for idx, existing_on_demand_feature_view_proto in enumerate(
                self.cached_registry_proto.on_demand_feature_views
            ):
                if (
                    existing_on_demand_feature_view_proto.spec.name == name
                    and existing_on_demand_feature_view_proto.spec.project == project
                ):
                    del self.cached_registry_proto.on_demand_feature_views[idx]
                    found = True
                    break

        if not found:
            for idx, existing_stream_feature_view_proto in enumerate(
                self.cached_registry_proto.stream_feature_views
            ):
                if (
                    existing_stream_feature_view_proto.spec.name == name
                    and existing_stream_feature_view_proto.spec.project == project
                ):
                    del self.cached_registry_proto.stream_feature_views[idx]
                    found = True
                    break

        if not found:
            for idx, existing_label_view_proto in enumerate(
                self.cached_registry_proto.label_views
            ):
                if (
                    existing_label_view_proto.spec.name == name
                    and existing_label_view_proto.spec.project == project
                ):
                    del self.cached_registry_proto.label_views[idx]
                    found = True
                    break

        if not found:
            raise FeatureViewNotFoundException(name, project)

        # Clean up version history for the deleted feature view
        history = self.cached_registry_proto.feature_view_version_history
        indices_to_remove = [
            i
            for i, record in enumerate(history.records)
            if record.feature_view_name == name and record.project_id == project
        ]
        for i in reversed(indices_to_remove):
            del history.records[i]

        if commit:
            self.commit()

    @_synchronized_mutation
    def delete_entity(self, name: str, project: str, commit: bool = True):
        self._prepare_registry_for_changes(project)
        assert self.cached_registry_proto

        for idx, existing_entity_proto in enumerate(
            self.cached_registry_proto.entities
        ):
            if (
                existing_entity_proto.spec.name == name
                and existing_entity_proto.spec.project == project
            ):
                del self.cached_registry_proto.entities[idx]
                if commit:
                    self.commit()
                return

        raise EntityNotFoundException(name, project)

    @_synchronized_mutation
    def apply_saved_dataset(
        self,
        saved_dataset: SavedDataset,
        project: str,
        commit: bool = True,
    ):
        now = _utc_now()
        if not saved_dataset.created_timestamp:
            saved_dataset.created_timestamp = now
        saved_dataset.last_updated_timestamp = now

        saved_dataset_proto = saved_dataset.to_proto()
        saved_dataset_proto.spec.project = project
        self._prepare_registry_for_changes(project)
        assert self.cached_registry_proto

        for idx, existing_saved_dataset_proto in enumerate(
            self.cached_registry_proto.saved_datasets
        ):
            if (
                existing_saved_dataset_proto.spec.name == saved_dataset_proto.spec.name
                and existing_saved_dataset_proto.spec.project == project
            ):
                existing_meta = existing_saved_dataset_proto.meta
                saved_dataset.created_timestamp = (
                    existing_meta.created_timestamp.ToDatetime()
                )
                # Reading the dataset filters on this range, so only keep the
                # stored one if the new dataset does not have its own. It does
                # when its data was overwritten.
                if saved_dataset.min_event_timestamp is None and existing_meta.HasField(
                    "min_event_timestamp"
                ):
                    saved_dataset.min_event_timestamp = (
                        existing_meta.min_event_timestamp.ToDatetime()
                    )
                if saved_dataset.max_event_timestamp is None and existing_meta.HasField(
                    "max_event_timestamp"
                ):
                    saved_dataset.max_event_timestamp = (
                        existing_meta.max_event_timestamp.ToDatetime()
                    )
                saved_dataset_proto = saved_dataset.to_proto()
                saved_dataset_proto.spec.project = project
                del self.cached_registry_proto.saved_datasets[idx]
                break

        self.cached_registry_proto.saved_datasets.append(saved_dataset_proto)
        if commit:
            self.commit()

    def get_saved_dataset(
        self, name: str, project: str, allow_cache: bool = False
    ) -> SavedDataset:
        registry_proto = self._get_registry_proto(
            project=project, allow_cache=allow_cache
        )
        return proto_registry_utils.get_saved_dataset(registry_proto, name, project)

    def list_saved_datasets(
        self,
        project: str,
        allow_cache: bool = False,
        tags: Optional[dict[str, str]] = None,
        namespace: Optional[str] = None,
        collection: Optional[str] = None,
        asset_type: Optional[str] = None,
        format: Optional[str] = None,
    ) -> List[SavedDataset]:
        registry_proto = self._get_registry_proto(
            project=project, allow_cache=allow_cache
        )
        return proto_registry_utils.list_saved_datasets(
            registry_proto,
            project,
            tags,
            namespace=namespace,
            collection=collection,
            asset_type=asset_type,
            format=format,
        )

    @_synchronized_mutation
    def delete_saved_dataset(self, name: str, project: str, commit: bool = True):
        self._prepare_registry_for_changes(project)
        assert self.cached_registry_proto

        for idx, existing_saved_dataset_proto in enumerate(
            self.cached_registry_proto.saved_datasets
        ):
            if (
                existing_saved_dataset_proto.spec.name == name
                and existing_saved_dataset_proto.spec.project == project
            ):
                del self.cached_registry_proto.saved_datasets[idx]
                if commit:
                    self.commit()
                return
        raise SavedDatasetNotFound(name, project=project)

    @_synchronized_mutation
    def apply_validation_reference(
        self,
        validation_reference: ValidationReference,
        project: str,
        commit: bool = True,
    ):
        validation_reference_proto = validation_reference.to_proto()
        validation_reference_proto.project = project

        registry_proto = self._prepare_registry_for_changes(project)
        for idx, existing_validation_reference in enumerate(
            registry_proto.validation_references
        ):
            if (
                existing_validation_reference.name == validation_reference_proto.name
                and existing_validation_reference.project == project
            ):
                del registry_proto.validation_references[idx]
                break

        registry_proto.validation_references.append(validation_reference_proto)
        if commit:
            self.commit()

    def get_validation_reference(
        self, name: str, project: str, allow_cache: bool = False
    ) -> ValidationReference:
        registry_proto = self._get_registry_proto(
            project=project, allow_cache=allow_cache
        )
        return proto_registry_utils.get_validation_reference(
            registry_proto, name, project
        )

    def list_validation_references(
        self,
        project: str,
        allow_cache: bool = False,
        tags: Optional[dict[str, str]] = None,
    ) -> List[ValidationReference]:
        registry_proto = self._get_registry_proto(
            project=project, allow_cache=allow_cache
        )
        return proto_registry_utils.list_validation_references(
            registry_proto, project, tags
        )

    @_synchronized_mutation
    def delete_validation_reference(self, name: str, project: str, commit: bool = True):
        self._prepare_registry_for_changes(project)
        assert self.cached_registry_proto
        for idx, existing_validation_reference in enumerate(
            self.cached_registry_proto.validation_references
        ):
            if (
                existing_validation_reference.name == name
                and existing_validation_reference.project == project
            ):
                del self.cached_registry_proto.validation_references[idx]
                if commit:
                    self.commit()
                return
        raise ValidationReferenceNotFound(name, project=project)

    def list_project_metadata(
        self, project: str, allow_cache: bool = False
    ) -> List[ProjectMetadata]:
        registry_proto = self._get_registry_proto(
            project=project, allow_cache=allow_cache
        )
        return proto_registry_utils.list_project_metadata(registry_proto, project)

    @_synchronized_mutation
    def commit(self):
        """Commits the state of the registry cache to the remote registry store."""
        if self.cached_registry_proto:
            self._registry_store.update_registry_proto(self.cached_registry_proto)
            if self._file_path is not None and self._file_path.exists():
                try:
                    self._file_mtime = self._file_path.stat().st_mtime
                except (OSError, FileNotFoundError):
                    pass

    def refresh(self, project: Optional[str] = None):
        """Refreshes the state of the registry cache by fetching the registry state from the remote registry store."""
        self._get_registry_proto(project=project, allow_cache=False)

    def is_cache_valid(self) -> bool:
        if self.cached_registry_proto_created is None:
            return False
        if (
            self.cached_registry_proto_ttl.total_seconds() > 0
            and _utc_now()
            > self.cached_registry_proto_created + self.cached_registry_proto_ttl
        ):
            return False
        return True

    def teardown(self):
        """Tears down (removes) the registry."""
        self._registry_store.teardown()

    def proto(self) -> RegistryProto:
        return self.cached_registry_proto or RegistryProto()

    def _prepare_registry_for_changes(self, project_name: str):
        """Prepares the Registry for changes by refreshing the cache if necessary."""

        assert self.cached_registry_proto is not None

        try:
            # Check if the project exists in the registry cache
            self.get_project(name=project_name, allow_cache=True)
            return self.cached_registry_proto
        except ProjectObjectNotFoundException:
            # If the project does not exist in cache, refresh cache from store
            registry_proto = self._registry_store.get_registry_proto()
            self.cached_registry_proto = registry_proto
            self.cached_registry_proto_created = _utc_now()

        try:
            # Check if the project exists in the registry cache after refresh from store
            self.get_project(name=project_name)
        except ProjectObjectNotFoundException:
            # If the project still does not exist, create it
            project_proto = Project(name=project_name).to_proto()
            self.cached_registry_proto.projects.append(project_proto)
            if not self.purge_feast_metadata:
                project_metadata_proto = ProjectMetadata(
                    project_name=project_name
                ).to_proto()
                self.cached_registry_proto.project_metadata.append(
                    project_metadata_proto
                )
            self.commit()
        return self.cached_registry_proto

    def _get_registry_proto(
        self, project: Optional[str], allow_cache: bool = False
    ) -> RegistryProto:
        """Returns the cached or remote registry state

        Args:
            project: Name of the Feast project (optional)
            allow_cache: Whether to allow the use of the registry cache when fetching the RegistryProto

        Returns: Returns a RegistryProto object which represents the state of the registry
        """
        # Serve a valid cache without taking _refresh_lock, so that cached reads
        # do not wait for a refresh stuck on a slow registry download
        if allow_cache and self.is_cache_valid() and not self._registry_file_changed():
            return self.cached_registry_proto

        with self._refresh_lock:
            # For file-based registries in sync mode, check file modification time
            # to detect changes immediately, not just based on TTL
            file_modified = False
            if (
                allow_cache
                and self.cache_mode == "sync"
                and self._file_path is not None
                and self._file_path.exists()
            ):
                try:
                    current_mtime = self._file_path.stat().st_mtime
                    if self._file_mtime is None or current_mtime > self._file_mtime:
                        file_modified = True
                except (OSError, FileNotFoundError):
                    file_modified = True

            expired = (self.cached_registry_proto_created is None) or (
                self.cached_registry_proto_ttl.total_seconds()
                > 0  # 0 ttl means infinity
                and (
                    _utc_now()
                    > (
                        self.cached_registry_proto_created
                        + self.cached_registry_proto_ttl
                    )
                )
            )

            # Refresh if expired or file was modified (for sync mode with file registry)
            if allow_cache and not expired and not file_modified:
                return self.cached_registry_proto

            if file_modified:
                logger.info("Registry file modified, so refreshing")
            else:
                logger.info("Registry cache expired, so refreshing")

            registry_proto = self._registry_store.get_registry_proto()
            self.cached_registry_proto = registry_proto
            self.cached_registry_proto_created = _utc_now()

            if self._file_path is not None and self._file_path.exists():
                try:
                    self._file_mtime = self._file_path.stat().st_mtime
                except (OSError, FileNotFoundError):
                    pass

            return registry_proto

    def _registry_file_changed(self) -> bool:
        """Checks the sync-mode registry file mtime without updating _file_mtime."""
        if self.cache_mode != "sync" or self._file_path is None:
            return False
        try:
            current_mtime = self._file_path.stat().st_mtime
        except OSError:
            return True
        return self._file_mtime is None or current_mtime > self._file_mtime

    def _check_conflicting_feature_view_names(
        self, feature_view: BaseFeatureView, project: str
    ):
        name_to_fv_protos = self._existing_feature_view_names_to_fvs(project)
        if feature_view.name in name_to_fv_protos:
            if not isinstance(
                name_to_fv_protos.get(feature_view.name), feature_view.proto_class
            ):
                raise ConflictingFeatureViewNames(feature_view.name)

    def _existing_feature_view_names_to_fvs(self, project: str) -> Dict[str, Message]:
        assert self.cached_registry_proto
        odfvs = {
            fv.spec.name: fv
            for fv in self.cached_registry_proto.on_demand_feature_views
            if fv.spec.project == project
        }
        fvs = {
            fv.spec.name: fv
            for fv in self.cached_registry_proto.feature_views
            if fv.spec.project == project
        }
        sfv = {
            fv.spec.name: fv
            for fv in self.cached_registry_proto.stream_feature_views
            if fv.spec.project == project
        }
        lvs = {
            lv.spec.name: lv
            for lv in self.cached_registry_proto.label_views
            if lv.spec.project == project
        }
        return {**odfvs, **fvs, **sfv, **lvs}

    def get_permission(
        self, name: str, project: str, allow_cache: bool = False
    ) -> Permission:
        registry_proto = self._get_registry_proto(
            project=project, allow_cache=allow_cache
        )
        return proto_registry_utils.get_permission(registry_proto, name, project)

    def list_permissions(
        self,
        project: str,
        allow_cache: bool = False,
        tags: Optional[dict[str, str]] = None,
    ) -> List[Permission]:
        registry_proto = self._get_registry_proto(
            project=project, allow_cache=allow_cache
        )
        return proto_registry_utils.list_permissions(registry_proto, project, tags)

    @_synchronized_mutation
    def apply_permission(
        self, permission: Permission, project: str, commit: bool = True
    ):
        now = _utc_now()
        if not permission.created_timestamp:
            permission.created_timestamp = now
        permission.last_updated_timestamp = now

        registry = self._prepare_registry_for_changes(project)
        for idx, existing_permission_proto in enumerate(registry.permissions):
            if (
                existing_permission_proto.spec.name == permission.name
                and existing_permission_proto.spec.project == project
            ):
                permission.created_timestamp = (
                    existing_permission_proto.meta.created_timestamp.ToDatetime()
                )
                del registry.permissions[idx]

        permission_proto = permission.to_proto()
        permission_proto.spec.project = project
        self.cached_registry_proto.permissions.append(permission_proto)
        if commit:
            self.commit()

    @_synchronized_mutation
    def delete_permission(self, name: str, project: str, commit: bool = True):
        self._prepare_registry_for_changes(project)
        assert self.cached_registry_proto

        for idx, permission_proto in enumerate(self.cached_registry_proto.permissions):
            if (
                permission_proto.spec.name == name
                and permission_proto.spec.project == project
            ):
                del self.cached_registry_proto.permissions[idx]
                if commit:
                    self.commit()
                return
        raise PermissionNotFoundException(name, project)

    @_synchronized_mutation
    def apply_project(
        self,
        project: Project,
        commit: bool = True,
    ):
        registry = self.cached_registry_proto

        for idx, existing_project_proto in enumerate(registry.projects):
            if existing_project_proto.spec.name == project.name:
                project.created_timestamp = (
                    existing_project_proto.meta.created_timestamp.ToDatetime().replace(
                        tzinfo=timezone.utc
                    )
                )
                del registry.projects[idx]

        project_proto = project.to_proto()
        self.cached_registry_proto.projects.append(project_proto)
        if commit:
            self.commit()

    def get_project(
        self,
        name: str,
        allow_cache: bool = False,
    ) -> Project:
        registry_proto = self._get_registry_proto(project=name, allow_cache=allow_cache)
        return proto_registry_utils.get_project(registry_proto, name)

    def list_projects(
        self,
        allow_cache: bool = False,
        tags: Optional[dict[str, str]] = None,
    ) -> List[Project]:
        registry_proto = self._get_registry_proto(project=None, allow_cache=allow_cache)
        return proto_registry_utils.list_projects(
            registry_proto=registry_proto, tags=tags
        )

    @_synchronized_mutation
    def delete_project(
        self,
        name: str,
        commit: bool = True,
    ):
        assert self.cached_registry_proto

        for idx, project_proto in enumerate(self.cached_registry_proto.projects):
            if project_proto.spec.name == name:
                list_validation_references = self.list_validation_references(name)
                for validation_reference in list_validation_references:
                    self.delete_validation_reference(validation_reference.name, name)

                list_saved_datasets = self.list_saved_datasets(name)
                for saved_dataset in list_saved_datasets:
                    self.delete_saved_dataset(saved_dataset.name, name)

                list_feature_services = self.list_feature_services(name)
                for feature_service in list_feature_services:
                    self.delete_feature_service(feature_service.name, name)

                list_on_demand_feature_views = self.list_on_demand_feature_views(name)
                for on_demand_feature_view in list_on_demand_feature_views:
                    self.delete_feature_view(on_demand_feature_view.name, name)

                list_stream_feature_views = self.list_stream_feature_views(name)
                for stream_feature_view in list_stream_feature_views:
                    self.delete_feature_view(stream_feature_view.name, name)

                list_feature_views = self.list_feature_views(name)
                for feature_view in list_feature_views:
                    self.delete_feature_view(feature_view.name, name)

                for lv in self.list_label_views(name):
                    self.delete_label_view(lv.name, name)

                list_data_sources = self.list_data_sources(name)
                for data_source in list_data_sources:
                    self.delete_data_source(data_source.name, name)

                list_entities = self.list_entities(name)
                for entity in list_entities:
                    self.delete_entity(entity.name, name)
                list_permissions = self.list_permissions(name)
                for permission in list_permissions:
                    self.delete_permission(permission.name, name)
                del self.cached_registry_proto.projects[idx]
                if commit:
                    self.commit()
                return
        raise ProjectNotFoundException(name)
