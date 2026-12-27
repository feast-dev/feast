import atexit
import logging
import threading
import warnings
from abc import abstractmethod
from datetime import datetime, timedelta
from threading import Lock
from typing import Any, Dict, List, Optional

from feast.base_feature_view import BaseFeatureView
from feast.data_source import DataSource
from feast.entity import Entity
from feast.feature_service import FeatureService
from feast.feature_view import FeatureView
from feast.infra.infra_object import Infra
from feast.infra.registry import proto_registry_utils
from feast.infra.registry.base_registry import BaseRegistry
from feast.labeling.label_view import LabelView
from feast.on_demand_feature_view import OnDemandFeatureView
from feast.permissions.permission import Permission
from feast.project import Project
from feast.project_metadata import ProjectMetadata
from feast.protos.feast.core.Registry_pb2 import Registry as RegistryProto
from feast.saved_dataset import SavedDataset, ValidationReference
from feast.stream_feature_view import StreamFeatureView
from feast.utils import _utc_now, to_naive_utc

logger = logging.getLogger(__name__)


class CachingRegistry(BaseRegistry):
    def __init__(self, project: str, cache_ttl_seconds: int, cache_mode: str):
        self.cache_mode = cache_mode
        self.cached_registry_proto = RegistryProto()
        self._refresh_lock = Lock()
        self._timer_lock = Lock()
        self._shutdown = False
        self.cached_registry_proto_ttl = timedelta(
            seconds=cache_ttl_seconds if cache_ttl_seconds is not None else 0
        )
        self.cached_registry_proto_created: Optional[datetime] = None
        if cache_mode == "none":
            # Every read goes to the backend, so skip the initial full load.
            return
        self.cached_registry_proto = self.proto()
        self.cached_registry_proto_created = _utc_now()
        if cache_mode == "thread":
            self._start_thread_async_refresh(cache_ttl_seconds)
            atexit.register(self._exit_handler)

    def _use_cache(self, allow_cache: bool) -> bool:
        """Whether a read should be served from the in-memory registry cache.

        With ``cache_mode="none"`` the cache is never populated, so reads
        always query the backend, even when ``allow_cache=True``.
        """
        return allow_cache and self.cache_mode != "none"

    @abstractmethod
    def _get_data_source(self, name: str, project: str) -> DataSource:
        pass

    def get_data_source(
        self, name: str, project: str, allow_cache: bool = False
    ) -> DataSource:
        if self._use_cache(allow_cache):
            self._refresh_cached_registry_if_necessary()
            return proto_registry_utils.get_data_source(
                self.cached_registry_proto, name, project
            )
        return self._get_data_source(name, project)

    @abstractmethod
    def _list_data_sources(
        self, project: str, tags: Optional[dict[str, str]]
    ) -> List[DataSource]:
        pass

    def list_data_sources(
        self,
        project: str,
        allow_cache: bool = False,
        tags: Optional[dict[str, str]] = None,
    ) -> List[DataSource]:
        if self._use_cache(allow_cache):
            self._refresh_cached_registry_if_necessary()
            return proto_registry_utils.list_data_sources(
                self.cached_registry_proto, project, tags
            )
        return self._list_data_sources(project, tags)

    @abstractmethod
    def _get_entity(self, name: str, project: str) -> Entity:
        pass

    def get_entity(self, name: str, project: str, allow_cache: bool = False) -> Entity:
        if self._use_cache(allow_cache):
            self._refresh_cached_registry_if_necessary()
            return proto_registry_utils.get_entity(
                self.cached_registry_proto, name, project
            )
        return self._get_entity(name, project)

    @abstractmethod
    def _list_entities(
        self, project: str, tags: Optional[dict[str, str]]
    ) -> List[Entity]:
        pass

    def list_entities(
        self,
        project: str,
        allow_cache: bool = False,
        tags: Optional[dict[str, str]] = None,
    ) -> List[Entity]:
        if self._use_cache(allow_cache):
            self._refresh_cached_registry_if_necessary()
            return proto_registry_utils.list_entities(
                self.cached_registry_proto, project, tags
            )
        return self._list_entities(project, tags)

    @abstractmethod
    def _get_any_feature_view(self, name: str, project: str) -> BaseFeatureView:
        pass

    def get_any_feature_view(
        self, name: str, project: str, allow_cache: bool = False
    ) -> BaseFeatureView:
        if self._use_cache(allow_cache):
            self._refresh_cached_registry_if_necessary()
            return proto_registry_utils.get_any_feature_view(
                self.cached_registry_proto, name, project
            )
        return self._get_any_feature_view(name, project)

    @abstractmethod
    def _list_all_feature_views(
        self,
        project: str,
        tags: Optional[dict[str, str]],
        updated_since: Optional[datetime] = None,
        **kwargs: Any,
    ) -> List[BaseFeatureView]:
        pass

    def list_all_feature_views(
        self,
        project: str,
        allow_cache: bool = False,
        tags: Optional[dict[str, str]] = None,
        skip_udf: bool = False,
        updated_since: Optional[datetime] = None,
    ) -> List[BaseFeatureView]:
        if self._use_cache(allow_cache):
            self._refresh_cached_registry_if_necessary()
            feature_views = proto_registry_utils.list_all_feature_views(
                self.cached_registry_proto, project, tags, skip_udf=skip_udf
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
        else:
            feature_views = self._list_all_feature_views(
                project, tags, updated_since=updated_since, skip_udf=skip_udf
            )
        return feature_views

    @abstractmethod
    def _get_feature_view(self, name: str, project: str) -> FeatureView:
        pass

    def get_feature_view(
        self, name: str, project: str, allow_cache: bool = False
    ) -> FeatureView:
        if self._use_cache(allow_cache):
            self._refresh_cached_registry_if_necessary()
            return proto_registry_utils.get_feature_view(
                self.cached_registry_proto, name, project
            )
        return self._get_feature_view(name, project)

    @abstractmethod
    def _list_feature_views(
        self, project: str, tags: Optional[dict[str, str]], **kwargs: Any
    ) -> List[FeatureView]:
        pass

    def list_feature_views(
        self,
        project: str,
        allow_cache: bool = False,
        tags: Optional[dict[str, str]] = None,
        skip_udf: bool = False,
    ) -> List[FeatureView]:
        if self._use_cache(allow_cache):
            self._refresh_cached_registry_if_necessary()
            return proto_registry_utils.list_feature_views(
                self.cached_registry_proto, project, tags, skip_udf=skip_udf
            )
        return self._list_feature_views(project, tags, skip_udf=skip_udf)

    @abstractmethod
    def _get_on_demand_feature_view(
        self, name: str, project: str
    ) -> OnDemandFeatureView:
        pass

    def get_on_demand_feature_view(
        self, name: str, project: str, allow_cache: bool = False
    ) -> OnDemandFeatureView:
        if self._use_cache(allow_cache):
            self._refresh_cached_registry_if_necessary()
            return proto_registry_utils.get_on_demand_feature_view(
                self.cached_registry_proto, name, project
            )
        return self._get_on_demand_feature_view(name, project)

    @abstractmethod
    def _list_on_demand_feature_views(
        self, project: str, tags: Optional[dict[str, str]], **kwargs: Any
    ) -> List[OnDemandFeatureView]:
        pass

    def list_on_demand_feature_views(
        self,
        project: str,
        allow_cache: bool = False,
        tags: Optional[dict[str, str]] = None,
        skip_udf: bool = False,
    ) -> List[OnDemandFeatureView]:
        if self._use_cache(allow_cache):
            self._refresh_cached_registry_if_necessary()
            return proto_registry_utils.list_on_demand_feature_views(
                self.cached_registry_proto, project, tags, skip_udf=skip_udf
            )
        return self._list_on_demand_feature_views(project, tags, skip_udf=skip_udf)

    @abstractmethod
    def _get_stream_feature_view(self, name: str, project: str) -> StreamFeatureView:
        pass

    def get_stream_feature_view(
        self, name: str, project: str, allow_cache: bool = False
    ) -> StreamFeatureView:
        if self._use_cache(allow_cache):
            self._refresh_cached_registry_if_necessary()
            return proto_registry_utils.get_stream_feature_view(
                self.cached_registry_proto, name, project
            )
        return self._get_stream_feature_view(name, project)

    @abstractmethod
    def _list_stream_feature_views(
        self, project: str, tags: Optional[dict[str, str]], **kwargs: Any
    ) -> List[StreamFeatureView]:
        pass

    def list_stream_feature_views(
        self,
        project: str,
        allow_cache: bool = False,
        tags: Optional[dict[str, str]] = None,
        skip_udf: bool = False,
    ) -> List[StreamFeatureView]:
        if self._use_cache(allow_cache):
            self._refresh_cached_registry_if_necessary()
            return proto_registry_utils.list_stream_feature_views(
                self.cached_registry_proto, project, tags, skip_udf=skip_udf
            )
        return self._list_stream_feature_views(project, tags, skip_udf=skip_udf)

    @abstractmethod
    def _get_label_view(self, name: str, project: str) -> LabelView:
        pass

    def get_label_view(
        self, name: str, project: str, allow_cache: bool = False
    ) -> LabelView:
        if self._use_cache(allow_cache):
            self._refresh_cached_registry_if_necessary()
            return proto_registry_utils.get_label_view(
                self.cached_registry_proto, name, project
            )
        return self._get_label_view(name, project)

    @abstractmethod
    def _list_label_views(
        self, project: str, tags: Optional[dict[str, str]], **kwargs: Any
    ) -> List[LabelView]:
        pass

    def list_label_views(
        self,
        project: str,
        allow_cache: bool = False,
        tags: Optional[dict[str, str]] = None,
    ) -> List[LabelView]:
        if self._use_cache(allow_cache):
            self._refresh_cached_registry_if_necessary()
            return proto_registry_utils.list_label_views(
                self.cached_registry_proto, project, tags
            )
        return self._list_label_views(project, tags)

    @abstractmethod
    def _get_feature_service(self, name: str, project: str) -> FeatureService:
        pass

    def get_feature_service(
        self, name: str, project: str, allow_cache: bool = False
    ) -> FeatureService:
        if self._use_cache(allow_cache):
            self._refresh_cached_registry_if_necessary()
            return proto_registry_utils.get_feature_service(
                self.cached_registry_proto, name, project
            )
        return self._get_feature_service(name, project)

    @abstractmethod
    def _list_feature_services(
        self, project: str, tags: Optional[dict[str, str]]
    ) -> List[FeatureService]:
        pass

    def list_feature_services(
        self,
        project: str,
        allow_cache: bool = False,
        tags: Optional[dict[str, str]] = None,
    ) -> List[FeatureService]:
        if self._use_cache(allow_cache):
            self._refresh_cached_registry_if_necessary()
            return proto_registry_utils.list_feature_services(
                self.cached_registry_proto, project, tags
            )
        return self._list_feature_services(project, tags)

    @abstractmethod
    def _get_saved_dataset(self, name: str, project: str) -> SavedDataset:
        pass

    def get_saved_dataset(
        self, name: str, project: str, allow_cache: bool = False
    ) -> SavedDataset:
        if self._use_cache(allow_cache):
            self._refresh_cached_registry_if_necessary()
            return proto_registry_utils.get_saved_dataset(
                self.cached_registry_proto, name, project
            )
        return self._get_saved_dataset(name, project)

    @abstractmethod
    def _list_saved_datasets(
        self,
        project: str,
        tags: Optional[dict[str, str]] = None,
        namespace: Optional[str] = None,
        collection: Optional[str] = None,
        asset_type: Optional[str] = None,
        format: Optional[str] = None,
    ) -> List[SavedDataset]:
        pass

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
        if self._use_cache(allow_cache):
            self._refresh_cached_registry_if_necessary()
            return proto_registry_utils.list_saved_datasets(
                self.cached_registry_proto,
                project,
                tags,
                namespace=namespace,
                collection=collection,
                asset_type=asset_type,
                format=format,
            )
        return self._list_saved_datasets(
            project,
            tags,
            namespace=namespace,
            collection=collection,
            asset_type=asset_type,
            format=format,
        )

    @abstractmethod
    def _get_validation_reference(self, name: str, project: str) -> ValidationReference:
        pass

    def get_validation_reference(
        self, name: str, project: str, allow_cache: bool = False
    ) -> ValidationReference:
        if self._use_cache(allow_cache):
            self._refresh_cached_registry_if_necessary()
            return proto_registry_utils.get_validation_reference(
                self.cached_registry_proto, name, project
            )
        return self._get_validation_reference(name, project)

    @abstractmethod
    def _list_validation_references(
        self, project: str, tags: Optional[dict[str, str]] = None
    ) -> List[ValidationReference]:
        pass

    def list_validation_references(
        self,
        project: str,
        allow_cache: bool = False,
        tags: Optional[dict[str, str]] = None,
    ) -> List[ValidationReference]:
        if self._use_cache(allow_cache):
            self._refresh_cached_registry_if_necessary()
            return proto_registry_utils.list_validation_references(
                self.cached_registry_proto, project, tags
            )
        return self._list_validation_references(project, tags)

    @abstractmethod
    def _list_project_metadata(self, project: str) -> List[ProjectMetadata]:
        pass

    def list_project_metadata(
        self, project: str, allow_cache: bool = False
    ) -> List[ProjectMetadata]:
        warnings.warn(
            "list_project_metadata is deprecated and will be removed in a future version. Use list_projects() and get_project() methods instead.",
            DeprecationWarning,
        )
        if self._use_cache(allow_cache):
            self._refresh_cached_registry_if_necessary()
            return proto_registry_utils.list_project_metadata(
                self.cached_registry_proto, project
            )
        return self._list_project_metadata(project)

    @abstractmethod
    def _get_infra(self, project: str) -> Infra:
        pass

    def get_infra(self, project: str, allow_cache: bool = False) -> Infra:
        return self._get_infra(project)

    @abstractmethod
    def _get_permission(self, name: str, project: str) -> Permission:
        pass

    def get_permission(
        self, name: str, project: str, allow_cache: bool = False
    ) -> Permission:
        if self._use_cache(allow_cache):
            self._refresh_cached_registry_if_necessary()
            return proto_registry_utils.get_permission(
                self.cached_registry_proto, name, project
            )
        return self._get_permission(name, project)

    @abstractmethod
    def _list_permissions(
        self, project: str, tags: Optional[dict[str, str]]
    ) -> List[Permission]:
        pass

    def list_permissions(
        self,
        project: str,
        allow_cache: bool = False,
        tags: Optional[dict[str, str]] = None,
    ) -> List[Permission]:
        if self._use_cache(allow_cache):
            self._refresh_cached_registry_if_necessary()
            return proto_registry_utils.list_permissions(
                self.cached_registry_proto, project, tags
            )
        return self._list_permissions(project, tags)

    @abstractmethod
    def _get_project(self, name: str) -> Project:
        pass

    def get_project(
        self,
        name: str,
        allow_cache: bool = False,
    ) -> Project:
        if self._use_cache(allow_cache):
            self._refresh_cached_registry_if_necessary()
            return proto_registry_utils.get_project(self.cached_registry_proto, name)
        return self._get_project(name)

    @abstractmethod
    def _list_projects(self, tags: Optional[dict[str, str]]) -> List[Project]:
        pass

    def list_projects(
        self,
        allow_cache: bool = False,
        tags: Optional[dict[str, str]] = None,
    ) -> List[Project]:
        if self._use_cache(allow_cache):
            self._refresh_cached_registry_if_necessary()
            return proto_registry_utils.list_projects(self.cached_registry_proto, tags)
        return self._list_projects(tags)

    def list_feature_view_versions(
        self, name: str, project: str
    ) -> List[Dict[str, Any]]:
        raise NotImplementedError(
            "list_feature_view_versions is not implemented for this registry"
        )

    def refresh(self, project: Optional[str] = None):
        if self.cache_mode == "none":
            return
        try:
            self.cached_registry_proto = self.proto()
            self.cached_registry_proto_created = _utc_now()
        except Exception as e:
            logger.debug(f"Error while refreshing registry: {e}", exc_info=True)

    def is_cache_valid(self) -> bool:
        if (
            self.cached_registry_proto is None
            or self.cached_registry_proto == RegistryProto()
        ):
            return False
        if (
            not hasattr(self, "cached_registry_proto_created")
            or self.cached_registry_proto_created is None
        ):
            return False
        if self.cached_registry_proto_ttl.total_seconds() > 0 and _utc_now() > (
            self.cached_registry_proto_created + self.cached_registry_proto_ttl
        ):
            return False
        return True

    def _refresh_cached_registry_if_necessary(self):
        if self.cache_mode == "sync":
            if not self.is_cache_valid():
                if not self._refresh_lock.acquire(blocking=False):
                    logger.debug(
                        "Skipping refresh if lock is already held by another thread"
                    )
                    return
                try:
                    logger.info(
                        f"Registry cache expired(ttl: {self.cached_registry_proto_ttl.total_seconds()} seconds), so refreshing"
                    )
                    self.refresh()
                except Exception as e:
                    logger.debug(
                        f"Error in _refresh_cached_registry_if_necessary: {e}",
                        exc_info=True,
                    )
                finally:
                    self._refresh_lock.release()

    def _start_thread_async_refresh(self, cache_ttl_seconds):
        self.refresh()
        if cache_ttl_seconds <= 0:
            return

        with self._timer_lock:
            if self._shutdown:
                return

            self.registry_refresh_thread = threading.Timer(
                cache_ttl_seconds,
                self._start_thread_async_refresh,
                [cache_ttl_seconds],
            )
            self.registry_refresh_thread.daemon = True
            self.registry_refresh_thread.start()

    def _exit_handler(self):
        with self._timer_lock:
            self._shutdown = True
            if hasattr(self, "registry_refresh_thread"):
                self.registry_refresh_thread.cancel()