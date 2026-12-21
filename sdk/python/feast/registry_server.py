import logging
from concurrent import futures
from datetime import datetime, timezone
from typing import Any, Callable, Iterable, List, Optional, Tuple, Union, cast

import grpc
from google.protobuf.empty_pb2 import Empty
from grpc_health.v1 import health, health_pb2, health_pb2_grpc
from grpc_reflection.v1alpha import reflection

from feast import FeatureService, FeatureStore
from feast.base_feature_view import BaseFeatureView
from feast.data_source import DataSource
from feast.entity import Entity
from feast.errors import FeastObjectNotFoundException, FeastPermissionError
from feast.feast_object import FeastObject
from feast.feature_view import FeatureView
from feast.grpc_error_interceptor import ErrorInterceptor
from feast.infra.infra_object import Infra
from feast.infra.registry.base_registry import BaseRegistry
from feast.infra.registry.registry import Registry
from feast.on_demand_feature_view import OnDemandFeatureView
from feast.permissions.action import AuthzedAction
from feast.permissions.permission import Permission
from feast.permissions.security_manager import (
    assert_permissions,
    assert_permissions_to_update,
    get_security_manager,
    is_auth_necessary,
    permitted_resources,
)
from feast.permissions.server.grpc import AuthInterceptor
from feast.permissions.server.utils import (
    AuthManagerType,
    ServerType,
    init_auth_manager,
    init_security_manager,
    str_to_auth_manager_type,
)
from feast.project import Project
from feast.protos.feast.core.Registry_pb2 import Registry as RegistryProto
from feast.protos.feast.registry import RegistryServer_pb2, RegistryServer_pb2_grpc
from feast.protos.feast.registry.RegistryServer_pb2 import Feature, ListFeaturesResponse
from feast.saved_dataset import SavedDataset, ValidationReference
from feast.stream_feature_view import StreamFeatureView

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)


def apply_pagination_and_sorting(
    objects: List[Any],
    pagination: Optional[RegistryServer_pb2.PaginationParams] = None,
    sorting: Optional[RegistryServer_pb2.SortingParams] = None,
) -> tuple[List[Any], RegistryServer_pb2.PaginationMetadata]:
    """
    Apply sorting and pagination to a list of objects at the gRPC layer.

    Args:
        objects: List of objects to paginate and sort
        pagination: Pagination parameters (page, limit)
        sorting: Sorting parameters (sort_by, sort_order)

    Returns:
        Tuple of (paginated and sorted objects, pagination metadata)
    """
    if not objects:
        empty_metadata = RegistryServer_pb2.PaginationMetadata(
            page=0,
            limit=0,
            total_count=0,
            total_pages=0,
            has_next=False,
            has_previous=False,
        )
        return objects, empty_metadata

    if sorting and sorting.sort_by and sorting.sort_by.strip():
        objects = apply_sorting(objects, sorting.sort_by, sorting.sort_order)

    total_count = len(objects)

    # Apply pagination if requested
    if pagination and pagination.page > 0 and pagination.limit > 0:
        start_idx = (pagination.page - 1) * pagination.limit
        end_idx = start_idx + pagination.limit
        paginated_objects = objects[start_idx:end_idx]

        total_pages = (total_count + pagination.limit - 1) // pagination.limit
        has_next = pagination.page < total_pages
        has_previous = pagination.page > 1

        pagination_metadata = RegistryServer_pb2.PaginationMetadata(
            page=pagination.page,
            limit=pagination.limit,
            total_count=total_count,
            total_pages=total_pages,
            has_next=has_next,
            has_previous=has_previous,
        )
        return paginated_objects, pagination_metadata
    else:
        # No pagination requested - return all objects
        pagination_metadata = RegistryServer_pb2.PaginationMetadata(
            page=0,
            limit=0,
            total_count=total_count,
            total_pages=1,
            has_next=False,
            has_previous=False,
        )
        return objects, pagination_metadata


def apply_sorting(objects: List[Any], sort_by: str, sort_order: str) -> List[Any]:
    """Apply sorting to a list of objects using dot notation for nested attributes."""

    def get_nested_attr(obj, attr_path: str):
        """Get nested attribute using dot notation."""
        attrs = attr_path.split(".")
        current = obj
        for attr in attrs:
            if hasattr(current, attr):
                current = getattr(current, attr)
            elif isinstance(current, dict) and attr in current:
                current = current[attr]
            else:
                return None
        return current

    def sort_key(obj):
        value = get_nested_attr(obj, sort_by)
        if value is None:
            return ("", 0, None)

        if isinstance(value, str):
            return (value.lower(), 1, None)
        elif isinstance(value, (int, float)):
            return ("", 1, value)
        else:
            return (str(value).lower(), 1, None)

    reverse = sort_order.lower() == "desc"

    try:
        return sorted(objects, key=sort_key, reverse=reverse)
    except Exception as e:
        logger.warning(f"Failed to sort objects by '{sort_by}': {e}")
        return objects


def _build_any_feature_view_proto(feature_view: BaseFeatureView):
    from feast.labeling.label_view import LabelView

    if isinstance(feature_view, StreamFeatureView):
        arg_name = "stream_feature_view"
        feature_view_proto = feature_view.to_proto()
    elif isinstance(feature_view, FeatureView):
        arg_name = "feature_view"
        feature_view_proto = feature_view.to_proto()
    elif isinstance(feature_view, OnDemandFeatureView):
        arg_name = "on_demand_feature_view"
        feature_view_proto = feature_view.to_proto()
    elif isinstance(feature_view, LabelView):
        arg_name = "label_view"
        feature_view_proto = feature_view.to_proto()
    else:
        raise ValueError(f"Unexpected feature view type: {type(feature_view)}")

    return RegistryServer_pb2.AnyFeatureView(
        feature_view=feature_view_proto if arg_name == "feature_view" else None,
        stream_feature_view=feature_view_proto
        if arg_name == "stream_feature_view"
        else None,
        on_demand_feature_view=feature_view_proto
        if arg_name == "on_demand_feature_view"
        else None,
        label_view=feature_view_proto if arg_name == "label_view" else None,
    )


class RegistryServer(RegistryServer_pb2_grpc.RegistryServerServicer):
    def __init__(self, registry: BaseRegistry, store=None) -> None:
        super().__init__()
        self.proxied_registry = registry
        self.store = store

    def _resolve_commit(self, commit: bool) -> bool:
        # File/blob Registry queues commit=False mutations in cached_registry_proto,
        # which any allow_cache=False read (e.g. Delete* handlers or concurrent RPCs)
        # overwrites from backing storage. Persist each mutation eagerly for Registry
        # while preserving caller semantics for SQL/Snowflake registries.
        if isinstance(self.proxied_registry, Registry):
            return True
        return commit

    _JOB_NAME_TEMPLATES: dict = {
        "featureView": ["feast_apply_feature_view_{name}"],
        "featureService": [
            "feature_service_{name}",
            "feast_apply_feature_service_{name}",
        ],
        "savedDataset": ["saved_dataset_{name}"],
        "onDemandFeatureView": ["feast_apply_odfv_{name}"],
    }

    @property
    def _openlineage_enabled(self) -> bool:
        """Fast cached check: is OpenLineage configured and enabled?

        Evaluated once per RegistryServer lifetime so Apply/Delete handlers
        pay zero cost when OL is disabled.
        """
        cached = getattr(self, "_ol_enabled_cache", None)
        if cached is not None:
            return cached
        enabled = False
        try:
            if self.store:
                ol_cfg = getattr(self.store.config, "openlineage", None)
                if ol_cfg is not None and getattr(ol_cfg, "enabled", False):
                    enabled = True
        except Exception:
            pass
        self._ol_enabled_cache = enabled
        return enabled

    def _emit_openlineage_for_objects(self, objects: list, project: str):
        """Emit OpenLineage events for objects modified via API/gRPC.

        Skips entirely when OL is disabled — no imports, no emitter access.
        All errors are caught so registry operations never fail due to OL.
        """
        if not self._openlineage_enabled or not objects:
            return
        try:
            emitter = self.store.openlineage_emitter
            if emitter is not None:
                emitter.emit_apply(objects, project)
        except Exception as e:
            logger.warning(f"Failed to emit OpenLineage events for API apply: {e}")

    def _delete_openlineage_for_object(self, name: str, project: str, object_type: str):
        """Remove OpenLineage data for a deleted Feast object.

        Skips entirely when OL consumer is not active.
        All errors are caught so registry deletes never fail due to OL.
        """
        if not self._openlineage_enabled:
            return
        try:
            import feast.api.registry.rest as rest_module

            ol_store = getattr(rest_module, "_ol_store_instance", None)
            if ol_store is None:
                return

            ol_config = getattr(rest_module, "_ol_config", None)
            namespace = (
                ol_config.namespace if ol_config and ol_config.namespace else project
            )

            ol_store.delete_dataset(namespace, name)

            for tpl in self._JOB_NAME_TEMPLATES.get(object_type, []):
                ol_store.delete_job(namespace, tpl.format(name=name))

        except Exception as e:
            logger.warning(
                f"Failed to delete OpenLineage data for {object_type}/{name}: {e}"
            )

    def Proto(self, request: Empty, context) -> RegistryProto:
        """Build a RegistryProto from individually RBAC-filtered list calls.

        The ``RegistryServer.Proto`` RPC must honor the same permission checks as the
        other RPCs rather than returning ``proxied_registry.proto()`` directly, which
        would bypass RBAC and expose every object (entities, feature views, data
        sources, permissions, projects, etc.) regardless of authorization.

        Each object type is filtered with ``permitted_resources(..., DESCRIBE)``: under
        ``NoAuthConfig`` this is a no-op (the full registry is returned, so remote
        registries keep working), while with auth enabled the caller only sees the
        objects they are permitted to ``DESCRIBE``.
        """

        def describable(resources: list) -> list:
            try:
                return permitted_resources(
                    resources=cast(list[FeastObject], resources),
                    actions=AuthzedAction.DESCRIBE,
                )
            except FeastPermissionError:
                # Unscoped permissions can raise while filtering instead of
                # returning an empty list. Treat that denial as no visible objects.
                return []

        def with_project(proto, project_name: str):
            # Python objects never set spec.project; fill it on the fresh proto only.
            if not proto.spec.project:
                proto.spec.project = project_name
            return proto

        registry_proto = RegistryProto()
        sm = get_security_manager()

        for project in self.proxied_registry.list_projects():
            project_name = project.name
            # Proto spans projects, so each project needs its own permission context.
            project_token = (
                sm.set_current_project(project_name) if sm is not None else None
            )
            try:
                if not describable([project]):
                    continue
                registry_proto.projects.append(project.to_proto())

                for entity in describable(
                    self.proxied_registry.list_entities(project=project_name)
                ):
                    registry_proto.entities.append(
                        with_project(entity.to_proto(), project_name)
                    )

                for data_source in describable(
                    self.proxied_registry.list_data_sources(project=project_name)
                ):
                    registry_proto.data_sources.append(data_source.to_proto())

                for feature_view in describable(
                    self.proxied_registry.list_feature_views(project=project_name)
                ):
                    registry_proto.feature_views.append(
                        with_project(feature_view.to_proto(), project_name)
                    )

                for stream_feature_view in describable(
                    self.proxied_registry.list_stream_feature_views(
                        project=project_name
                    )
                ):
                    registry_proto.stream_feature_views.append(
                        with_project(stream_feature_view.to_proto(), project_name)
                    )

                for on_demand_feature_view in describable(
                    self.proxied_registry.list_on_demand_feature_views(
                        project=project_name
                    )
                ):
                    registry_proto.on_demand_feature_views.append(
                        with_project(on_demand_feature_view.to_proto(), project_name)
                    )

                for label_view in describable(
                    self.proxied_registry.list_label_views(project=project_name)
                ):
                    registry_proto.label_views.append(
                        with_project(label_view.to_proto(), project_name)
                    )

                for feature_service in describable(
                    self.proxied_registry.list_feature_services(project=project_name)
                ):
                    registry_proto.feature_services.append(
                        with_project(feature_service.to_proto(), project_name)
                    )

                for saved_dataset in describable(
                    self.proxied_registry.list_saved_datasets(project=project_name)
                ):
                    registry_proto.saved_datasets.append(
                        with_project(saved_dataset.to_proto(), project_name)
                    )

                for validation_reference in describable(
                    self.proxied_registry.list_validation_references(
                        project=project_name
                    )
                ):
                    registry_proto.validation_references.append(
                        validation_reference.to_proto()
                    )

                for permission in describable(
                    self.proxied_registry.list_permissions(project=project_name)
                ):
                    registry_proto.permissions.append(
                        with_project(permission.to_proto(), project_name)
                    )
            finally:
                if sm is not None and project_token is not None:
                    sm.reset_current_project(project_token)

        # Carry the registry's real last_updated/version_id rather than stamping "now":
        # this proto is rebuilt from individual list calls (for RBAC filtering), but it must
        # not look like a fresh commit on every call — clients such as the remote feature
        # server key cache freshness off this metadata. Reading these two scalar fields from
        # the source proto leaks nothing RBAC-protected (no objects are copied from it).
        source_proto = self.proxied_registry.proto()
        registry_proto.last_updated.CopyFrom(source_proto.last_updated)
        registry_proto.version_id = source_proto.version_id
        return registry_proto

    def ApplyEntity(self, request: RegistryServer_pb2.ApplyEntityRequest, context):
        entity = cast(
            Entity,
            assert_permissions_to_update(
                resource=Entity.from_proto(request.entity),
                getter=self.proxied_registry.get_entity,
                project=request.project,
            ),
        )
        self.proxied_registry.apply_entity(
            entity=entity,
            project=request.project,
            commit=self._resolve_commit(request.commit),
        )
        self._emit_openlineage_for_objects([entity], request.project)

        return Empty()

    def GetEntity(self, request: RegistryServer_pb2.GetEntityRequest, context):
        return assert_permissions(
            self.proxied_registry.get_entity(
                name=request.name,
                project=request.project,
                allow_cache=request.allow_cache,
            ),
            actions=[AuthzedAction.DESCRIBE],
        ).to_proto()

    def ListEntities(self, request: RegistryServer_pb2.ListEntitiesRequest, context):
        paginated_entities, pagination_metadata = apply_pagination_and_sorting(
            permitted_resources(
                resources=cast(
                    list[FeastObject],
                    self.proxied_registry.list_entities(
                        project=request.project,
                        allow_cache=request.allow_cache,
                        tags=dict(request.tags),
                    ),
                ),
                actions=AuthzedAction.DESCRIBE,
            ),
            pagination=request.pagination,
            sorting=request.sorting,
        )

        return RegistryServer_pb2.ListEntitiesResponse(
            entities=[entity.to_proto() for entity in paginated_entities],
            pagination=pagination_metadata,
        )

    def DeleteEntity(self, request: RegistryServer_pb2.DeleteEntityRequest, context):
        assert_permissions(
            resource=self.proxied_registry.get_entity(
                name=request.name, project=request.project
            ),
            actions=AuthzedAction.DELETE,
        )

        self.proxied_registry.delete_entity(
            name=request.name,
            project=request.project,
            commit=self._resolve_commit(request.commit),
        )
        self._delete_openlineage_for_object(request.name, request.project, "entity")
        return Empty()

    def ApplyDataSource(
        self, request: RegistryServer_pb2.ApplyDataSourceRequest, context
    ):
        data_source = cast(
            DataSource,
            assert_permissions_to_update(
                resource=DataSource.from_proto(request.data_source),
                getter=self.proxied_registry.get_data_source,
                project=request.project,
            ),
        )
        self.proxied_registry.apply_data_source(
            data_source=data_source,
            project=request.project,
            commit=self._resolve_commit(request.commit),
        )
        self._emit_openlineage_for_objects([data_source], request.project)

        return Empty()

    def GetDataSource(self, request: RegistryServer_pb2.GetDataSourceRequest, context):
        return assert_permissions(
            resource=self.proxied_registry.get_data_source(
                name=request.name,
                project=request.project,
                allow_cache=request.allow_cache,
            ),
            actions=AuthzedAction.DESCRIBE,
        ).to_proto()

    def ListDataSources(
        self, request: RegistryServer_pb2.ListDataSourcesRequest, context
    ):
        paginated_data_sources, pagination_metadata = apply_pagination_and_sorting(
            permitted_resources(
                resources=cast(
                    list[FeastObject],
                    self.proxied_registry.list_data_sources(
                        project=request.project,
                        allow_cache=request.allow_cache,
                        tags=dict(request.tags),
                    ),
                ),
                actions=AuthzedAction.DESCRIBE,
            ),
            pagination=request.pagination,
            sorting=request.sorting,
        )

        return RegistryServer_pb2.ListDataSourcesResponse(
            data_sources=[
                data_source.to_proto() for data_source in paginated_data_sources
            ],
            pagination=pagination_metadata,
        )

    def DeleteDataSource(
        self, request: RegistryServer_pb2.DeleteDataSourceRequest, context
    ):
        assert_permissions(
            resource=self.proxied_registry.get_data_source(
                name=request.name,
                project=request.project,
            ),
            actions=AuthzedAction.DELETE,
        )

        self.proxied_registry.delete_data_source(
            name=request.name,
            project=request.project,
            commit=self._resolve_commit(request.commit),
        )
        self._delete_openlineage_for_object(request.name, request.project, "dataSource")
        return Empty()

    def ValidateDataSource(
        self, request: RegistryServer_pb2.ValidateDataSourceRequest, context
    ) -> RegistryServer_pb2.ValidateDataSourceResponse:
        from datetime import datetime, timezone

        data_source = cast(
            DataSource,
            assert_permissions(
                resource=self.proxied_registry.get_data_source(
                    name=request.name,
                    project=request.project,
                    allow_cache=request.allow_cache,
                ),
                actions=AuthzedAction.DESCRIBE,
            ),
        )

        tested_at = datetime.now(timezone.utc).isoformat()

        def _response(
            status: str,
            message: str,
            columns: Optional[Iterable[Tuple[str, str]]] = None,
        ) -> RegistryServer_pb2.ValidateDataSourceResponse:
            return RegistryServer_pb2.ValidateDataSourceResponse(
                name=request.name,
                project=request.project,
                status=status,
                message=message,
                tested_at=tested_at,
                columns=[
                    RegistryServer_pb2.ValidateDataSourceColumn(
                        name=col_name, type=col_type
                    )
                    for col_name, col_type in (columns or [])
                ],
            )

        if self.store is None or getattr(self.store, "config", None) is None:
            return _response(
                "unavailable",
                "Connection testing is not available on this registry server "
                "(no offline store configuration).",
            )

        config = self.store.config

        try:
            columns = [
                (col_name, col_type)
                for col_name, col_type in data_source.get_table_column_names_and_types(
                    config
                )
            ]
            if columns:
                return _response(
                    "success",
                    f"Connection succeeded. Retrieved schema with {len(columns)} "
                    f"column{'' if len(columns) == 1 else 's'}.",
                    columns=columns,
                )
            return _response(
                "not_applicable",
                "Connectivity could not be verified for this source type: the "
                "schema probe returned no columns without accessing storage.",
            )
        except NotImplementedError:
            pass
        except Exception as e:
            logger.warning(
                "Connection test failed for data source '%s' in project '%s': %s",
                request.name,
                request.project,
                e,
            )
            return _response("failed", str(e))

        try:
            data_source.validate(config)
            return _response("success", "Data source validated successfully.")
        except NotImplementedError:
            return _response(
                "not_applicable",
                "This source type has no external connection to test "
                "(for example request or push sources).",
            )
        except Exception as e:
            logger.warning(
                "Validation failed for data source '%s' in project '%s': %s",
                request.name,
                request.project,
                e,
            )
            return _response("failed", str(e))

    def GetFeatureView(
        self, request: RegistryServer_pb2.GetFeatureViewRequest, context
    ):
        return assert_permissions(
            self.proxied_registry.get_feature_view(
                name=request.name,
                project=request.project,
                allow_cache=request.allow_cache,
            ),
            actions=[AuthzedAction.DESCRIBE],
        ).to_proto()

    def GetAnyFeatureView(
        self, request: RegistryServer_pb2.GetAnyFeatureViewRequest, context
    ):
        feature_view = assert_permissions(
            cast(
                FeastObject,
                self.proxied_registry.get_any_feature_view(
                    name=request.name,
                    project=request.project,
                    allow_cache=request.allow_cache,
                ),
            ),
            actions=[AuthzedAction.DESCRIBE],
        )

        return RegistryServer_pb2.GetAnyFeatureViewResponse(
            any_feature_view=_build_any_feature_view_proto(
                cast(BaseFeatureView, feature_view)
            )
        )

    def ApplyFeatureView(
        self, request: RegistryServer_pb2.ApplyFeatureViewRequest, context
    ):
        from feast.labeling.label_view import LabelView

        feature_view_type = request.WhichOneof("base_feature_view")
        feature_view_meta: BaseFeatureView

        if feature_view_type == "feature_view":
            feature_view_meta = FeatureView.from_proto(
                request.feature_view, skip_udf=True
            )
        elif feature_view_type == "on_demand_feature_view":
            feature_view_meta = OnDemandFeatureView.from_proto(
                request.on_demand_feature_view, skip_udf=True
            )
        elif feature_view_type == "stream_feature_view":
            feature_view_meta = StreamFeatureView.from_proto(
                request.stream_feature_view, skip_udf=True
            )
        elif feature_view_type == "label_view":
            feature_view_meta = LabelView.from_proto(request.label_view)
        else:
            raise ValueError(f"Unexpected feature view type: {feature_view_type}")

        getter: Callable
        if isinstance(feature_view_meta, StreamFeatureView):
            getter = self.proxied_registry.get_stream_feature_view
        elif isinstance(feature_view_meta, FeatureView):
            getter = self.proxied_registry.get_feature_view
        elif isinstance(feature_view_meta, OnDemandFeatureView):
            getter = self.proxied_registry.get_on_demand_feature_view
        elif isinstance(feature_view_meta, LabelView):
            getter = self.proxied_registry.get_label_view
        else:
            getter = self.proxied_registry.get_feature_view

        assert_permissions_to_update(
            resource=cast(FeastObject, feature_view_meta),
            getter=cast(Callable, getter),
            project=request.project,
        )

        feature_view: BaseFeatureView
        if feature_view_type == "feature_view":
            feature_view = FeatureView.from_proto(request.feature_view)
        elif feature_view_type == "on_demand_feature_view":
            feature_view = OnDemandFeatureView.from_proto(
                request.on_demand_feature_view
            )
        elif feature_view_type == "stream_feature_view":
            feature_view = StreamFeatureView.from_proto(request.stream_feature_view)
        elif feature_view_type == "label_view":
            feature_view = LabelView.from_proto(request.label_view)
        else:
            raise ValueError(f"Unexpected feature view type: {feature_view_type}")

        self.proxied_registry.apply_feature_view(
            feature_view=feature_view,
            project=request.project,
            commit=self._resolve_commit(request.commit),
        )
        self._emit_openlineage_for_objects([feature_view], request.project)

        return Empty()

    def ListFeatureViews(
        self, request: RegistryServer_pb2.ListFeatureViewsRequest, context
    ):
        paginated_feature_views, pagination_metadata = apply_pagination_and_sorting(
            permitted_resources(
                resources=cast(
                    list[FeastObject],
                    self.proxied_registry.list_feature_views(
                        project=request.project,
                        allow_cache=request.allow_cache,
                        tags=dict(request.tags),
                        skip_udf=True,
                    ),
                ),
                actions=AuthzedAction.DESCRIBE,
            ),
            pagination=request.pagination,
            sorting=request.sorting,
        )

        return RegistryServer_pb2.ListFeatureViewsResponse(
            feature_views=[
                feature_view.to_proto() for feature_view in paginated_feature_views
            ],
            pagination=pagination_metadata,
        )

    def ListAllFeatureViews(
        self, request: RegistryServer_pb2.ListAllFeatureViewsRequest, context
    ):
        from feast.labeling.label_view import LabelView

        updated_since = None
        if request.HasField("updated_since"):
            updated_since = request.updated_since.ToDatetime().replace(
                tzinfo=timezone.utc
            )

        all_feature_views = cast(
            list[FeastObject],
            [
                fv
                for fv in self.proxied_registry.list_all_feature_views(
                    project=request.project,
                    allow_cache=request.allow_cache,
                    tags=dict(request.tags),
                    skip_udf=True,
                    updated_since=updated_since,
                )
                if not isinstance(fv, LabelView)
            ],
        )

        if (
            request.entity
            or request.feature
            or request.feature_service
            or request.data_source
        ):
            filtered_feature_views = []
            for feature_view in all_feature_views:
                feature_view_obj = cast(BaseFeatureView, feature_view)
                include_feature_view = True

                # Filter by entity
                if request.entity:
                    entity_match = False
                    if (
                        hasattr(feature_view_obj, "entities")
                        and feature_view_obj.entities
                    ):
                        if request.entity in feature_view_obj.entities:
                            entity_match = True
                    elif (
                        hasattr(feature_view_obj, "entity_columns")
                        and feature_view_obj.entity_columns
                    ):
                        # For feature views with entity_columns, check if the entity is referenced
                        entity_names = [
                            col.entity_name
                            for col in feature_view_obj.entity_columns
                            if hasattr(col, "entity_name")
                        ]
                        if request.entity in entity_names:
                            entity_match = True
                    if not entity_match:
                        include_feature_view = False

                # Filter by feature
                if include_feature_view and request.feature:
                    feature_match = False
                    if hasattr(feature_view_obj, "features"):
                        feature_names = [f.name for f in feature_view_obj.features]
                        if request.feature in feature_names:
                            feature_match = True
                    if not feature_match:
                        include_feature_view = False

                # Filter by feature service
                if include_feature_view and request.feature_service:
                    try:
                        feature_service = self.proxied_registry.get_feature_service(
                            name=request.feature_service,
                            project=request.project,
                            allow_cache=request.allow_cache,
                        )
                        assert_permissions(
                            resource=feature_service,
                            actions=AuthzedAction.DESCRIBE,
                        )

                        feature_service_match = False
                        if hasattr(feature_service, "feature_view_projections"):
                            for (
                                feature_view_ref
                            ) in feature_service.feature_view_projections:
                                if feature_view_ref.name == feature_view_obj.name:
                                    feature_service_match = True
                                    break

                        if not feature_service_match:
                            include_feature_view = False
                    except Exception:
                        include_feature_view = False

                # Filter by data source
                if include_feature_view and request.data_source:
                    data_source_match = False
                    if (
                        hasattr(feature_view_obj, "batch_source")
                        and feature_view_obj.batch_source
                    ):
                        if feature_view_obj.batch_source.name == request.data_source:
                            data_source_match = True
                    if (
                        hasattr(feature_view_obj, "stream_source")
                        and feature_view_obj.stream_source
                    ):
                        if feature_view_obj.stream_source.name == request.data_source:
                            data_source_match = True
                    if (
                        hasattr(feature_view_obj, "source_request_sources")
                        and feature_view_obj.source_request_sources
                    ):
                        for (
                            request_source
                        ) in feature_view_obj.source_request_sources.values():
                            if request_source.name == request.data_source:
                                data_source_match = True
                                break
                    if not data_source_match:
                        include_feature_view = False

                if include_feature_view:
                    filtered_feature_views.append(feature_view_obj)

            all_feature_views = cast(list[FeastObject], filtered_feature_views)

        paginated_feature_views, pagination_metadata = apply_pagination_and_sorting(
            permitted_resources(
                resources=all_feature_views,
                actions=AuthzedAction.DESCRIBE,
            ),
            pagination=request.pagination,
            sorting=request.sorting,
        )

        return RegistryServer_pb2.ListAllFeatureViewsResponse(
            feature_views=[
                _build_any_feature_view_proto(cast(BaseFeatureView, feature_view))
                for feature_view in paginated_feature_views
            ],
            pagination=pagination_metadata,
        )

    def DeleteFeatureView(
        self, request: RegistryServer_pb2.DeleteFeatureViewRequest, context
    ):
        feature_view = self.proxied_registry.get_any_feature_view(
            name=request.name, project=request.project, allow_cache=False
        )

        from feast.on_demand_feature_view import OnDemandFeatureView

        fv_type = (
            "onDemandFeatureView"
            if isinstance(feature_view, OnDemandFeatureView)
            else "featureView"
        )

        assert_permissions(
            resource=cast(FeastObject, feature_view),
            actions=[AuthzedAction.DELETE],
        )
        self.proxied_registry.delete_feature_view(
            name=request.name,
            project=request.project,
            commit=self._resolve_commit(request.commit),
        )
        self._delete_openlineage_for_object(request.name, request.project, fv_type)
        return Empty()

    def GetStreamFeatureView(
        self, request: RegistryServer_pb2.GetStreamFeatureViewRequest, context
    ):
        return assert_permissions(
            resource=self.proxied_registry.get_stream_feature_view(
                name=request.name,
                project=request.project,
                allow_cache=request.allow_cache,
            ),
            actions=[AuthzedAction.DESCRIBE],
        ).to_proto()

    def ListStreamFeatureViews(
        self, request: RegistryServer_pb2.ListStreamFeatureViewsRequest, context
    ):
        paginated_stream_feature_views, pagination_metadata = (
            apply_pagination_and_sorting(
                permitted_resources(
                    resources=cast(
                        list[FeastObject],
                        self.proxied_registry.list_stream_feature_views(
                            project=request.project,
                            allow_cache=request.allow_cache,
                            tags=dict(request.tags),
                            skip_udf=True,
                        ),
                    ),
                    actions=AuthzedAction.DESCRIBE,
                ),
                pagination=request.pagination,
                sorting=request.sorting,
            )
        )

        return RegistryServer_pb2.ListStreamFeatureViewsResponse(
            stream_feature_views=[
                stream_feature_view.to_proto()
                for stream_feature_view in paginated_stream_feature_views
            ],
            pagination=pagination_metadata,
        )

    def GetOnDemandFeatureView(
        self, request: RegistryServer_pb2.GetOnDemandFeatureViewRequest, context
    ):
        return assert_permissions(
            resource=self.proxied_registry.get_on_demand_feature_view(
                name=request.name,
                project=request.project,
                allow_cache=request.allow_cache,
            ),
            actions=[AuthzedAction.DESCRIBE],
        ).to_proto()

    def ListOnDemandFeatureViews(
        self, request: RegistryServer_pb2.ListOnDemandFeatureViewsRequest, context
    ):
        paginated_on_demand_feature_views, pagination_metadata = (
            apply_pagination_and_sorting(
                permitted_resources(
                    resources=cast(
                        list[FeastObject],
                        self.proxied_registry.list_on_demand_feature_views(
                            project=request.project,
                            allow_cache=request.allow_cache,
                            tags=dict(request.tags),
                            skip_udf=True,
                        ),
                    ),
                    actions=AuthzedAction.DESCRIBE,
                ),
                pagination=request.pagination,
                sorting=request.sorting,
            )
        )

        return RegistryServer_pb2.ListOnDemandFeatureViewsResponse(
            on_demand_feature_views=[
                on_demand_feature_view.to_proto()
                for on_demand_feature_view in paginated_on_demand_feature_views
            ],
            pagination=pagination_metadata,
        )

    def GetLabelView(self, request: RegistryServer_pb2.GetLabelViewRequest, context):
        return assert_permissions(
            resource=self.proxied_registry.get_label_view(
                name=request.name,
                project=request.project,
                allow_cache=request.allow_cache,
            ),
            actions=[AuthzedAction.DESCRIBE],
        ).to_proto()

    def ListLabelViews(
        self, request: RegistryServer_pb2.ListLabelViewsRequest, context
    ):
        paginated_label_views, pagination_metadata = apply_pagination_and_sorting(
            permitted_resources(
                resources=cast(
                    list[FeastObject],
                    self.proxied_registry.list_label_views(
                        project=request.project,
                        allow_cache=request.allow_cache,
                        tags=dict(request.tags),
                    ),
                ),
                actions=AuthzedAction.DESCRIBE,
            ),
            pagination=request.pagination,
            sorting=request.sorting,
        )

        return RegistryServer_pb2.ListLabelViewsResponse(
            label_views=[label_view.to_proto() for label_view in paginated_label_views],
            pagination=pagination_metadata,
        )

    def ApplyFeatureService(
        self, request: RegistryServer_pb2.ApplyFeatureServiceRequest, context
    ):
        feature_service = cast(
            FeatureService,
            assert_permissions_to_update(
                resource=FeatureService.from_proto(request.feature_service),
                getter=self.proxied_registry.get_feature_service,
                project=request.project,
            ),
        )
        self.proxied_registry.apply_feature_service(
            feature_service=feature_service,
            project=request.project,
            commit=self._resolve_commit(request.commit),
        )
        self._emit_openlineage_for_objects([feature_service], request.project)

        return Empty()

    def GetFeatureService(
        self, request: RegistryServer_pb2.GetFeatureServiceRequest, context
    ):
        return assert_permissions(
            resource=self.proxied_registry.get_feature_service(
                name=request.name,
                project=request.project,
                allow_cache=request.allow_cache,
            ),
            actions=[AuthzedAction.DESCRIBE],
        ).to_proto()

    def ListFeatureServices(
        self, request: RegistryServer_pb2.ListFeatureServicesRequest, context
    ):
        # Get all feature services first
        all_feature_services = self.proxied_registry.list_feature_services(
            project=request.project,
            allow_cache=request.allow_cache,
            tags=dict(request.tags),
        )

        # Filter by feature view if specified
        if request.feature_view:
            filtered_feature_services = []
            for feature_service in all_feature_services:
                # Check if the feature service uses the specified feature view
                feature_view_match = False
                if hasattr(feature_service, "feature_view_projections"):
                    for (
                        feature_view_projection
                    ) in feature_service.feature_view_projections:
                        if feature_view_projection.name == request.feature_view:
                            feature_view_match = True
                            break
                if feature_view_match:
                    filtered_feature_services.append(feature_service)
            all_feature_services = filtered_feature_services

        paginated_feature_services, pagination_metadata = apply_pagination_and_sorting(
            permitted_resources(
                resources=cast(list[FeastObject], all_feature_services),
                actions=AuthzedAction.DESCRIBE,
            ),
            pagination=request.pagination,
            sorting=request.sorting,
        )

        return RegistryServer_pb2.ListFeatureServicesResponse(
            feature_services=[
                feature_service.to_proto()
                for feature_service in paginated_feature_services
            ],
            pagination=pagination_metadata,
        )

    def DeleteFeatureService(
        self, request: RegistryServer_pb2.DeleteFeatureServiceRequest, context
    ):
        feature_service = self.proxied_registry.get_feature_service(
            name=request.name, project=request.project, allow_cache=False
        )
        assert_permissions(
            resource=feature_service,
            actions=[AuthzedAction.DELETE],
        )
        self.proxied_registry.delete_feature_service(
            name=request.name,
            project=request.project,
            commit=self._resolve_commit(request.commit),
        )
        self._delete_openlineage_for_object(
            request.name, request.project, "featureService"
        )
        return Empty()

    def ApplySavedDataset(
        self, request: RegistryServer_pb2.ApplySavedDatasetRequest, context
    ):
        saved_dataset = cast(
            SavedDataset,
            assert_permissions_to_update(
                resource=SavedDataset.from_proto(request.saved_dataset),
                getter=self.proxied_registry.get_saved_dataset,
                project=request.project,
            ),
        )
        self._validate_saved_dataset_storage(saved_dataset, request.project)
        self.proxied_registry.apply_saved_dataset(
            saved_dataset=saved_dataset,
            project=request.project,
            commit=self._resolve_commit(request.commit),
        )
        self._emit_openlineage_for_objects([saved_dataset], request.project)

        return Empty()

    def GetSavedDataset(
        self, request: RegistryServer_pb2.GetSavedDatasetRequest, context
    ):
        return assert_permissions(
            self.proxied_registry.get_saved_dataset(
                name=request.name,
                project=request.project,
                allow_cache=request.allow_cache,
            ),
            actions=[AuthzedAction.DESCRIBE],
        ).to_proto()

    def GetSavedDatasetByUuid(
        self, request: RegistryServer_pb2.GetSavedDatasetByUuidRequest, context
    ):
        return assert_permissions(
            self.proxied_registry.get_saved_dataset_by_uuid(
                asset_uuid=request.uuid,
                project=request.project,
                allow_cache=request.allow_cache,
            ),
            actions=[AuthzedAction.DESCRIBE],
        ).to_proto()

    def ListSavedDatasets(
        self, request: RegistryServer_pb2.ListSavedDatasetsRequest, context
    ):
        namespace_filter = request.namespace if request.namespace else None
        collection_filter = request.collection if request.collection else None
        asset_type_filter = request.asset_type if request.asset_type else None
        format_filter = request.storage_format if request.storage_format else None
        paginated_saved_datasets, pagination_metadata = apply_pagination_and_sorting(
            permitted_resources(
                resources=cast(
                    list[FeastObject],
                    self.proxied_registry.list_saved_datasets(
                        project=request.project,
                        allow_cache=request.allow_cache,
                        tags=dict(request.tags),
                        namespace=namespace_filter,
                        collection=collection_filter,
                        asset_type=asset_type_filter,
                        format=format_filter,
                    ),
                ),
                actions=AuthzedAction.DESCRIBE,
            ),
            pagination=request.pagination,
            sorting=request.sorting,
        )

        return RegistryServer_pb2.ListSavedDatasetsResponse(
            saved_datasets=[
                saved_dataset.to_proto() for saved_dataset in paginated_saved_datasets
            ],
            pagination=pagination_metadata,
        )

    def ListSavedDatasetsByLabel(
        self, request: RegistryServer_pb2.ListSavedDatasetsByLabelRequest, context
    ):
        paginated_saved_datasets, pagination_metadata = apply_pagination_and_sorting(
            permitted_resources(
                resources=cast(
                    list[FeastObject],
                    self.proxied_registry.list_saved_datasets_by_label(
                        project=request.project,
                        label=request.label,
                        allow_cache=request.allow_cache,
                    ),
                ),
                actions=AuthzedAction.DESCRIBE,
            ),
            pagination=request.pagination,
            sorting=request.sorting,
        )

        return RegistryServer_pb2.ListSavedDatasetsResponse(
            saved_datasets=[
                saved_dataset.to_proto() for saved_dataset in paginated_saved_datasets
            ],
            pagination=pagination_metadata,
        )

    def DeleteSavedDataset(
        self, request: RegistryServer_pb2.DeleteSavedDatasetRequest, context
    ):
        saved_dataset = self.proxied_registry.get_saved_dataset(
            name=request.name, project=request.project, allow_cache=False
        )
        assert_permissions(
            resource=saved_dataset,
            actions=[AuthzedAction.DELETE],
        )
        self.proxied_registry.delete_saved_dataset(
            name=request.name,
            project=request.project,
            commit=self._resolve_commit(request.commit),
        )
        self._delete_openlineage_for_object(
            request.name, request.project, "savedDataset"
        )

        return Empty()

    def _require_store(self):
        if not self.store:
            raise Exception("FeatureStore is not available for dataset operations.")

    def resolve_feature_service_metadata(
        self, feature_service_name: str, project: str
    ) -> tuple:
        """Resolve features and join keys from a feature service.

        Returns:
            (features, join_keys) where features is a list of "fv:feature" refs
            and join_keys is a list of entity join key column names.
        """
        self._require_store()
        fs = self.proxied_registry.get_feature_service(
            feature_service_name, project, allow_cache=True
        )
        features = []
        join_keys: set = set()
        for proj in fs.feature_view_projections:
            fv_name = proj.name_to_use()
            for f in proj.features:
                features.append(f"{fv_name}:{f.name}")
            try:
                fv = self.proxied_registry.get_feature_view(
                    proj.name, project, allow_cache=True
                )
                for jk in fv.join_keys:
                    join_keys.add(jk)
            except Exception:
                pass
        return features, list(join_keys)

    _REMOTE_OBJECT_STORE_SCHEMES = frozenset(
        {"s3", "gs", "gcs", "abfs", "abfss", "wasbs", "hdfs"}
    )

    def _repo_path(self):
        if not self.store:
            return None
        return getattr(self.store.config, "repo_path", None)

    @staticmethod
    def _uri_scheme(path: str) -> str:
        from urllib.parse import urlparse

        return (urlparse(path).scheme or "").lower()

    def _normalize_local_file_uri(self, path: str) -> str:
        from urllib.parse import unquote, urlparse

        parsed = urlparse(path)
        scheme = (parsed.scheme or "").lower()
        if scheme != "file":
            return path
        local = unquote(parsed.path or "")
        if not local:
            raise ValueError(f"Invalid file URI: {path}")
        if len(local) >= 3 and local[0] == "/" and local[2] == ":":
            local = local[1:]
        return local

    def _resolve_local_filesystem_path(self, path: str, repo_path) -> str:
        import os

        from feast.infra.offline_stores.file_source import FileSource

        local = self._normalize_local_file_uri(path)
        return os.path.realpath(
            FileSource.get_uri_for_file_path(repo_path=repo_path, uri=local)
        )

    def _assert_path_inside_repo(
        self, resolved: str, repo_path, *, field_name: str = "path"
    ) -> None:
        import os

        if repo_path is None:
            raise ValueError(
                f"Local {field_name} requires a configured feature repository path."
            )
        repo_real = os.path.realpath(str(repo_path))
        try:
            inside = os.path.commonpath([resolved, repo_real]) == repo_real
        except ValueError:
            inside = False
        if not inside:
            raise ValueError(
                f"{field_name} must resolve to a location inside the "
                "feature repository directory."
            )

    def _project_local_root(self, project: str, repo_path) -> str:
        import os
        from pathlib import Path

        if repo_path is None:
            raise ValueError(
                "Local saved-dataset paths require a configured feature repository path."
            )
        if not project or project in (".", "..") or "/" in project or "\\" in project:
            raise ValueError(f"Invalid project name for storage prefix: {project!r}")
        return os.path.realpath(str(Path(repo_path) / project))

    def _assert_under_project_storage_prefix(
        self,
        location: str,
        project: str,
        *,
        field_name: str,
        is_object_store_uri: bool = False,
    ) -> None:
        import os
        from urllib.parse import urlparse

        if is_object_store_uri:
            parsed = urlparse(location)
            key = (parsed.path or "").lstrip("/")
            prefix = f"{project}/"
            if not key.startswith(prefix):
                raise ValueError(
                    f"{field_name} must be under the project prefix "
                    f"'{parsed.scheme}://{parsed.netloc}/{prefix}'."
                )
            return

        project_root = self._project_local_root(project, self._repo_path())
        try:
            inside = os.path.commonpath([location, project_root]) == project_root
        except ValueError:
            inside = False
        if not inside:
            raise ValueError(
                f"{field_name} must resolve under the project storage prefix "
                f"'{project_root}'."
            )

    def _registered_data_source_locations(self, project: str, repo_path):
        from urllib.parse import urlparse

        registered_paths: set = set()
        registered_tables: set = set()
        path_to_source: dict = {}
        for ds in self.proxied_registry.list_data_sources(
            project=project, allow_cache=True
        ):
            ds_path = getattr(ds, "path", None) or getattr(
                getattr(ds, "file_options", None), "uri", None
            )
            if ds_path:
                scheme = self._uri_scheme(str(ds_path))
                if scheme == "file" or not scheme:
                    normalized = self._resolve_local_filesystem_path(
                        str(ds_path), repo_path
                    )
                elif scheme in self._REMOTE_OBJECT_STORE_SCHEMES:
                    normalized = str(ds_path)
                else:
                    parsed = urlparse(str(ds_path))
                    if parsed.scheme and parsed.netloc:
                        normalized = str(ds_path)
                    else:
                        normalized = self._resolve_local_filesystem_path(
                            str(ds_path), repo_path
                        )
                registered_paths.add(normalized)
                path_to_source[normalized] = ds
            ds_table = getattr(ds, "table", None)
            if ds_table:
                registered_tables.add(str(ds_table))
        return registered_paths, registered_tables, path_to_source

    def _normalize_saved_dataset_storage_location(
        self, storage, repo_path
    ) -> Optional[str]:
        from feast.infra.offline_stores.file_source import SavedDatasetFileStorage

        if isinstance(storage, SavedDatasetFileStorage):
            uri = (storage.file_options.uri or "").strip()
            if not uri:
                return None
            scheme = self._uri_scheme(uri)
            if scheme in self._REMOTE_OBJECT_STORE_SCHEMES:
                return uri
            if scheme and scheme != "file":
                return uri
            return self._resolve_local_filesystem_path(uri, repo_path)

        for attr in ("table", "path"):
            value = getattr(storage, attr, None)
            if isinstance(value, str) and value.strip():
                return value.strip()
        for options_attr in (
            "bigquery_options",
            "snowflake_options",
            "redshift_options",
            "spark_options",
            "trino_options",
            "athena_options",
        ):
            options = getattr(storage, options_attr, None)
            if options is None:
                continue
            for attr in ("table", "path", "uri"):
                value = getattr(options, attr, None)
                if isinstance(value, str) and value.strip():
                    return value.strip()
        file_options = getattr(storage, "file_options", None)
        if file_options is not None:
            file_uri = getattr(file_options, "uri", None)
            if isinstance(file_uri, str) and file_uri.strip():
                return self._normalize_saved_dataset_storage_location(
                    SavedDatasetFileStorage(path=file_uri.strip()), repo_path
                )
        return None

    def _assert_storage_not_used_by_other_saved_dataset(
        self,
        project: str,
        location: str,
        *,
        dataset_name: Optional[str],
        field_name: str = "storage_path",
    ) -> None:
        repo_path = self._repo_path()
        try:
            projects = self.proxied_registry.list_projects(allow_cache=True)
        except Exception:
            projects = []
        project_names = [p.name for p in projects] if projects else [project]
        if project not in project_names:
            project_names.append(project)

        for project_name in project_names:
            for other in self.proxied_registry.list_saved_datasets(
                project=project_name, allow_cache=True
            ):
                if (
                    dataset_name
                    and other.name == dataset_name
                    and project_name == project
                ):
                    continue
                other_location = self._normalize_saved_dataset_storage_location(
                    other.storage, repo_path
                )
                if other_location and other_location == location:
                    raise ValueError(
                        f"{field_name} is already used by saved dataset "
                        f"'{other.name}' in project '{project_name}'."
                    )

    def _validate_saved_dataset_destination(
        self,
        storage_type: str,
        storage_path: str,
        project: str,
        *,
        dataset_name: Optional[str] = None,
    ) -> str:
        from feast.dataset_utils import build_saved_dataset_storage
        from feast.infra.offline_stores.file_source import SavedDatasetFileStorage

        path = (storage_path or "").strip()
        if not path:
            raise ValueError("storage_path must be provided.")

        if not is_auth_necessary(get_security_manager()):
            return path

        repo_path = self._repo_path()
        registered_paths, registered_tables, _ = self._registered_data_source_locations(
            project, repo_path
        )

        storage = build_saved_dataset_storage(storage_type, path)
        if isinstance(storage, SavedDatasetFileStorage):
            resolved = self._validate_destination_file_path(
                path,
                project=project,
                registered_paths=registered_paths,
                field_name="storage_path",
            )
            self._assert_storage_not_used_by_other_saved_dataset(
                project,
                resolved,
                dataset_name=dataset_name,
                field_name="storage_path",
            )
            return resolved

        if path in registered_tables:
            raise ValueError(
                "storage_path must not overwrite a registered data source table."
            )
        self._assert_storage_not_used_by_other_saved_dataset(
            project,
            path,
            dataset_name=dataset_name,
            field_name="storage_path",
        )
        return path

    def _validate_destination_file_path(
        self,
        path: str,
        *,
        project: str,
        registered_paths: set,
        field_name: str,
    ) -> str:
        scheme = self._uri_scheme(path)
        if scheme in {"http", "https"}:
            raise ValueError(f"{field_name} must not use http(s) URLs.")
        if scheme in self._REMOTE_OBJECT_STORE_SCHEMES:
            from urllib.parse import urlparse

            if not urlparse(path).netloc:
                raise ValueError(f"Invalid {field_name} object-store URI: {path}")
            self._assert_under_project_storage_prefix(
                path,
                project,
                field_name=field_name,
                is_object_store_uri=True,
            )
            if path in registered_paths:
                raise ValueError(
                    f"{field_name} must not overwrite a registered data source."
                )
            return path
        if scheme and scheme != "file":
            raise ValueError(f"Unsupported {field_name} URI scheme: {scheme}")

        repo_path = self._repo_path()
        resolved = self._resolve_local_filesystem_path(path, repo_path)
        self._assert_path_inside_repo(resolved, repo_path, field_name=field_name)
        self._assert_under_project_storage_prefix(
            resolved, project, field_name=field_name
        )

        if resolved in registered_paths:
            raise ValueError(
                f"{field_name} must not overwrite a registered data source."
            )
        return resolved

    def _validate_entity_source_path(
        self, entity_source_path: str, project: str
    ) -> str:
        path = (entity_source_path or "").strip()
        if not path:
            raise ValueError("entity_source_path must be provided.")

        if not is_auth_necessary(get_security_manager()):
            return path

        scheme = self._uri_scheme(path)
        if scheme in {"http", "https"}:
            raise ValueError("entity_source_path must not use http(s) URLs.")

        repo_path = self._repo_path()
        registered_paths, _, path_to_source = self._registered_data_source_locations(
            project, repo_path
        )

        if scheme in self._REMOTE_OBJECT_STORE_SCHEMES:
            if path not in registered_paths:
                raise ValueError(
                    "entity_source_path object-store URI must match a registered "
                    "data source."
                )
            assert_permissions(
                resource=path_to_source[path],
                actions=[AuthzedAction.READ_OFFLINE],
            )
            return path
        if scheme and scheme != "file":
            raise ValueError(f"Unsupported entity_source_path URI scheme: {scheme}")

        resolved = self._resolve_local_filesystem_path(path, repo_path)
        self._assert_path_inside_repo(
            resolved, repo_path, field_name="entity_source_path"
        )
        if resolved in path_to_source:
            assert_permissions(
                resource=path_to_source[resolved],
                actions=[AuthzedAction.READ_OFFLINE],
            )
            return resolved
        self._assert_under_project_storage_prefix(
            resolved, project, field_name="entity_source_path"
        )
        return resolved

    def _validate_saved_dataset_storage(
        self, saved_dataset: SavedDataset, project: str
    ) -> None:
        from feast.infra.offline_stores.file_source import SavedDatasetFileStorage

        if not is_auth_necessary(get_security_manager()):
            return
        storage = saved_dataset.storage
        if isinstance(storage, SavedDatasetFileStorage):
            self._validate_saved_dataset_destination(
                storage_type="file",
                storage_path=storage.file_options.uri,
                project=project,
                dataset_name=saved_dataset.name,
            )
            return

        location = self._normalize_saved_dataset_storage_location(
            storage, self._repo_path()
        )
        if location:
            self._assert_storage_not_used_by_other_saved_dataset(
                project,
                location,
                dataset_name=saved_dataset.name,
            )

    def CreateDatasetFromRetrieval(
        self,
        request: RegistryServer_pb2.CreateDatasetFromRetrievalRequest,
        context,
    ):
        import pandas as pd

        from feast import utils
        from feast.dataset_job_manager import DatasetJob, get_dataset_job_manager
        from feast.dataset_utils import (
            build_entity_df_from_inline,
            build_saved_dataset_storage,
            coerce_value,
        )
        from feast.infra.offline_stores.file_source import SavedDatasetFileStorage

        self._require_store()

        dummy_dataset = SavedDataset(
            name=request.name,
            features=[],
            join_keys=[],
            storage=SavedDatasetFileStorage(path=""),
        )
        assert_permissions_to_update(
            resource=dummy_dataset,
            getter=self.proxied_registry.get_saved_dataset,
            project=request.project,
        )

        store = self.store
        job_manager = get_dataset_job_manager()
        dataset_name = request.name.strip()
        project = request.project.strip()

        entity_source_type = request.entity_source_type
        entity_keys = list(request.entity_keys)
        entity_values = request.entity_values
        start_date = request.start_date or None
        end_date = request.end_date or None
        extra_columns = request.extra_columns or None
        entity_source_path = request.entity_source_path or None
        feature_service_name = request.feature_service_name or None
        features_list = list(request.features) if request.features else None
        storage_type = request.storage_type
        storage_path = request.storage_path
        tags = dict(request.tags) if request.tags else {}
        allow_overwrite = request.allow_overwrite

        requested_features: Union[List[str], FeatureService] = (
            self.proxied_registry.get_feature_service(
                feature_service_name, project, allow_cache=True
            )
            if feature_service_name
            else (features_list or [])
        )
        fvs_to_read, odfvs_to_read = utils._get_feature_views_to_use(
            self.proxied_registry,
            project,
            requested_features,
            allow_cache=True,
            hide_dummy_entity=False,
        )
        for fv_to_read in fvs_to_read:
            assert_permissions(
                resource=fv_to_read, actions=[AuthzedAction.READ_OFFLINE]
            )
        for odfv_to_read in odfvs_to_read:
            assert_permissions(
                resource=odfv_to_read, actions=[AuthzedAction.READ_OFFLINE]
            )

        safe_storage_path = self._validate_saved_dataset_destination(
            storage_type=storage_type,
            storage_path=storage_path,
            project=project,
            dataset_name=dataset_name,
        )
        safe_entity_source_path = None
        if entity_source_type != "inline":
            safe_entity_source_path = self._validate_entity_source_path(
                entity_source_path or "",
                project,
            )

        def _execute_create(job: DatasetJob):
            token = store.set_current_project(project)
            try:
                if entity_source_type == "inline":
                    entity_df = build_entity_df_from_inline(
                        entity_keys=entity_keys,
                        entity_values=entity_values,
                        start_date=start_date,
                        end_date=end_date,
                        extra_columns=extra_columns,
                    )
                else:
                    entity_df = pd.read_parquet(safe_entity_source_path)
                    for col in ["event_timestamp", "datetime", "timestamp"]:
                        if col in entity_df.columns:
                            entity_df[col] = pd.to_datetime(entity_df[col])
                            break
                    if extra_columns:
                        for col_line in extra_columns.strip().split("\n"):
                            col_line = col_line.strip()
                            if "=" in col_line:
                                col_name, col_value = col_line.split("=", 1)
                                col_name = col_name.strip()
                                col_value = col_value.strip()
                                if col_name:
                                    entity_df[col_name] = coerce_value(col_value)

                features = (
                    store.get_feature_service(feature_service_name)
                    if feature_service_name
                    else features_list
                )
                storage = build_saved_dataset_storage(storage_type, safe_storage_path)

                store.create_dataset_from_retrieval(
                    name=dataset_name,
                    entity_df=entity_df,
                    features=features,
                    storage=storage,
                    tags=tags,
                    allow_overwrite=allow_overwrite,
                )
            finally:
                store.reset_current_project(token)

        job = job_manager.submit_job(
            name=dataset_name,
            project=project,
            task_fn=_execute_create,
            metadata={
                "storage_type": storage_type,
                "storage_path": storage_path,
            },
        )

        return RegistryServer_pb2.CreateDatasetFromRetrievalResponse(
            job_id=job.job_id,
            status=job.status.value,
        )

    def GetDatasetData(
        self,
        request: RegistryServer_pb2.GetDatasetDataRequest,
        context,
    ):
        import json

        import pandas as pd

        self._require_store()

        project = request.project or self.store.project
        token = self.store.set_current_project(project)
        try:
            dataset = self.store.registry.get_saved_dataset(
                request.name, self.store.project
            )
            assert_permissions(resource=dataset, actions=[AuthzedAction.READ_OFFLINE])
            self._validate_saved_dataset_storage(dataset, project)

            limit = request.limit if request.limit > 0 else 10
            df = self.store.retrieve_dataset_data(request.name, limit=limit)
        finally:
            self.store.reset_current_project(token)

        if df.empty:
            return RegistryServer_pb2.GetDatasetDataResponse(
                columns=[], rows=[], total_rows=0, sample_size=0
            )

        for col in df.columns:
            if pd.api.types.is_datetime64_any_dtype(df[col]):
                df[col] = df[col].astype(str)

        columns = list(df.columns)
        rows = []
        for _, row in df.iterrows():
            rows.append(
                RegistryServer_pb2.TabularRow(
                    values=[json.dumps(v, default=str) for v in row.tolist()]
                )
            )

        return RegistryServer_pb2.GetDatasetDataResponse(
            columns=columns,
            rows=rows,
            total_rows=len(df),
            sample_size=len(df),
        )

    def _saved_dataset_for_job_auth(self, name: str, project: str) -> SavedDataset:
        from feast.infra.offline_stores.file_source import SavedDatasetFileStorage

        try:
            return self.proxied_registry.get_saved_dataset(
                name=name, project=project, allow_cache=True
            )
        except FeastObjectNotFoundException:
            return SavedDataset(
                name=name,
                features=[],
                join_keys=[],
                storage=SavedDatasetFileStorage(path=""),
            )

    def _assert_dataset_job_describe(self, name: str, project: str) -> None:
        sm = get_security_manager()
        project_token = None
        if sm is not None and project:
            project_token = sm.set_current_project(project)
        try:
            assert_permissions(
                resource=self._saved_dataset_for_job_auth(name, project),
                actions=[AuthzedAction.DESCRIBE],
            )
        finally:
            if sm is not None and project_token is not None:
                sm.reset_current_project(project_token)

    def GetDatasetJobStatus(
        self,
        request: RegistryServer_pb2.GetDatasetJobStatusRequest,
        context,
    ):
        from feast.dataset_job_manager import get_dataset_job_manager

        job_manager = get_dataset_job_manager()
        job = job_manager.get_job(request.job_id)
        if not job:
            raise FeastObjectNotFoundException(
                f"Dataset job '{request.job_id}' not found"
            )

        self._assert_dataset_job_describe(job.name, job.project)

        return RegistryServer_pb2.GetDatasetJobStatusResponse(
            job_id=job.job_id,
            dataset_name=job.name,
            project=job.project,
            status=job.status.value,
            created_at=job.created_at or "",
            completed_at=job.completed_at or "",
            error=job.error or "",
        )

    def ListDatasetJobs(
        self,
        request: RegistryServer_pb2.ListDatasetJobsRequest,
        context,
    ):
        from feast.dataset_job_manager import JobStatus as JS
        from feast.dataset_job_manager import get_dataset_job_manager

        job_manager = get_dataset_job_manager()
        status_filter = None
        if request.status_filter:
            try:
                status_filter = JS(request.status_filter)
            except ValueError:
                pass

        jobs = job_manager.list_jobs(
            project=request.project or None, status=status_filter
        )

        permitted_jobs = []
        for j in jobs:
            try:
                self._assert_dataset_job_describe(j.name, j.project)
                permitted_jobs.append(j)
            except Exception:
                continue

        job_responses = []
        for j in permitted_jobs:
            job_responses.append(
                RegistryServer_pb2.GetDatasetJobStatusResponse(
                    job_id=j.job_id,
                    dataset_name=j.name,
                    project=j.project,
                    status=j.status.value,
                    created_at=j.created_at or "",
                    completed_at=j.completed_at or "",
                    error=j.error or "",
                )
            )

        return RegistryServer_pb2.ListDatasetJobsResponse(jobs=job_responses)

    def ApplyValidationReference(
        self, request: RegistryServer_pb2.ApplyValidationReferenceRequest, context
    ):
        # Authorize against metadata only: from_proto() dill-loads the profiler,
        # so building the full object before the permission check would run
        # caller-supplied code pre-authorization.
        validation_reference_meta = ValidationReference.from_proto(
            request.validation_reference, skip_udf=True
        )
        assert_permissions_to_update(
            resource=validation_reference_meta,
            getter=self.proxied_registry.get_validation_reference,
            project=request.project,
        )

        validation_reference = ValidationReference.from_proto(
            request.validation_reference
        )
        self.proxied_registry.apply_validation_reference(
            validation_reference=validation_reference,
            project=request.project,
            commit=self._resolve_commit(request.commit),
        )

        return Empty()

    def GetValidationReference(
        self, request: RegistryServer_pb2.GetValidationReferenceRequest, context
    ):
        return assert_permissions(
            self.proxied_registry.get_validation_reference(
                name=request.name,
                project=request.project,
                allow_cache=request.allow_cache,
            ),
            actions=[AuthzedAction.DESCRIBE],
        ).to_proto()

    def ListValidationReferences(
        self, request: RegistryServer_pb2.ListValidationReferencesRequest, context
    ):
        paginated_validation_references, pagination_metadata = (
            apply_pagination_and_sorting(
                permitted_resources(
                    resources=cast(
                        list[FeastObject],
                        self.proxied_registry.list_validation_references(
                            project=request.project,
                            allow_cache=request.allow_cache,
                            tags=dict(request.tags),
                        ),
                    ),
                    actions=AuthzedAction.DESCRIBE,
                ),
                pagination=request.pagination,
                sorting=request.sorting,
            )
        )

        return RegistryServer_pb2.ListValidationReferencesResponse(
            validation_references=[
                validation_reference.to_proto()
                for validation_reference in paginated_validation_references
            ],
            pagination=pagination_metadata,
        )

    def DeleteValidationReference(
        self, request: RegistryServer_pb2.DeleteValidationReferenceRequest, context
    ):
        validation_reference = self.proxied_registry.get_validation_reference(
            name=request.name, project=request.project, allow_cache=False
        )
        assert_permissions(
            resource=validation_reference,
            actions=[AuthzedAction.DELETE],
        )
        self.proxied_registry.delete_validation_reference(
            name=request.name,
            project=request.project,
            commit=self._resolve_commit(request.commit),
        )
        return Empty()

    def ListProjectMetadata(
        self, request: RegistryServer_pb2.ListProjectMetadataRequest, context
    ):
        try:
            project = self.proxied_registry.get_project(
                name=request.project, allow_cache=True
            )
            assert_permissions(resource=project, actions=[AuthzedAction.DESCRIBE])
        except FeastObjectNotFoundException:
            pass
        return RegistryServer_pb2.ListProjectMetadataResponse(
            project_metadata=[
                project_metadata.to_proto()
                for project_metadata in self.proxied_registry.list_project_metadata(
                    project=request.project, allow_cache=request.allow_cache
                )
            ]
        )

    def ApplyMaterialization(
        self, request: RegistryServer_pb2.ApplyMaterializationRequest, context
    ):
        assert_permissions(
            resource=FeatureView.from_proto(request.feature_view, skip_udf=True),
            actions=[AuthzedAction.WRITE_ONLINE],
        )

        self.proxied_registry.apply_materialization(
            feature_view=FeatureView.from_proto(request.feature_view),
            project=request.project,
            start_date=datetime.fromtimestamp(
                request.start_date.seconds + request.start_date.nanos / 1e9,
                tz=timezone.utc,
            ),
            end_date=datetime.fromtimestamp(
                request.end_date.seconds + request.end_date.nanos / 1e9, tz=timezone.utc
            ),
            commit=self._resolve_commit(request.commit),
        )
        return Empty()

    def UpdateInfra(self, request: RegistryServer_pb2.UpdateInfraRequest, context):
        # Create-or-update so first remote apply can write infra for a new project.
        assert_permissions_to_update(
            resource=Project(name=request.project),
            getter=self.proxied_registry.get_project,
            project=request.project,
        )
        self.proxied_registry.update_infra(
            infra=Infra.from_proto(request.infra),
            project=request.project,
            commit=self._resolve_commit(request.commit),
        )
        return Empty()

    def GetInfra(self, request: RegistryServer_pb2.GetInfraRequest, context):
        # plan() calls get_infra before the project is created on a shared remote
        # registry. Mirror ListProjectMetadata: authorize when present, and for a
        # missing project require CREATE (or allow when auth is off).
        try:
            project = self.proxied_registry.get_project(
                name=request.project, allow_cache=True
            )
            assert_permissions(resource=project, actions=[AuthzedAction.DESCRIBE])
        except FeastObjectNotFoundException:
            assert_permissions(
                resource=Project(name=request.project),
                actions=[AuthzedAction.CREATE],
            )
        return self.proxied_registry.get_infra(
            project=request.project, allow_cache=request.allow_cache
        ).to_proto()

    def ApplyPermission(
        self, request: RegistryServer_pb2.ApplyPermissionRequest, context
    ):
        permission = cast(
            Permission,
            assert_permissions_to_update(
                resource=Permission.from_proto(request.permission),
                getter=self.proxied_registry.get_permission,
                project=request.project,
            ),
        )
        self.proxied_registry.apply_permission(
            permission=permission,
            project=request.project,
            commit=self._resolve_commit(request.commit),
        )
        return Empty()

    def GetPermission(self, request: RegistryServer_pb2.GetPermissionRequest, context):
        return assert_permissions(
            self.proxied_registry.get_permission(
                name=request.name,
                project=request.project,
                allow_cache=request.allow_cache,
            ),
            actions=[AuthzedAction.DESCRIBE],
        ).to_proto()

    def ListPermissions(
        self, request: RegistryServer_pb2.ListPermissionsRequest, context
    ):
        paginated_permissions, pagination_metadata = apply_pagination_and_sorting(
            permitted_resources(
                resources=cast(
                    list[FeastObject],
                    self.proxied_registry.list_permissions(
                        project=request.project,
                        allow_cache=request.allow_cache,
                        tags=dict(request.tags),
                    ),
                ),
                actions=AuthzedAction.DESCRIBE,
            ),
            pagination=request.pagination,
            sorting=request.sorting,
        )

        return RegistryServer_pb2.ListPermissionsResponse(
            permissions=[permission.to_proto() for permission in paginated_permissions],
            pagination=pagination_metadata,
        )

    def DeletePermission(
        self, request: RegistryServer_pb2.DeletePermissionRequest, context
    ):
        permission = self.proxied_registry.get_permission(
            name=request.name, project=request.project, allow_cache=False
        )
        assert_permissions(
            resource=permission,
            actions=[AuthzedAction.DELETE],
        )
        self.proxied_registry.delete_permission(
            name=request.name,
            project=request.project,
            commit=self._resolve_commit(request.commit),
        )

        return Empty()

    def ApplyProject(self, request: RegistryServer_pb2.ApplyProjectRequest, context):
        project = cast(
            Project,
            assert_permissions_to_update(
                resource=Project.from_proto(request.project),
                getter=self.proxied_registry.get_project,
                project=Project.from_proto(request.project).name,
            ),
        )
        self.proxied_registry.apply_project(
            project=project,
            commit=self._resolve_commit(request.commit),
        )
        return Empty()

    def GetProject(self, request: RegistryServer_pb2.GetProjectRequest, context):
        return assert_permissions(
            self.proxied_registry.get_project(
                name=request.name,
                allow_cache=request.allow_cache,
            ),
            actions=[AuthzedAction.DESCRIBE],
        ).to_proto()

    def ListProjects(self, request: RegistryServer_pb2.ListProjectsRequest, context):
        from feast.constants import PROTECTED_PROJECT_TAG

        projects = cast(
            list[Project],
            self.proxied_registry.list_projects(
                allow_cache=request.allow_cache,
                tags=dict(request.tags),
            ),
        )
        sm = get_security_manager()
        permitted_projects: list[FeastObject] = []
        for project in projects:
            project_token = (
                sm.set_current_project(project.name) if sm is not None else None
            )
            try:
                try:
                    permitted_projects.extend(
                        permitted_resources(
                            resources=[project], actions=AuthzedAction.DESCRIBE
                        )
                    )
                except FeastPermissionError:
                    # An unscoped project permission may raise instead of filtering.
                    continue
            finally:
                if sm is not None and project_token is not None:
                    sm.reset_current_project(project_token)

        # Exclude protected projects after RBAC check
        visible_projects = [
            p for p in permitted_projects if p.tags.get(PROTECTED_PROJECT_TAG) != "true"
        ]

        paginated_projects, pagination_metadata = apply_pagination_and_sorting(
            visible_projects,
            pagination=request.pagination,
            sorting=request.sorting,
        )

        return RegistryServer_pb2.ListProjectsResponse(
            projects=[project.to_proto() for project in paginated_projects],
            pagination=pagination_metadata,
        )

    def DeleteProject(self, request: RegistryServer_pb2.DeleteProjectRequest, context):
        project = self.proxied_registry.get_project(
            name=request.name, allow_cache=False
        )
        assert_permissions(
            resource=project,
            actions=[AuthzedAction.DELETE],
        )
        self.proxied_registry.delete_project(
            name=request.name, commit=self._resolve_commit(request.commit)
        )

        return Empty()

    def GetRegistryLineage(
        self, request: RegistryServer_pb2.GetRegistryLineageRequest, context
    ):
        try:
            project = self.proxied_registry.get_project(
                name=request.project, allow_cache=True
            )
            assert_permissions(resource=project, actions=[AuthzedAction.DESCRIBE])
        except FeastObjectNotFoundException:
            pass
        direct_relationships, indirect_relationships = (
            self.proxied_registry.get_registry_lineage(
                project=request.project,
                allow_cache=request.allow_cache,
                filter_object_type=request.filter_object_type,
                filter_object_name=request.filter_object_name,
            )
        )

        paginated_relationships, relationships_pagination = (
            apply_pagination_and_sorting(
                direct_relationships,
                pagination=request.pagination,
                sorting=request.sorting,
            )
        )

        paginated_indirect_relationships, indirect_relationships_pagination = (
            apply_pagination_and_sorting(
                indirect_relationships,
                pagination=request.pagination,
                sorting=request.sorting,
            )
        )

        return RegistryServer_pb2.GetRegistryLineageResponse(
            relationships=[rel.to_proto() for rel in paginated_relationships],
            indirect_relationships=[
                rel.to_proto() for rel in paginated_indirect_relationships
            ],
            relationships_pagination=relationships_pagination,
            indirect_relationships_pagination=indirect_relationships_pagination,
        )

    def GetObjectRelationships(
        self, request: RegistryServer_pb2.GetObjectRelationshipsRequest, context
    ):
        """Get relationships for a specific object."""
        try:
            project = self.proxied_registry.get_project(
                name=request.project, allow_cache=True
            )
            assert_permissions(resource=project, actions=[AuthzedAction.DESCRIBE])
        except FeastObjectNotFoundException:
            pass
        relationships = self.proxied_registry.get_object_relationships(
            project=request.project,
            object_type=request.object_type,
            object_name=request.object_name,
            include_indirect=request.include_indirect,
            allow_cache=request.allow_cache,
        )

        paginated_relationships, pagination_metadata = apply_pagination_and_sorting(
            relationships,
            pagination=request.pagination,
            sorting=request.sorting,
        )

        return RegistryServer_pb2.GetObjectRelationshipsResponse(
            relationships=[rel.to_proto() for rel in paginated_relationships],
            pagination=pagination_metadata,
        )

    def Commit(self, request, context):
        # Per-object mutations are authorized in Apply*/Delete* RPCs.
        # Requiring UPDATE on every project breaks shared-registry multi-tenant
        # commits (remote feastRef with different feastProjects). Require CREATE
        # or UPDATE on at least one project when auth is enabled instead.
        projects = cast(
            list[FeastObject],
            list(self.proxied_registry.list_projects(allow_cache=True)),
        )
        if projects and is_auth_necessary(get_security_manager()):
            can_update = permitted_resources(
                resources=projects, actions=AuthzedAction.UPDATE
            )
            can_create = permitted_resources(
                resources=projects, actions=AuthzedAction.CREATE
            )
            if not can_update and not can_create:
                raise FeastPermissionError(
                    "Not authorized to commit registry changes: "
                    "CREATE or UPDATE permission required on at least one project"
                )
        self.proxied_registry.commit()
        return Empty()

    def Refresh(self, request, context):
        # Use create-or-update authorization so first apply of a new project over
        # a remote registry can refresh before the project exists yet.
        assert_permissions_to_update(
            resource=Project(name=request.project),
            getter=self.proxied_registry.get_project,
            project=request.project,
        )
        self.proxied_registry.refresh(request.project)
        return Empty()

    def ListFeatures(self, request: RegistryServer_pb2.ListFeaturesRequest, context):
        """
        List all features in the registry, optionally filtered by project, feature_view, or name.
        """
        from feast.labeling.label_view import LabelView

        allow_cache = request.allow_cache if hasattr(request, "allow_cache") else True
        feature_views = self.proxied_registry.list_all_feature_views(
            project=request.project,
            allow_cache=allow_cache,
            skip_udf=True,
        )
        permitted_fvs = permitted_resources(
            resources=cast(list[FeastObject], feature_views),
            actions=AuthzedAction.DESCRIBE,
        )
        requested_kind = (
            request.kind if hasattr(request, "kind") and request.kind else ""
        )
        features = []
        for fv in permitted_fvs:
            fv_name = getattr(fv, "name", None)
            kind = "label" if isinstance(fv, LabelView) else "feature"
            if requested_kind and kind != requested_kind:
                continue
            for feature in getattr(fv, "features", []):
                if request.feature_view and fv_name != request.feature_view:
                    continue
                if request.name and feature.name != request.name:
                    continue
                owner = ""
                created_timestamp = None
                last_updated_timestamp = None

                if hasattr(fv, "spec") and hasattr(fv.spec, "owner"):
                    owner = getattr(fv.spec, "owner", "")

                if hasattr(fv, "meta"):
                    if hasattr(fv.meta, "created_timestamp"):
                        created_timestamp = fv.meta.created_timestamp
                    if hasattr(fv.meta, "last_updated_timestamp"):
                        last_updated_timestamp = fv.meta.last_updated_timestamp

                features.append(
                    Feature(
                        name=feature.name,
                        feature_view=fv_name if fv_name is not None else "",
                        type=str(feature.dtype)
                        if hasattr(feature, "dtype")
                        else str(feature.valueType),
                        description=getattr(feature, "description", ""),
                        owner=owner,
                        created_timestamp=created_timestamp,
                        last_updated_timestamp=last_updated_timestamp,
                        tags=getattr(feature, "tags", {}),
                        kind=kind,
                    )
                )
        paginated_features, pagination_metadata = apply_pagination_and_sorting(
            features,
            pagination=request.pagination if request.HasField("pagination") else None,
            sorting=request.sorting if request.HasField("sorting") else None,
        )
        return ListFeaturesResponse(
            features=paginated_features, pagination=pagination_metadata
        )

    def GetFeature(self, request: RegistryServer_pb2.GetFeatureRequest, context):
        """
        Get a single feature by project, feature_view, and name.
        """
        from feast.labeling.label_view import LabelView

        allow_cache = getattr(request, "allow_cache", True)
        feature_views = self.proxied_registry.list_all_feature_views(
            project=request.project,
            allow_cache=allow_cache,
        )
        permitted_fvs = permitted_resources(
            resources=cast(list[FeastObject], feature_views),
            actions=AuthzedAction.DESCRIBE,
        )
        for fv in permitted_fvs:
            fv_name = getattr(fv, "name", None)
            for feature in getattr(fv, "features", []):
                if fv_name == request.feature_view and feature.name == request.name:
                    owner = ""
                    created_timestamp = None
                    last_updated_timestamp = None

                    if hasattr(fv, "spec") and hasattr(fv.spec, "owner"):
                        owner = getattr(fv.spec, "owner", "")

                    if hasattr(fv, "meta"):
                        if hasattr(fv.meta, "created_timestamp"):
                            created_timestamp = fv.meta.created_timestamp
                        if hasattr(fv.meta, "last_updated_timestamp"):
                            last_updated_timestamp = fv.meta.last_updated_timestamp

                    return Feature(
                        name=feature.name,
                        feature_view=fv_name if fv_name is not None else "",
                        type=str(feature.dtype)
                        if hasattr(feature, "dtype")
                        else str(feature.valueType),
                        description=getattr(feature, "description", ""),
                        owner=owner,
                        created_timestamp=created_timestamp,
                        last_updated_timestamp=last_updated_timestamp,
                        tags=getattr(feature, "tags", {}),
                        kind="label" if isinstance(fv, LabelView) else "feature",
                    )
        raise FeastObjectNotFoundException(
            f"Feature {request.name} not found in feature view {request.feature_view} in project {request.project}"
        )


def _sync_protected_project_tag(store: FeatureStore):
    """Sync the protected project tag based on FEAST_PROTECTED_PROJECT env var.

    When FEAST_PROTECTED_PROJECT=true, tags the project as protected in the
    shared registry. When the env var is absent or false, removes the tag
    if it was previously set — allowing temporary protection that can be
    reversed by removing the annotation from the FeatureStore CR.
    """
    import os

    from feast.constants import FEAST_PROTECTED_PROJECT_ENV, PROTECTED_PROJECT_TAG

    should_protect = os.environ.get(FEAST_PROTECTED_PROJECT_ENV, "").lower() == "true"

    try:
        existing = store.registry.get_project(name=store.project, allow_cache=False)
    except Exception:
        if should_protect:
            from feast.project import Project

            project = Project(
                name=store.project,
                tags={PROTECTED_PROJECT_TAG: "true"},
            )
            store.registry.apply_project(project, commit=True)
            logger.info(
                "Tagged project '%s' as protected (%s=true)",
                store.project,
                PROTECTED_PROJECT_TAG,
            )
        return

    is_protected = existing.tags.get(PROTECTED_PROJECT_TAG) == "true"

    if should_protect and not is_protected:
        existing.tags[PROTECTED_PROJECT_TAG] = "true"
        store.registry.apply_project(existing, commit=True)
        logger.info(
            "Tagged project '%s' as protected (%s=true)",
            store.project,
            PROTECTED_PROJECT_TAG,
        )
    elif not should_protect and is_protected:
        del existing.tags[PROTECTED_PROJECT_TAG]
        store.registry.apply_project(existing, commit=True)
        logger.info(
            "Removed protected tag from project '%s'",
            store.project,
        )


def start_server(
    store: FeatureStore,
    port: int,
    wait_for_termination: bool = True,
    tls_key_path: str = "",
    tls_cert_path: str = "",
):
    _sync_protected_project_tag(store)

    auth_manager_type = str_to_auth_manager_type(store.config.auth_config.type)
    init_security_manager(auth_type=auth_manager_type, fs=store)
    init_auth_manager(
        auth_type=auth_manager_type,
        server_type=ServerType.GRPC,
        auth_config=store.config.auth_config,
    )

    server = grpc.server(
        futures.ThreadPoolExecutor(max_workers=10),
        interceptors=_grpc_interceptors(auth_manager_type),
    )
    RegistryServer_pb2_grpc.add_RegistryServerServicer_to_server(
        RegistryServer(store.registry, store=store), server
    )
    # Add health check service to server
    health_servicer = health.HealthServicer()
    health_pb2_grpc.add_HealthServicer_to_server(health_servicer, server)
    health_servicer.set("", health_pb2.HealthCheckResponse.SERVING)

    service_names_available_for_reflection = (
        RegistryServer_pb2.DESCRIPTOR.services_by_name["RegistryServer"].full_name,
        health_pb2.DESCRIPTOR.services_by_name["Health"].full_name,
        reflection.SERVICE_NAME,
    )
    reflection.enable_server_reflection(service_names_available_for_reflection, server)

    if tls_cert_path and tls_key_path:
        with (
            open(tls_cert_path, "rb") as cert_file,
            open(tls_key_path, "rb") as key_file,
        ):
            certificate_chain = cert_file.read()
            private_key = key_file.read()
            server_credentials = grpc.ssl_server_credentials(
                ((private_key, certificate_chain),)
            )
        logger.info("Starting grpc registry server in TLS(SSL) mode")
        server.add_secure_port(f"[::]:{port}", server_credentials)
    else:
        logger.info("Starting grpc registry server in non-TLS(SSL) mode")
        server.add_insecure_port(f"[::]:{port}")
    server.start()
    if wait_for_termination:
        logger.info(f"Grpc server started at localhost:{port}")
        server.wait_for_termination()
    else:
        return server


def _grpc_interceptors(
    auth_type: AuthManagerType,
) -> Optional[list[grpc.ServerInterceptor]]:
    """
    A list of the interceptors for the registry server.

    Args:
        auth_type: The type of authorization manager, from the feature store configuration.

    Returns:
        list[grpc.ServerInterceptor]: Optional list of interceptors. If the authorization type is set to `NONE`, it returns `None`.
    """
    if auth_type == AuthManagerType.NONE:
        return [ErrorInterceptor()]

    return [AuthInterceptor(), ErrorInterceptor()]
