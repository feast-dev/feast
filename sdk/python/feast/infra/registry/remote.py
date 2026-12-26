import json
import os
import weakref
from datetime import datetime
from pathlib import Path
from typing import Any, List, Optional, Union

import grpc
from google.protobuf.empty_pb2 import Empty
from google.protobuf.timestamp_pb2 import Timestamp
from pydantic import StrictStr, field_validator

from feast.base_feature_view import BaseFeatureView
from feast.data_source import DataSource
from feast.entity import Entity
from feast.feature_service import FeatureService
from feast.feature_view import FeatureView
from feast.infra.infra_object import Infra
from feast.infra.registry.base_registry import BaseRegistry
from feast.labeling.label_view import LabelView
from feast.on_demand_feature_view import OnDemandFeatureView
from feast.permissions.auth_model import AuthConfig, NoAuthConfig
from feast.permissions.client.grpc_client_auth_interceptor import (
    GrpcClientAuthHeaderInterceptor,
)
from feast.permissions.permission import Permission
from feast.project import Project
from feast.project_metadata import ProjectMetadata
from feast.protos.feast.core.Registry_pb2 import Registry as RegistryProto
from feast.protos.feast.registry import RegistryServer_pb2, RegistryServer_pb2_grpc
from feast.repo_config import RegistryConfig
from feast.saved_dataset import SavedDataset, ValidationReference
from feast.stream_feature_view import StreamFeatureView


def extract_base_feature_view(
    any_feature_view: RegistryServer_pb2.AnyFeatureView,
) -> BaseFeatureView:
    from feast.labeling.label_view import LabelView

    feature_view_type = any_feature_view.WhichOneof("any_feature_view")
    feature_view: BaseFeatureView
    if feature_view_type == "feature_view":
        feature_view = FeatureView.from_proto(any_feature_view.feature_view)
    elif feature_view_type == "on_demand_feature_view":
        feature_view = OnDemandFeatureView.from_proto(
            any_feature_view.on_demand_feature_view
        )
    elif feature_view_type == "stream_feature_view":
        feature_view = StreamFeatureView.from_proto(
            any_feature_view.stream_feature_view
        )
    elif feature_view_type == "label_view":
        feature_view = LabelView.from_proto(any_feature_view.label_view)
    else:
        raise ValueError(
            f"Unexpected feature view type in AnyFeatureView: {feature_view_type}"
        )

    return feature_view


class RemoteRegistryConfig(RegistryConfig):
    registry_type: StrictStr = "remote"
    """ str: Provider name or a class name that implements Registry."""

    path: StrictStr = ""
    """ str: Path to metadata store.
    If registry_type is 'remote', then this is a URL for registry server """

    cert: StrictStr = ""
    """ str: Path to the public certificate when the registry server starts in TLS(SSL) mode. This may be needed if the registry server started with a self-signed certificate, typically this file ends with `*.crt`, `*.cer`, or `*.pem`.
    If registry_type is 'remote', then this configuration is needed to connect to remote registry server in TLS mode. If the remote registry started in non-tls mode then this configuration is not needed."""

    is_tls: bool = False
    """     bool: Set to `True` if you plan to connect to a registry server running in TLS (SSL) mode.
    If you are planning to add the public certificate as part of the trust store instead of passing it as a `cert` parameters then setting this field to `True` is mandatory.
    """

    client_cert: StrictStr = ""
    """ str: Path to the client certificate for mTLS (mutual TLS) authentication.
    Required when connecting to a server that enforces mutual TLS.
    Must be provided together with `client_key`.
    Typically this file ends with `*.crt` or `*.pem`. """

    client_key: StrictStr = ""
    """ str: Path to the client private key for mTLS (mutual TLS) authentication.
    Must be provided together with `client_cert`.
    Typically this file ends with `*.key` or `*.pem`. """

    authority: StrictStr = ""
    """ str: Override the gRPC :authority header for TLS connections.
    Required when the connection address differs from the service hostname,
    e.g. when connecting through a tunnel or proxy for local development. """

    timeout: Optional[float] = None
    """ float: Timeout in seconds for registry gRPC calls. Must be strictly positive. """

    keepalive_time_ms: Optional[int] = None
    """ int: Period in milliseconds after which a keepalive ping is sent on the transport. Must be strictly positive. """

    keepalive_timeout_ms: Optional[int] = None
    """ int: Timeout in milliseconds for keepalive ping acknowledgement. Must be strictly positive. """

    keepalive_permit_without_calls: Optional[bool] = None
    """ bool: Allow keepalive pings when there are no in-flight RPCs. """

    @field_validator("timeout", "keepalive_time_ms", "keepalive_timeout_ms")
    @classmethod
    def validate_positive_values(cls, v: Optional[float]) -> Optional[float]:
        if v is not None and v <= 0:
            raise ValueError("value must be strictly positive (> 0)")
        return v


class RemoteRegistry(BaseRegistry):
    def __init__(
        self,
        registry_config: Union[RegistryConfig, RemoteRegistryConfig],
        project: str,
        repo_path: Optional[Path],
        auth_config: AuthConfig = NoAuthConfig(),
    ):
        self.auth_config = auth_config
        assert isinstance(registry_config, RemoteRegistryConfig)
        self.serve_features_while_materializing = (
            registry_config.serve_features_while_materializing
        )
        self.channel = self._create_grpc_channel(registry_config)
        weakref.finalize(self, self.channel.close)

        auth_header_interceptor = GrpcClientAuthHeaderInterceptor(
            auth_config, timeout=registry_config.timeout
        )
        self.channel = grpc.intercept_channel(self.channel, auth_header_interceptor)
        self.stub = RegistryServer_pb2_grpc.RegistryServerStub(self.channel)

    def _create_grpc_channel(self, registry_config):
        assert isinstance(registry_config, RemoteRegistryConfig)

        options = []
        if registry_config.authority:
            options.append(("grpc.default_authority", registry_config.authority))
        if registry_config.keepalive_time_ms is not None:
            options.append(
                ("grpc.keepalive_time_ms", registry_config.keepalive_time_ms)
            )
        if registry_config.keepalive_timeout_ms is not None:
            options.append(
                ("grpc.keepalive_timeout_ms", registry_config.keepalive_timeout_ms)
            )
        if registry_config.keepalive_permit_without_calls is not None:
            options.append(
                (
                    "grpc.keepalive_permit_without_calls",
                    1 if registry_config.keepalive_permit_without_calls else 0,
                )
            )

        if registry_config.cert or registry_config.is_tls:
            cafile = (
                registry_config.cert
                or os.getenv("SSL_CERT_FILE")
                or os.getenv("REQUESTS_CA_BUNDLE")
            )
            if not cafile:
                raise EnvironmentError(
                    "SSL_CERT_FILE or REQUESTS_CA_BUNDLE environment variable must be set to use secure TLS or set the cert parameter in feature_Store.yaml file under remote registry configuration."
                )
            if (registry_config.client_cert and not registry_config.client_key) or (
                not registry_config.client_cert and registry_config.client_key
            ):
                raise ValueError(
                    "Both client_cert and client_key must be provided for mTLS. "
                    "Only one was set in the remote registry configuration."
                )

            with open(cafile, "rb") as cert_file:
                trusted_certs = cert_file.read()
            private_key: Optional[bytes] = None
            certificate_chain: Optional[bytes] = None
            if registry_config.client_cert and registry_config.client_key:
                with open(registry_config.client_key, "rb") as key_file:
                    private_key = key_file.read()
                with open(registry_config.client_cert, "rb") as cert_file:
                    certificate_chain = cert_file.read()
            tls_credentials = grpc.ssl_channel_credentials(
                root_certificates=trusted_certs,
                private_key=private_key,
                certificate_chain=certificate_chain,
            )

            return grpc.secure_channel(
                registry_config.path, tls_credentials, options=options
            )
        else:
            # Create an insecure gRPC channel
            return grpc.insecure_channel(registry_config.path, options=options)

    def close(self):
        if self.channel:
            self.channel.close()

    def apply_entity(self, entity: Entity, project: str, commit: bool = True):
        request = RegistryServer_pb2.ApplyEntityRequest(
            entity=entity.to_proto(), project=project, commit=commit
        )
        self.stub.ApplyEntity(request)

    def delete_entity(self, name: str, project: str, commit: bool = True):
        request = RegistryServer_pb2.DeleteEntityRequest(
            name=name, project=project, commit=commit
        )
        self.stub.DeleteEntity(request)

    def get_entity(self, name: str, project: str, allow_cache: bool = False) -> Entity:
        request = RegistryServer_pb2.GetEntityRequest(
            name=name, project=project, allow_cache=allow_cache
        )
        response = self.stub.GetEntity(request)
        return Entity.from_proto(response)

    def list_entities(
        self,
        project: str,
        allow_cache: bool = False,
        tags: Optional[dict[str, str]] = None,
    ) -> List[Entity]:
        request = RegistryServer_pb2.ListEntitiesRequest(
            project=project, allow_cache=allow_cache, tags=tags
        )
        response = self.stub.ListEntities(request)
        return [Entity.from_proto(entity) for entity in response.entities]

    def apply_data_source(
        self, data_source: DataSource, project: str, commit: bool = True
    ):
        request = RegistryServer_pb2.ApplyDataSourceRequest(
            data_source=data_source.to_proto(), project=project, commit=commit
        )
        self.stub.ApplyDataSource(request)

    def delete_data_source(self, name: str, project: str, commit: bool = True):
        request = RegistryServer_pb2.DeleteDataSourceRequest(
            name=name, project=project, commit=commit
        )
        self.stub.DeleteDataSource(request)

    def get_data_source(
        self, name: str, project: str, allow_cache: bool = False
    ) -> DataSource:
        request = RegistryServer_pb2.GetDataSourceRequest(
            name=name, project=project, allow_cache=allow_cache
        )
        response = self.stub.GetDataSource(request)
        return DataSource.from_proto(response)

    def list_data_sources(
        self,
        project: str,
        allow_cache: bool = False,
        tags: Optional[dict[str, str]] = None,
    ) -> List[DataSource]:
        request = RegistryServer_pb2.ListDataSourcesRequest(
            project=project, allow_cache=allow_cache, tags=tags
        )
        response = self.stub.ListDataSources(request)
        return [
            DataSource.from_proto(data_source) for data_source in response.data_sources
        ]

    def apply_feature_service(
        self, feature_service: FeatureService, project: str, commit: bool = True
    ):
        request = RegistryServer_pb2.ApplyFeatureServiceRequest(
            feature_service=feature_service.to_proto(), project=project, commit=commit
        )
        self.stub.ApplyFeatureService(request)

    def delete_feature_service(self, name: str, project: str, commit: bool = True):
        request = RegistryServer_pb2.DeleteFeatureServiceRequest(
            name=name, project=project, commit=commit
        )
        self.stub.DeleteFeatureService(request)

    def get_feature_service(
        self, name: str, project: str, allow_cache: bool = False
    ) -> FeatureService:
        request = RegistryServer_pb2.GetFeatureServiceRequest(
            name=name, project=project, allow_cache=allow_cache
        )
        response = self.stub.GetFeatureService(request)
        return FeatureService.from_proto(response)

    def list_feature_services(
        self,
        project: str,
        allow_cache: bool = False,
        tags: Optional[dict[str, str]] = None,
    ) -> List[FeatureService]:
        request = RegistryServer_pb2.ListFeatureServicesRequest(
            project=project, allow_cache=allow_cache, tags=tags
        )
        response = self.stub.ListFeatureServices(request)
        return [
            FeatureService.from_proto(feature_service)
            for feature_service in response.feature_services
        ]

    def apply_feature_view(
        self,
        feature_view: BaseFeatureView,
        project: str,
        commit: bool = True,
        no_promote: bool = False,
    ):
        if isinstance(feature_view, LabelView):
            arg_name = "label_view"
        elif isinstance(feature_view, StreamFeatureView):
            arg_name = "stream_feature_view"
        elif isinstance(feature_view, FeatureView):
            arg_name = "feature_view"
        elif isinstance(feature_view, OnDemandFeatureView):
            arg_name = "on_demand_feature_view"
        else:
            raise ValueError(f"Unexpected feature view type: {type(feature_view)}")

        request = RegistryServer_pb2.ApplyFeatureViewRequest(
            feature_view=(
                feature_view.to_proto() if arg_name == "feature_view" else None
            ),
            stream_feature_view=(
                feature_view.to_proto() if arg_name == "stream_feature_view" else None
            ),
            on_demand_feature_view=(
                feature_view.to_proto()
                if arg_name == "on_demand_feature_view"
                else None
            ),
            label_view=(feature_view.to_proto() if arg_name == "label_view" else None),
            project=project,
            commit=commit,
        )

        self.stub.ApplyFeatureView(request)

    def delete_feature_view(self, name: str, project: str, commit: bool = True):
        request = RegistryServer_pb2.DeleteFeatureViewRequest(
            name=name, project=project, commit=commit
        )
        self.stub.DeleteFeatureView(request)

    def get_stream_feature_view(
        self, name: str, project: str, allow_cache: bool = False
    ) -> StreamFeatureView:
        request = RegistryServer_pb2.GetStreamFeatureViewRequest(
            name=name, project=project, allow_cache=allow_cache
        )
        response = self.stub.GetStreamFeatureView(request)
        return StreamFeatureView.from_proto(response)

    def list_stream_feature_views(
        self,
        project: str,
        allow_cache: bool = False,
        tags: Optional[dict[str, str]] = None,
        skip_udf: bool = False,
    ) -> List[StreamFeatureView]:
        request = RegistryServer_pb2.ListStreamFeatureViewsRequest(
            project=project, allow_cache=allow_cache, tags=tags
        )
        response = self.stub.ListStreamFeatureViews(request)
        return [
            StreamFeatureView.from_proto(stream_feature_view)
            for stream_feature_view in response.stream_feature_views
        ]

    def get_on_demand_feature_view(
        self, name: str, project: str, allow_cache: bool = False
    ) -> OnDemandFeatureView:
        request = RegistryServer_pb2.GetOnDemandFeatureViewRequest(
            name=name, project=project, allow_cache=allow_cache
        )
        response = self.stub.GetOnDemandFeatureView(request)
        return OnDemandFeatureView.from_proto(response)

    def list_on_demand_feature_views(
        self,
        project: str,
        allow_cache: bool = False,
        tags: Optional[dict[str, str]] = None,
        skip_udf: bool = False,
    ) -> List[OnDemandFeatureView]:
        request = RegistryServer_pb2.ListOnDemandFeatureViewsRequest(
            project=project, allow_cache=allow_cache, tags=tags
        )
        response = self.stub.ListOnDemandFeatureViews(request)
        return [
            OnDemandFeatureView.from_proto(on_demand_feature_view)
            for on_demand_feature_view in response.on_demand_feature_views
        ]

    def get_label_view(
        self, name: str, project: str, allow_cache: bool = False
    ) -> LabelView:
        request = RegistryServer_pb2.GetLabelViewRequest(
            name=name, project=project, allow_cache=allow_cache
        )
        response = self.stub.GetLabelView(request)
        return LabelView.from_proto(response)

    def list_label_views(
        self,
        project: str,
        allow_cache: bool = False,
        tags: Optional[dict[str, str]] = None,
    ) -> List[LabelView]:
        request = RegistryServer_pb2.ListLabelViewsRequest(
            project=project, allow_cache=allow_cache, tags=tags
        )
        response = self.stub.ListLabelViews(request)
        return [LabelView.from_proto(label_view) for label_view in response.label_views]

    def delete_label_view(self, name: str, project: str, commit: bool = True):
        self.delete_feature_view(name, project, commit)

    def get_any_feature_view(
        self, name: str, project: str, allow_cache: bool = False
    ) -> BaseFeatureView:
        request = RegistryServer_pb2.GetAnyFeatureViewRequest(
            name=name, project=project, allow_cache=allow_cache
        )

        response: RegistryServer_pb2.GetAnyFeatureViewResponse = (
            self.stub.GetAnyFeatureView(request)
        )
        any_feature_view = response.any_feature_view
        return extract_base_feature_view(any_feature_view)

    def list_all_feature_views(
        self,
        project: str,
        allow_cache: bool = False,
        tags: Optional[dict[str, str]] = None,
        skip_udf: bool = False,
        updated_since: Optional[datetime] = None,
    ) -> List[BaseFeatureView]:
        updated_since_proto = None
        if updated_since is not None:
            ts = Timestamp()
            ts.FromDatetime(updated_since)
            updated_since_proto = ts
        request = RegistryServer_pb2.ListAllFeatureViewsRequest(
            project=project,
            allow_cache=allow_cache,
            tags=tags,
            updated_since=updated_since_proto,
        )

        response: RegistryServer_pb2.ListAllFeatureViewsResponse = (
            self.stub.ListAllFeatureViews(request)
        )
        return [
            extract_base_feature_view(any_feature_view)
            for any_feature_view in response.feature_views
        ]

    def get_feature_view(
        self, name: str, project: str, allow_cache: bool = False
    ) -> FeatureView:
        request = RegistryServer_pb2.GetFeatureViewRequest(
            name=name, project=project, allow_cache=allow_cache
        )
        response = self.stub.GetFeatureView(request)
        return FeatureView.from_proto(response)

    def list_feature_views(
        self,
        project: str,
        allow_cache: bool = False,
        tags: Optional[dict[str, str]] = None,
        skip_udf: bool = False,
    ) -> List[FeatureView]:
        request = RegistryServer_pb2.ListFeatureViewsRequest(
            project=project, allow_cache=allow_cache, tags=tags
        )
        response = self.stub.ListFeatureViews(request)

        return [
            FeatureView.from_proto(feature_view)
            for feature_view in response.feature_views
        ]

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

        start_date_timestamp = Timestamp()
        end_date_timestamp = Timestamp()
        start_date_timestamp.FromDatetime(start_date)
        end_date_timestamp.FromDatetime(end_date)

        # TODO: for this to work for stream feature views, ApplyMaterializationRequest needs to be updated
        request = RegistryServer_pb2.ApplyMaterializationRequest(
            feature_view=feature_view.to_proto(),
            project=project,
            start_date=start_date_timestamp,
            end_date=end_date_timestamp,
            commit=commit,
        )
        self.stub.ApplyMaterialization(request)

    def apply_saved_dataset(
        self,
        saved_dataset: SavedDataset,
        project: str,
        commit: bool = True,
    ):
        request = RegistryServer_pb2.ApplySavedDatasetRequest(
            saved_dataset=saved_dataset.to_proto(), project=project, commit=commit
        )
        self.stub.ApplySavedDataset(request)

    def delete_saved_dataset(self, name: str, project: str, commit: bool = True):
        request = RegistryServer_pb2.DeleteSavedDatasetRequest(
            name=name, project=project, commit=commit
        )
        self.stub.DeleteSavedDataset(request)

    def get_saved_dataset(
        self, name: str, project: str, allow_cache: bool = False
    ) -> SavedDataset:
        request = RegistryServer_pb2.GetSavedDatasetRequest(
            name=name, project=project, allow_cache=allow_cache
        )
        response = self.stub.GetSavedDataset(request)
        return SavedDataset.from_proto(response)

    def get_saved_dataset_by_uuid(
        self, asset_uuid: str, project: str, allow_cache: bool = False
    ) -> SavedDataset:
        request = RegistryServer_pb2.GetSavedDatasetByUuidRequest(
            uuid=asset_uuid, project=project, allow_cache=allow_cache
        )
        response = self.stub.GetSavedDatasetByUuid(request)
        return SavedDataset.from_proto(response)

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
        request = RegistryServer_pb2.ListSavedDatasetsRequest(
            project=project,
            allow_cache=allow_cache,
            tags=tags,
            namespace=namespace or "",
            collection=collection or "",
            asset_type=asset_type or "",
            storage_format=format or "",
        )
        response = self.stub.ListSavedDatasets(request)
        datasets = [
            SavedDataset.from_proto(saved_dataset)
            for saved_dataset in response.saved_datasets
        ]
        # Keep client-side filters so upgraded clients still work against older
        # registry servers that accept ListSavedDatasets but ignore proto
        # fields 8/9 (asset_type / storage_format).
        if asset_type is not None:
            datasets = [d for d in datasets if d.asset_type == asset_type]
        if format is not None:
            datasets = [d for d in datasets if d.format == format]
        return datasets

    def list_saved_datasets_by_label(
        self, project: str, label: str, allow_cache: bool = False
    ) -> List[SavedDataset]:
        request = RegistryServer_pb2.ListSavedDatasetsByLabelRequest(
            project=project,
            label=label,
            allow_cache=allow_cache,
        )
        response = self.stub.ListSavedDatasetsByLabel(request)
        return [
            SavedDataset.from_proto(saved_dataset)
            for saved_dataset in response.saved_datasets
        ]

    def apply_validation_reference(
        self,
        validation_reference: ValidationReference,
        project: str,
        commit: bool = True,
    ):
        request = RegistryServer_pb2.ApplyValidationReferenceRequest(
            validation_reference=validation_reference.to_proto(),
            project=project,
            commit=commit,
        )
        self.stub.ApplyValidationReference(request)

    def delete_validation_reference(self, name: str, project: str, commit: bool = True):
        request = RegistryServer_pb2.DeleteValidationReferenceRequest(
            name=name, project=project, commit=commit
        )
        self.stub.DeleteValidationReference(request)

    def get_validation_reference(
        self, name: str, project: str, allow_cache: bool = False
    ) -> ValidationReference:
        request = RegistryServer_pb2.GetValidationReferenceRequest(
            name=name, project=project, allow_cache=allow_cache
        )
        response = self.stub.GetValidationReference(request)
        return ValidationReference.from_proto(response)

    def list_validation_references(
        self,
        project: str,
        allow_cache: bool = False,
        tags: Optional[dict[str, str]] = None,
    ) -> List[ValidationReference]:
        request = RegistryServer_pb2.ListValidationReferencesRequest(
            project=project, allow_cache=allow_cache, tags=tags
        )
        response = self.stub.ListValidationReferences(request)
        return [
            ValidationReference.from_proto(validation_reference)
            for validation_reference in response.validation_references
        ]

    def list_project_metadata(
        self, project: str, allow_cache: bool = False
    ) -> List[ProjectMetadata]:
        request = RegistryServer_pb2.ListProjectMetadataRequest(
            project=project, allow_cache=allow_cache
        )
        response = self.stub.ListProjectMetadata(request)
        return [ProjectMetadata.from_proto(pm) for pm in response.project_metadata]

    def update_infra(self, infra: Infra, project: str, commit: bool = True):
        request = RegistryServer_pb2.UpdateInfraRequest(
            infra=infra.to_proto(), project=project, commit=commit
        )
        self.stub.UpdateInfra(request)

    def get_infra(self, project: str, allow_cache: bool = False) -> Infra:
        request = RegistryServer_pb2.GetInfraRequest(
            project=project, allow_cache=allow_cache
        )
        response = self.stub.GetInfra(request)
        return Infra.from_proto(response)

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

    def apply_permission(
        self, permission: Permission, project: str, commit: bool = True
    ):
        permission_proto = permission.to_proto()
        permission_proto.spec.project = project

        request = RegistryServer_pb2.ApplyPermissionRequest(
            permission=permission_proto, project=project, commit=commit
        )
        self.stub.ApplyPermission(request)

    def delete_permission(self, name: str, project: str, commit: bool = True):
        request = RegistryServer_pb2.DeletePermissionRequest(
            name=name, project=project, commit=commit
        )
        self.stub.DeletePermission(request)

    def get_permission(
        self, name: str, project: str, allow_cache: bool = False
    ) -> Permission:
        request = RegistryServer_pb2.GetPermissionRequest(
            name=name, project=project, allow_cache=allow_cache
        )
        response = self.stub.GetPermission(request)

        return Permission.from_proto(response)

    def list_permissions(
        self,
        project: str,
        allow_cache: bool = False,
        tags: Optional[dict[str, str]] = None,
    ) -> List[Permission]:
        request = RegistryServer_pb2.ListPermissionsRequest(
            project=project, allow_cache=allow_cache, tags=tags
        )
        response = self.stub.ListPermissions(request)
        return [
            Permission.from_proto(permission) for permission in response.permissions
        ]

    def apply_project(
        self,
        project: Project,
        commit: bool = True,
    ):
        project_proto = project.to_proto()

        request = RegistryServer_pb2.ApplyProjectRequest(
            project=project_proto, commit=commit
        )
        self.stub.ApplyProject(request)

    def delete_project(
        self,
        name: str,
        commit: bool = True,
    ):
        request = RegistryServer_pb2.DeleteProjectRequest(name=name, commit=commit)
        self.stub.DeleteProject(request)

    def get_project(
        self,
        name: str,
        allow_cache: bool = False,
    ) -> Project:
        request = RegistryServer_pb2.GetProjectRequest(
            name=name, allow_cache=allow_cache
        )
        response = self.stub.GetProject(request)

        return Project.from_proto(response)

    def list_projects(
        self,
        allow_cache: bool = False,
        tags: Optional[dict[str, str]] = None,
    ) -> List[Project]:
        request = RegistryServer_pb2.ListProjectsRequest(
            allow_cache=allow_cache, tags=tags
        )
        response = self.stub.ListProjects(request)
        return [Project.from_proto(project) for project in response.projects]

    def get_project_metadata(self, project: str, key: str) -> Optional[str]:
        request = RegistryServer_pb2.ListProjectMetadataRequest(project=project)
        response = self.stub.ListProjectMetadata(request)
        for pm in response.project_metadata:
            if hasattr(pm, "custom_metadata") and key in pm.custom_metadata:
                return pm.custom_metadata[key]
            try:
                meta = json.loads(pm.project_uuid) if pm.project_uuid else {}
            except Exception:
                meta = {}
            if isinstance(meta, dict) and key in meta:
                return meta[key]
        return None

    def proto(self) -> RegistryProto:
        return self.stub.Proto(Empty())

    def commit(self):
        self.stub.Commit(Empty())

    def refresh(self, project: Optional[str] = None):
        request = RegistryServer_pb2.RefreshRequest(project=str(project))
        self.stub.Refresh(request)

    # Lineage operations
    def get_registry_lineage(
        self,
        project: str,
        allow_cache: bool = False,
        filter_object_type: Optional[str] = None,
        filter_object_name: Optional[str] = None,
    ) -> tuple[List[Any], List[Any]]:
        """Get complete registry lineage via remote registry server."""
        request = RegistryServer_pb2.GetRegistryLineageRequest(
            project=project,
            allow_cache=allow_cache,
            filter_object_type=filter_object_type or "",
            filter_object_name=filter_object_name or "",
        )
        response = self.stub.GetRegistryLineage(request)

        # Convert protobuf responses back to lineage objects
        from feast.lineage.registry_lineage import (
            EntityReference,
            EntityRelation,
            FeastObjectType,
        )

        relationships = []
        for rel_proto in response.relationships:
            relationships.append(
                EntityRelation(
                    source=EntityReference(
                        FeastObjectType(rel_proto.source.type), rel_proto.source.name
                    ),
                    target=EntityReference(
                        FeastObjectType(rel_proto.target.type), rel_proto.target.name
                    ),
                )
            )

        indirect_relationships = []
        for rel_proto in response.indirect_relationships:
            indirect_relationships.append(
                EntityRelation(
                    source=EntityReference(
                        FeastObjectType(rel_proto.source.type), rel_proto.source.name
                    ),
                    target=EntityReference(
                        FeastObjectType(rel_proto.target.type), rel_proto.target.name
                    ),
                )
            )

        return relationships, indirect_relationships

    def get_object_relationships(
        self,
        project: str,
        object_type: str,
        object_name: str,
        include_indirect: bool = False,
        allow_cache: bool = False,
    ) -> List[Any]:
        """Get relationships for a specific object via remote registry server."""
        request = RegistryServer_pb2.GetObjectRelationshipsRequest(
            project=project,
            object_type=object_type,
            object_name=object_name,
            include_indirect=include_indirect,
            allow_cache=allow_cache,
        )
        response = self.stub.GetObjectRelationships(request)

        # Convert protobuf responses back to lineage objects
        from feast.lineage.registry_lineage import (
            EntityReference,
            EntityRelation,
            FeastObjectType,
        )

        relationships = []
        for rel_proto in response.relationships:
            relationships.append(
                EntityRelation(
                    source=EntityReference(
                        FeastObjectType(rel_proto.source.type), rel_proto.source.name
                    ),
                    target=EntityReference(
                        FeastObjectType(rel_proto.target.type), rel_proto.target.name
                    ),
                )
            )

        return relationships

    def teardown(self):
        pass
