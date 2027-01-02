import copy
import hashlib
from datetime import datetime
from typing import TYPE_CHECKING, Dict, List, Optional, Union

from google.protobuf.json_format import MessageToJson
from typeguard import typechecked

from feast.base_feature_view import BaseFeatureView
from feast.errors import (
    FeastObjectNotFoundException,
    FeatureViewMissingDuringFeatureServiceInference,
    ModelVersionNotFoundException,
)
from feast.feature_logging import LoggingConfig
from feast.feature_view import FeatureView
from feast.feature_view_projection import FeatureViewProjection
from feast.field import Field
from feast.labeling.label_view import LabelView
from feast.on_demand_feature_view import OnDemandFeatureView
from feast.protos.feast.core.FeatureService_pb2 import (
    FeatureService as FeatureServiceProto,
)
from feast.protos.feast.core.FeatureService_pb2 import (
    FeatureServiceMeta as FeatureServiceMetaProto,
)
from feast.protos.feast.core.FeatureService_pb2 import (
    FeatureServiceSpec as FeatureServiceSpecProto,
)
from feast.protos.feast.core.FeatureService_pb2 import (
    ModelReference as ModelReferenceProto,
)
from feast.protos.feast.core.FeatureService_pb2 import (
    ModelVersionFeatures as ModelVersionFeaturesProto,
)
from feast.version_utils import parse_version

if TYPE_CHECKING:
    from feast.infra.registry.base_registry import BaseRegistry

# Model versions a model-backed service keeps requestable, so that servers still
# running an older model keep working while a new version rolls out.
MAX_MODEL_VERSIONS = 10


class FeatureService:
    """
    A feature service defines a logical group of features from one or more feature views.
    This group of features can be retrieved together during training or serving.

    Attributes:
        name: The unique name of the feature service.
        feature_view_projections: A list containing feature views and feature view
            projections, representing the features in the feature service.
        description: A human-readable description.
        tags: A dictionary of key-value pairs to store arbitrary metadata.
        owner: The owner of the feature service, typically the email of the primary
            maintainer.
        created_timestamp: The time when the feature service was created.
        last_updated_timestamp: The time when the feature service was last updated.
        model: Model registry URI (e.g. "models:/fraud@production") that defines the
            features, or None when they are listed in ``features``.
        current_model_version: The model version ``model`` resolved to at the last sync.
        model_versions: Projections of each synced model version, oldest sync first.
    """

    name: str
    _features: List[Union[FeatureView, OnDemandFeatureView, LabelView, str]]
    _pending_feature_refs: List[str]
    feature_view_projections: List[FeatureViewProjection]
    description: str
    tags: Dict[str, str]
    owner: str
    created_timestamp: Optional[datetime] = None
    last_updated_timestamp: Optional[datetime] = None
    logging_config: Optional[LoggingConfig] = None

    precompute_online: bool = False
    precompute_omit_names: bool = False

    model: Optional[str] = None
    current_model_version: Optional[str] = None
    model_versions: Dict[str, List[FeatureViewProjection]]

    # Set on copies whose own projections must be used as they are, even if the
    # registry holds a service with the same name.
    _detached: bool = False
    _selected_model_version: Optional[str] = None

    @typechecked
    def __init__(
        self,
        *,
        name: str,
        features: Optional[
            List[Union[FeatureView, OnDemandFeatureView, LabelView, str]]
        ] = None,
        tags: Optional[Dict[str, str]] = None,
        description: str = "",
        owner: str = "",
        logging_config: Optional[LoggingConfig] = None,
        precompute_online: bool = False,
        precompute_omit_names: bool = False,
        model: Optional[str] = None,
    ):
        """
        Creates a FeatureService object.

        Args:
            name: The unique name of the feature service.
            features: A list containing feature views, feature view projections,
                and/or string feature references, representing the features in
                the feature service. A string entry uses the same
                '<feature_view>[@<version>][:<feature>]' syntax accepted by
                ``get_historical_features``/``get_online_features`` — e.g.
                "driver_stats" (latest, all features), "driver_stats@v2"
                (pinned version, all features), or "driver_stats@v2:trips_today"
                (pinned version, single feature). String refs are resolved
                against the registry when the feature service is applied
                (``FeatureStore.apply``), so a historical version can be pinned
                without importing or reconstructing the underlying FeatureView
                object.
            description (optional): A human-readable description.
            tags (optional): A dictionary of key-value pairs to store arbitrary metadata.
            owner (optional): The owner of the feature view, typically the email of the
                primary maintainer.
            precompute_online (optional): When True, a pre-computed feature vector is
                maintained per entity for single-read online retrieval.
            model (optional): Model registry URI, e.g. "models:/fraud@production". The
                features are then read from the model instead of ``features``, on
                ``feast apply`` and ``FeatureStore.sync_model_feature_services``.
        """
        if model is None and features is None:
            raise ValueError(
                f"FeatureService '{name}' needs either 'features' or 'model'."
            )
        if model is not None and features:
            raise ValueError(
                f"FeatureService '{name}' takes its features from '{model}', so "
                f"'features' cannot be set too."
            )
        if model is not None and precompute_online:
            raise ValueError(
                f"FeatureService '{name}' cannot combine 'model' with "
                f"precompute_online: vectors are stored per service, not per model "
                f"version."
            )
        self.name = name
        self.model = model
        self.current_model_version = None
        self.model_versions = {}
        self._features = features or []
        self._pending_feature_refs = []
        self.feature_view_projections = []
        self.description = description
        self.tags = tags or {}
        self.owner = owner
        self.created_timestamp = None
        self.last_updated_timestamp = None
        self.logging_config = logging_config
        self.precompute_online = precompute_online
        self.precompute_omit_names = precompute_omit_names
        for feature_grouping in self._features:
            if isinstance(feature_grouping, str):
                # No registry at construction time; resolved in resolve_pending_refs.
                self._pending_feature_refs.append(feature_grouping)
            elif isinstance(feature_grouping, BaseFeatureView):
                # copy so we never mutate the source view's own projection.
                projection = copy.copy(feature_grouping.projection)
                # If the source feature view is version-pinned (e.g.
                # FeatureView(version="v2")), stamp that version onto the
                # projection so name_to_use() renders "fv@v2" and retrieval
                # resolves the pinned snapshot. The default version ("latest")
                # leaves version_tag as None, preserving existing behavior for
                # every unversioned feature service.
                fv_version = getattr(feature_grouping, "version", None)
                if projection.version_tag is None and fv_version:
                    is_latest, version_num = parse_version(fv_version)
                    if not is_latest:
                        projection.version_tag = version_num
                self.feature_view_projections.append(projection)

    def resolve_pending_refs(
        self,
        project: str,
        registry: "BaseRegistry",
        fvs_to_update: Optional[Dict[str, Union[FeatureView, BaseFeatureView]]] = None,
    ) -> None:
        """Resolve string feature refs (see ``__init__``) into projections.

        Called automatically by ``FeatureStore.apply``/``plan`` so the pin is
        baked into the applied service instead of re-resolved on every read.

        A version-pinned ref (``"fv@v2"``) always resolves from the registry's
        snapshot for that version, never from ``fvs_to_update`` (which only
        holds the batch's "latest" objects). An unversioned ref resolves from
        ``fvs_to_update`` first, else the promoted version.

        Raises:
            ValueError: If a ref names a feature not on the resolved view.
        """
        if not self._pending_feature_refs:
            return

        from feast.utils import _parse_feature_or_view_ref

        fvs_to_update = fvs_to_update or {}
        # Keep the original projections intact if a later ref fails to resolve.
        resolved: List[FeatureViewProjection] = []
        for ref in self._pending_feature_refs:
            fv_name, version_num, feature_name = _parse_feature_or_view_ref(ref)

            if version_num is not None:
                feature_view = registry.get_feature_view_by_version(
                    fv_name, project, version_num, allow_cache=False
                )
            elif fv_name in fvs_to_update:
                feature_view = fvs_to_update[fv_name]
            else:
                feature_view = registry.get_any_feature_view(
                    fv_name, project, allow_cache=False
                )

            # copy so we never mutate the source view's own projection.
            projection = copy.copy(feature_view.projection)
            if version_num is not None:
                projection.version_tag = version_num

            if feature_name is not None:
                matches = [f for f in projection.features if f.name == feature_name]
                if not matches:
                    raise ValueError(
                        f"Invalid feature reference '{ref}': feature "
                        f"'{feature_name}' not found on feature view '{fv_name}'."
                    )
                projection.features = matches

            resolved.append(projection)

        self.feature_view_projections.extend(resolved)
        self._pending_feature_refs = []

    def infer_features(
        self, fvs_to_update: Dict[str, Union[FeatureView, BaseFeatureView]]
    ):
        """
        Infers the features for the projections of this feature service, and updates this feature
        service in place.

        This method is necessary since feature services may rely on feature views which require
        feature inference.

        Args:
            fvs_to_update: A mapping of feature view names to corresponding feature views that
                contains all the feature views necessary to run inference.
        """
        # Mutate the stored projection, not feature_grouping.projection (decoupled
        # from it by copy in __init__), so inference lands on the serialized object.
        # Object groupings are appended in _features order (string refs added last),
        # so the k-th BaseFeatureView maps to the k-th stored projection.
        projection_index = 0
        for feature_grouping in self._features:
            if isinstance(feature_grouping, str):
                # Already resolved by resolve_pending_refs before inference.
                continue
            if isinstance(feature_grouping, BaseFeatureView):
                projection = self.feature_view_projections[projection_index]
                projection_index += 1

                if projection.desired_features:
                    # The projection wants to select a specific set of inferred features.
                    # Example: FeatureService(features=[fv[["inferred_feature"]]]), where
                    # 'fv' is a feature view that was defined without a schema.
                    if feature_grouping.name in fvs_to_update:
                        # First we validate that the selected features have actually been inferred.
                        desired_features = set(projection.desired_features)
                        actual_features = set(
                            [
                                f.name
                                for f in fvs_to_update[feature_grouping.name].features
                            ]
                        )
                        assert desired_features.issubset(actual_features)

                        # Then we extract the selected features and add them to the projection.
                        projection.features = []
                        for f in fvs_to_update[feature_grouping.name].features:
                            if f.name in desired_features:
                                projection.features.append(f)
                    else:
                        raise FeatureViewMissingDuringFeatureServiceInference(
                            feature_view_name=feature_grouping.name,
                            feature_service_name=self.name,
                        )

                    continue

                if projection.features:
                    # The projection has already selected features from a feature view with a
                    # known schema, so no action needs to be taken.
                    # Example: FeatureService(features=[fv[["existing_feature"]]]), where
                    # 'existing_feature' was defined as part of the schema of 'fv'.
                    # Example: FeatureService(features=[fv]), where 'fv' was defined with a schema.
                    continue

                # The projection wants to select all possible inferred features.
                # Example: FeatureService(features=[fv]), where 'fv' is a feature view that
                # was defined without a schema.
                if feature_grouping.name in fvs_to_update:
                    projection.features = fvs_to_update[feature_grouping.name].features
                else:
                    raise FeatureViewMissingDuringFeatureServiceInference(
                        feature_view_name=feature_grouping.name,
                        feature_service_name=self.name,
                    )
            else:
                raise ValueError(
                    f"The feature service {self.name} has been provided with an invalid type "
                    f'{type(feature_grouping)} as part of the "features" argument.)'
                )

    def set_model_version(
        self, version: str, projections: List[FeatureViewProjection]
    ) -> None:
        """Make *version* current, keeping earlier versions requestable."""
        self.model_versions.pop(version, None)
        self.model_versions[version] = projections
        for oldest in list(self.model_versions)[:-MAX_MODEL_VERSIONS]:
            del self.model_versions[oldest]
        self.current_model_version = version
        self.feature_view_projections = list(projections)

    def for_model_version(self, version: str) -> "FeatureService":
        """Return a copy of this service with the features of one model version.

        Raises:
            ModelVersionNotFoundException: If that version has not been synced.
        """
        if version not in self.model_versions:
            raise ModelVersionNotFoundException(
                self.name, version, list(self.model_versions)
            )
        selected = self._detached_copy(self.model_versions[version])
        selected._selected_model_version = version
        return selected

    def _detached_copy(
        self, projections: List[FeatureViewProjection]
    ) -> "FeatureService":
        detached = copy.copy(self)
        detached._features = list(self._features)
        detached._pending_feature_refs = list(self._pending_feature_refs)
        detached.feature_view_projections = [copy.copy(p) for p in projections]
        detached.model = None
        detached.current_model_version = None
        detached.model_versions = {}
        # Pre-computed vectors are looked up by service name, so they belong to
        # the applied service and not to this definition.
        detached.precompute_online = False
        detached._detached = True
        return detached

    def detach(self, registry: "BaseRegistry", project: str) -> "FeatureService":
        """Return a resolved copy that is used as is, without being applied."""
        if self._detached:
            return self
        detached = self._detached_copy(self.feature_view_projections)
        return detached.prepare_for_apply(registry, project, allow_cache=True)

    def prepare_for_apply(
        self,
        registry: "BaseRegistry",
        project: str,
        allow_cache: bool = False,
    ) -> "FeatureService":
        """
        Materialize feature view projections before registry apply.

        Uses the same FeatureService construction and ``infer_features`` path as
        ``FeatureStore.apply`` for SDK-defined services.

        When the service is already fully resolved (SDK path where _features is
        set and projections already have features populated via infer_features,
        OR the proto deserialization path where projections carry full dtype
        info), this is a no-op.
        """
        from feast.types import Invalid

        # Resolve string refs first; otherwise all([]) below treats an
        # unresolved service as fully resolved and serializes it empty.
        if self._pending_feature_refs:
            self.resolve_pending_refs(project, registry)

        if self._features and all(p.features for p in self.feature_view_projections):
            return self

        if (
            not self._features
            and self.feature_view_projections
            and all(
                p.features and all(f.dtype != Invalid for f in p.features)
                for p in self.feature_view_projections
            )
        ):
            return self

        fvs_to_update: Dict[str, Union[FeatureView, BaseFeatureView]] = {}

        if self._features:
            for feature_grouping in self._features:
                if isinstance(feature_grouping, BaseFeatureView):
                    fvs_to_update[feature_grouping.name] = (
                        registry.get_any_feature_view(
                            feature_grouping.name, project, allow_cache=allow_cache
                        )
                    )
            self.infer_features(fvs_to_update=fvs_to_update)
            return self

        resolved_features: List[
            Union[FeatureView, OnDemandFeatureView, LabelView, str]
        ] = []
        for projection in self.feature_view_projections:
            try:
                feature_view = registry.get_any_feature_view(
                    projection.name, project, allow_cache=allow_cache
                )
            except FeastObjectNotFoundException as exc:
                raise FeastObjectNotFoundException(
                    f"Feature view '{projection.name}' not found in project '{project}'"
                ) from exc

            if not isinstance(
                feature_view, (FeatureView, OnDemandFeatureView, LabelView)
            ):
                raise ValueError(
                    f"Cannot resolve projection for feature view '{projection.name}'"
                )

            fvs_to_update[feature_view.name] = feature_view
            features_by_name = {
                feature.name: feature for feature in feature_view.features
            }

            if self._projection_matches_registry_features(projection, features_by_name):
                resolved_features.append(feature_view.with_projection(projection))
            elif projection.desired_features:
                resolved_features.append(
                    feature_view[list(projection.desired_features)]
                )
            elif not projection.features:
                resolved_features.append(feature_view)
            else:
                resolved_features.append(
                    feature_view[[feature.name for feature in projection.features]]
                )

        prepared = FeatureService(
            name=self.name,
            features=resolved_features,
            tags=self.tags,
            description=self.description,
            owner=self.owner,
            logging_config=self.logging_config,
            precompute_online=self.precompute_online,
            precompute_omit_names=self.precompute_omit_names,
        )
        prepared.created_timestamp = self.created_timestamp
        prepared.last_updated_timestamp = self.last_updated_timestamp
        prepared.infer_features(fvs_to_update=fvs_to_update)

        self._features = prepared._features
        self.feature_view_projections = prepared.feature_view_projections
        return self

    @staticmethod
    def _projection_matches_registry_features(
        projection: FeatureViewProjection,
        features_by_name: Dict[str, Field],
    ) -> bool:
        if not projection.features:
            return False

        for feature in projection.features:
            if feature.name not in features_by_name:
                return False
            if feature != features_by_name[feature.name]:
                return False
        return True

    def __repr__(self):
        items = (f"{k} = {v}" for k, v in self.__dict__.items())
        return f"<{self.__class__.__name__}({', '.join(items)})>"

    def __str__(self):
        return str(MessageToJson(self.to_proto()))

    def __hash__(self):
        return hash(self.name)

    def precompute_feature_names(self) -> List[str]:
        """``<fv>__<feature>`` names in the order pre-computed vectors store values."""
        return [
            f"{projection.name_to_use()}__{feature.name}"
            for projection in self.feature_view_projections
            for feature in projection.features
        ]

    def precompute_schema_fingerprint(self) -> str:
        """Stable digest of :meth:`precompute_feature_names` for nameless vectors."""
        return hashlib.sha256(
            "\n".join(self.precompute_feature_names()).encode("utf-8")
        ).hexdigest()[:16]

    def __eq__(self, other):
        if not isinstance(other, FeatureService):
            return False

        if (
            self.name != other.name
            or self.description != other.description
            or self.tags != other.tags
            or self.owner != other.owner
            or self.precompute_online != other.precompute_online
            or self.precompute_omit_names != other.precompute_omit_names
        ):
            return False

        # LoggingConfig has no __eq__, so compare the serialized configs.
        if (self.logging_config.to_proto() if self.logging_config else None) != (
            other.logging_config.to_proto() if other.logging_config else None
        ):
            return False

        def _order(projection):
            return (projection.name, projection.name_alias or "")

        if (
            self.model != other.model
            or self.current_model_version != other.current_model_version
            or self.model_versions != other.model_versions
        ):
            return False

        if sorted(self.feature_view_projections, key=_order) != sorted(
            other.feature_view_projections, key=_order
        ):
            return False

        return True

    @classmethod
    def from_proto(cls, feature_service_proto: FeatureServiceProto):
        """
        Converts a FeatureServiceProto to a FeatureService object.

        Args:
            feature_service_proto: A protobuf representation of a FeatureService.
        """
        fs = cls(
            name=feature_service_proto.spec.name,
            features=[],
            tags=dict(feature_service_proto.spec.tags),
            description=feature_service_proto.spec.description,
            owner=feature_service_proto.spec.owner,
            logging_config=LoggingConfig.from_proto(
                feature_service_proto.spec.logging_config
            ),
            precompute_online=feature_service_proto.spec.precompute_online,
            precompute_omit_names=feature_service_proto.spec.precompute_omit_names,
        )
        if feature_service_proto.spec.HasField("model"):
            model = feature_service_proto.spec.model
            fs.model = model.uri
            fs.current_model_version = model.current_version or None
            fs.model_versions = {
                entry.version: [
                    FeatureViewProjection.from_proto(projection)
                    for projection in entry.features
                ]
                for entry in model.versions
            }
        fs.feature_view_projections.extend(
            [
                FeatureViewProjection.from_proto(projection)
                for projection in feature_service_proto.spec.features
            ]
        )

        if feature_service_proto.meta.HasField("created_timestamp"):
            fs.created_timestamp = (
                feature_service_proto.meta.created_timestamp.ToDatetime()
            )
        if feature_service_proto.meta.HasField("last_updated_timestamp"):
            fs.last_updated_timestamp = (
                feature_service_proto.meta.last_updated_timestamp.ToDatetime()
            )

        return fs

    def to_proto(self) -> FeatureServiceProto:
        """
        Converts a feature service to its protobuf representation.

        Returns:
            A FeatureServiceProto protobuf.
        """
        # Reject unresolved string refs so we never serialize an empty service.
        if self._pending_feature_refs:
            raise ValueError(
                f"FeatureService '{self.name}' has unresolved feature refs "
                f"{self._pending_feature_refs}. Apply it via FeatureStore.apply "
                f"(or call resolve_pending_refs) before serializing."
            )

        meta = FeatureServiceMetaProto()
        if self.created_timestamp:
            meta.created_timestamp.FromDatetime(self.created_timestamp)
        if self.last_updated_timestamp:
            meta.last_updated_timestamp.FromDatetime(self.last_updated_timestamp)

        spec = FeatureServiceSpecProto(
            name=self.name,
            features=[
                projection.to_proto() for projection in self.feature_view_projections
            ],
            tags=self.tags,
            description=self.description,
            owner=self.owner,
            logging_config=self.logging_config.to_proto()
            if self.logging_config
            else None,
            precompute_online=self.precompute_online,
            precompute_omit_names=self.precompute_omit_names,
            model=ModelReferenceProto(
                uri=self.model,
                current_version=self.current_model_version or "",
                versions=[
                    ModelVersionFeaturesProto(
                        version=version,
                        features=[projection.to_proto() for projection in projections],
                    )
                    for version, projections in self.model_versions.items()
                ],
            )
            if self.model
            else None,
        )

        return FeatureServiceProto(spec=spec, meta=meta)

    @classmethod
    def build_apply_request(
        cls,
        *,
        name: str,
        project: str,
        feature_view_refs: List[tuple[str, Optional[List[str]]]],
        description: str = "",
        tags: Optional[Dict[str, str]] = None,
        owner: str = "",
        commit: bool = True,
    ):
        """Build an unresolved ApplyFeatureServiceRequest from feature view refs."""
        from feast.protos.feast.core.Feature_pb2 import FeatureSpecV2
        from feast.protos.feast.core.FeatureViewProjection_pb2 import (
            FeatureViewProjection as FeatureViewProjectionProto,
        )
        from feast.protos.feast.registry import RegistryServer_pb2

        projections = []
        for feature_view_name, feature_names in feature_view_refs:
            projection = FeatureViewProjectionProto(
                feature_view_name=feature_view_name,
            )
            if feature_names:
                for feature_name in feature_names:
                    projection.feature_columns.append(FeatureSpecV2(name=feature_name))
            projections.append(projection)

        spec = FeatureServiceSpecProto(
            name=name,
            features=projections,
            tags=tags or {},
            description=description,
            owner=owner,
        )
        return RegistryServer_pb2.ApplyFeatureServiceRequest(
            feature_service=FeatureServiceProto(spec=spec),
            project=project,
            commit=commit,
        )

    def validate(self):
        if not self.precompute_online:
            return

        for fv in self._features:
            if isinstance(fv, OnDemandFeatureView) and not fv.write_to_online_store:
                raise ValueError(
                    f"FeatureService '{self.name}' has precompute_online=True but "
                    f"contains OnDemandFeatureView '{fv.name}' with "
                    f"write_to_online_store=False. On-demand transforms computed at "
                    f"serve time cannot be pre-computed."
                )
