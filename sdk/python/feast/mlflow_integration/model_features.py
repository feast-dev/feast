"""Reads and writes the feature definition stored inside an MLflow model.

The definition lives in the model's own metadata (the ``MLmodel`` file), so it is
frozen with the model version and moves with it between registries.
"""

from __future__ import annotations

import copy
from typing import TYPE_CHECKING, Any, Dict, List, Optional

from feast.feature_service import FeatureService
from feast.feature_view_projection import FeatureViewProjection

if TYPE_CHECKING:
    from feast.base_feature_view import BaseFeatureView
    from feast.infra.registry.base_registry import BaseRegistry

MODEL_METADATA_KEY = "feast_features"
_FORMAT_VERSION = 1


class ModelFeaturesError(Exception):
    """Raised when a model's feature definition is missing or unusable."""


def to_model_metadata(feature_service: FeatureService) -> Dict[str, Any]:
    """Describe *feature_service* by name only.

    Data source details stay out: they belong to the feature store and can change
    during the model's lifetime.

    Raises:
        ModelFeaturesError: If there are no features to describe.
    """
    if not any(p.features for p in feature_service.feature_view_projections):
        raise ModelFeaturesError(
            f"Feature service '{feature_service.name}' has no features to store in "
            f"the model."
        )
    return {
        MODEL_METADATA_KEY: {
            "format_version": _FORMAT_VERSION,
            "feature_views": [
                {
                    "name": projection.name,
                    "alias": projection.name_alias,
                    "version": projection.version_tag,
                    "join_key_map": dict(projection.join_key_map),
                    "features": [feature.name for feature in projection.features],
                }
                for projection in feature_service.feature_view_projections
            ],
        }
    }


def feature_refs_from_model_metadata(
    metadata: Optional[Dict[str, Any]],
) -> Optional[List[str]]:
    """List the features in a model's metadata as ``view:feature``.

    Returns None if the metadata has no definition that this Feast version reads.
    """
    definition = (metadata or {}).get(MODEL_METADATA_KEY)
    if definition is None or definition.get("format_version") != _FORMAT_VERSION:
        return None
    refs: List[str] = []
    for entry in definition["feature_views"]:
        view = entry["alias"] or entry["name"]
        if entry["version"] is not None:
            view = f"{view}@v{entry['version']}"
        refs.extend(f"{view}:{feature}" for feature in entry["features"])
    return refs


def projections_from_model_metadata(
    metadata: Optional[Dict[str, Any]],
    model_uri: str,
    registry: "BaseRegistry",
    project: str,
    feature_views: Optional[Dict[str, "BaseFeatureView"]] = None,
) -> List[FeatureViewProjection]:
    """Rebuild projections, checking each feature still exists in the store.

    Args:
        metadata: The model's metadata.
        model_uri: Used in error messages.
        registry: Registry to look feature views up in.
        project: Feast project of the feature views.
        feature_views: Views being applied together with the feature service. They
            take precedence over the registry.

    Raises:
        ModelFeaturesError: If the definition is missing, was written in an unknown
            format, or names features the store does not have.
    """
    definition = (metadata or {}).get(MODEL_METADATA_KEY)
    if definition is None:
        raise ModelFeaturesError(
            f"Model '{model_uri}' has no feature definition. Log it with "
            f"store.mlflow.log_model(..., features=feature_service)."
        )
    if definition.get("format_version") != _FORMAT_VERSION:
        raise ModelFeaturesError(
            f"Model '{model_uri}' has a feature definition in format "
            f"{definition.get('format_version')}, but this Feast version reads "
            f"format {_FORMAT_VERSION}."
        )

    projections = []
    for entry in definition["feature_views"]:
        name, version = entry["name"], entry["version"]
        if version is not None:
            view = registry.get_feature_view_by_version(name, project, version)
        elif feature_views and name in feature_views:
            view = feature_views[name]
        else:
            view = registry.get_any_feature_view(name, project)

        fields = {field.name: field for field in view.features}
        missing = [name for name in entry["features"] if name not in fields]
        if missing:
            raise ModelFeaturesError(
                f"Model '{model_uri}' needs features that feature view "
                f"'{view.name}' does not have: {', '.join(missing)}."
            )

        projection = copy.copy(view.projection)
        projection.name_alias = entry["alias"]
        projection.version_tag = version
        projection.join_key_map = dict(entry["join_key_map"])
        projection.desired_features = []
        projection.features = [fields[name] for name in entry["features"]]
        projections.append(projection)
    if not any(projection.features for projection in projections):
        raise ModelFeaturesError(
            f"Model '{model_uri}' has an empty feature definition."
        )
    return projections
