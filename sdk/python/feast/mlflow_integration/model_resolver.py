from __future__ import annotations

import json
import logging
import re
from typing import TYPE_CHECKING, Any, List, Optional, Tuple

from feast.errors import ModelVersionNotFoundException

if TYPE_CHECKING:
    from feast import FeatureStore

_logger = logging.getLogger(__name__)


def _parse_model_uri(model_uri: str) -> Optional[Tuple[str, str]]:
    """Parse ``models:/<name>/<version_or_alias>`` or ``models:/<name>@<alias>``.

    Model names can contain "@", so only the last one separates an alias.
    """
    match = re.match(r"^models:/([^/]+)/(.+)$", model_uri) or re.match(
        r"^models:/([^/]+)@([^/@]+)$", model_uri
    )
    return (match.group(1), match.group(2)) if match else None


def _get_model_version(client: Any, parsed: Tuple[str, str], model_uri: str) -> Any:
    name, selector = parsed
    if model_uri == f"models:/{name}@{selector}" or not selector.isdigit():
        return client.get_model_version_by_alias(name, selector)
    return client.get_model_version(name, selector)


class FeastMlflowModelResolutionError(Exception):
    """Raised when a model URI cannot be resolved to a feature service."""

    pass


class FeastMlflowModelResolver:
    """Resolves MLflow model URIs to Feast feature service names.

    Instantiated once inside :class:`FeastMlflowClient` and reuses its
    ``MlflowClient`` — no separate ``import mlflow`` needed.
    """

    def __init__(self, store: "FeatureStore", mlflow_mod: Any, client: Any):
        self._store = store
        self._mlflow = mlflow_mod
        self._client = client

    def resolve(self, model_uri: str) -> str:
        """Resolve the Feast feature service name for a given MLflow model URI.

        Resolution order:
          1. Model version tag ``feast.feature_service`` (explicit override).
          2. Training run tag ``feast.feature_service`` (set by auto-log).

        Args:
            model_uri: MLflow model URI in the form
                ``models:/<name>/<version_or_alias>`` or ``models:/<name>@<alias>``.

        Raises:
            FeastMlflowModelResolutionError: If URI is invalid, resolution
                fails, or validation against the store fails.
        """
        from mlflow.exceptions import MlflowException

        parsed = _parse_model_uri(model_uri)
        if parsed is None:
            raise FeastMlflowModelResolutionError(
                f"Invalid model_uri format: '{model_uri}'. "
                "Expected 'models:/<model_name>/<version_or_alias>' or "
                "'models:/<model_name>@<alias>'."
            )

        try:
            mv = _get_model_version(self._client, parsed, model_uri)
        except MlflowException as e:
            raise FeastMlflowModelResolutionError(
                f"Could not resolve model '{model_uri}': {e}"
            )

        tags = mv.tags or {}
        if "feast.feature_service" in tags:
            fs_name = tags["feast.feature_service"]
        else:
            fs_name = self._resolve_from_run_tags(mv)
            if fs_name is None:
                raise FeastMlflowModelResolutionError(
                    f"Could not determine feature service for model '{model_uri}'. "
                    f"No 'feast.feature_service' tag found on the model version or "
                    f"its training run. Set the tag explicitly on the model version "
                    f"or ensure auto_log was enabled during training."
                )

        self._validate_feature_service(fs_name, mv)
        return fs_name

    def _resolve_from_run_tags(self, model_version: Any) -> Optional[str]:
        try:
            run = self._client.get_run(model_version.run_id)
            return run.data.tags.get("feast.feature_service")
        except Exception as e:
            _logger.debug("Could not read run tags for model version: %s", e)
            return None

    def _validate_feature_service(self, fs_name: str, model_version: Any) -> None:
        try:
            fs = self._store.get_feature_service(fs_name)
        except Exception:
            raise FeastMlflowModelResolutionError(
                f"Feature service '{fs_name}' not found in the Feast registry."
            )

        pointed_to = _parse_model_uri(fs.model) if fs.model else None
        if pointed_to is not None and pointed_to[0] == model_version.name:
            # Each version has its own features, not only the current one.
            try:
                fs = fs.for_model_version(str(model_version.version))
            except ModelVersionNotFoundException as e:
                raise FeastMlflowModelResolutionError(str(e)) from e

        expected_features = self._logged_features(model_version)
        if expected_features is None:
            return

        expected_set = set(expected_features)
        actual_set = {
            f"{proj.name_to_use()}:{feat.name}"
            for proj in fs.feature_view_projections
            for feat in proj.features
        }
        if expected_set != actual_set:
            missing = expected_set - actual_set
            extra = actual_set - expected_set
            raise FeastMlflowModelResolutionError(
                f"Feature mismatch for service '{fs_name}'. "
                f"Missing: {missing}, Extra: {extra}"
            )

    def _logged_features(self, model_version: Any) -> Optional[List[str]]:
        """Return the features a model version was logged with, if known.

        Models logged without ``features`` have no definition in their metadata.
        For those, use what their run retrieved, saved in ``feast_features.json``.
        """
        from feast.infra.data_sources.mlflow.auth import mlflow_tracking_scope
        from feast.mlflow_integration.model_features import (
            feature_refs_from_model_metadata,
        )

        try:
            with mlflow_tracking_scope(self._store.config.mlflow.get_tracking_uri()):
                info = self._mlflow.models.get_model_info(
                    f"models:/{model_version.name}/{model_version.version}"
                )
            features = feature_refs_from_model_metadata(info.metadata)
            if features is not None:
                return features
        except Exception as e:
            _logger.debug("Could not read the model's metadata: %s", e)

        if not self._has_artifact(model_version.run_id, "feast_features.json"):
            return None
        try:
            local_path = self._client.download_artifacts(
                model_version.run_id, "feast_features.json"
            )
            with open(local_path) as f:
                return list(json.load(f))
        except Exception as e:
            _logger.debug("Could not read feast_features.json: %s", e)
            return None

    def _has_artifact(self, run_id: str, artifact_name: str) -> bool:
        try:
            artifacts = self._client.list_artifacts(run_id)
            return any(a.path == artifact_name for a in artifacts)
        except Exception:
            return False
