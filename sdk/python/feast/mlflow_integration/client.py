from __future__ import annotations

import json
import logging
import os
import tempfile
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Tuple

import requests

from feast.mlflow_integration.model_resolver import _get_model_version, _parse_model_uri

if TYPE_CHECKING:
    import pandas as pd

    from feast import FeatureStore
    from feast.feature_service import FeatureService
    from feast.feature_view_projection import FeatureViewProjection

_logger = logging.getLogger(__name__)

# How long to wait for a server that may be down before reading from it.
_CONNECTION_CHECK_TIMEOUT_SECONDS = 5

_FLAVOR_MAP = {
    "sklearn": "sklearn",
    "pytorch": "pytorch",
    "xgboost": "xgboost",
    "lightgbm": "lightgbm",
    "tensorflow": "tensorflow",
    "keras": "keras",
    "pyfunc": "pyfunc",
}


class FeastMlflowClient:
    """Single integration client for all Feast–MLflow functionality.

    Composes :class:`FeastMlflowLogger`, :class:`FeastMlflowEntityDfBuilder`,
    and :class:`FeastMlflowModelResolver` so that there is exactly **one**
    ``mlflow`` import and **one** ``MlflowClient`` instance.

    Access via ``store.mlflow`` or ``feast.mlflow``::

        store = FeatureStore(".")

        with store.mlflow.start_run(run_name="training"):
            df = store.get_historical_features(...).to_df()
            model = train(df)
            store.mlflow.log_model(model, "model")
    """

    def __init__(self, store: "FeatureStore"):
        import mlflow as _mlflow_mod

        self._mlflow = _mlflow_mod
        self._store = store
        self._tracking_uri = store.config.mlflow.get_tracking_uri()
        self._client = _mlflow_mod.MlflowClient(tracking_uri=self._tracking_uri)
        self._default_experiment = store.config.project

        from feast.mlflow_integration.entity_df_builder import (
            FeastMlflowEntityDfBuilder,
        )
        from feast.mlflow_integration.logger import FeastMlflowLogger
        from feast.mlflow_integration.model_resolver import FeastMlflowModelResolver

        self._logger_impl = FeastMlflowLogger(store, _mlflow_mod, self._client)
        self._entity_df_builder = FeastMlflowEntityDfBuilder(
            store, _mlflow_mod, self._client
        )
        self._model_resolver = FeastMlflowModelResolver(
            store, _mlflow_mod, self._client
        )

    @property
    def client(self):
        """The underlying ``MlflowClient`` instance."""
        return self._client

    @property
    def mlflow(self):
        """Escape hatch: access the raw ``mlflow`` module."""
        return self._mlflow

    @property
    def active_run_id(self) -> Optional[str]:
        """Return the active MLflow run ID, or ``None``."""
        run = self._mlflow.active_run()
        return run.info.run_id if run else None

    # ------------------------------------------------------------------
    # Run management
    # ------------------------------------------------------------------

    def start_run(
        self,
        run_name: Optional[str] = None,
        tags: Optional[Dict[str, str]] = None,
        **kwargs: Any,
    ):
        """Context manager that starts an MLflow run pre-tagged with Feast metadata.

        Sets the default Feast experiment only when a run is actually started,
        avoiding global side effects during ``FeatureStore.__init__``.  If the
        caller already set an experiment (via ``kwargs["experiment_id"]`` or a
        prior ``mlflow.set_experiment``), that choice is respected.
        """
        if self._tracking_uri:
            self._mlflow.set_tracking_uri(self._tracking_uri)
        if "experiment_id" not in kwargs:
            self._mlflow.set_experiment(self._default_experiment)

        merged_tags = {"feast.project": self._store.project}
        if tags:
            merged_tags.update(tags)
        return self._mlflow.start_run(run_name=run_name, tags=merged_tags, **kwargs)

    # ------------------------------------------------------------------
    # Model lifecycle
    # ------------------------------------------------------------------

    def log_model(
        self,
        model: Any,
        artifact_path: str,
        flavor: str = "sklearn",
        features: Optional["FeatureService"] = None,
        **kwargs: Any,
    ):
        """Log a model together with the features it needs.

        Without ``features``, the ones that the active run retrieved are saved to
        the run as ``feast_features.json`` instead.

        Args:
            model: The model object.
            artifact_path: Path of the model within the run.
            flavor: MLflow flavor to log the model with.
            features: The features the model takes as input. They are stored inside
                the model, so :meth:`load_features` and model-backed feature
                services can read them back. The service does not have to be applied.
            kwargs: Passed on to the flavor's ``log_model``.
        """
        if features is not None:
            kwargs["metadata"] = {
                **(kwargs.get("metadata") or {}),
                **self.features_metadata(features),
            }
        from feast.mlflow_integration.model_features import MODEL_METADATA_KEY

        flavor_name = _FLAVOR_MAP.get(flavor, "pyfunc")
        flavor_mod = getattr(self._mlflow, flavor_name, self._mlflow.pyfunc)
        flavor_mod.log_model(model, artifact_path, **kwargs)
        if MODEL_METADATA_KEY not in (kwargs.get("metadata") or {}):
            self._log_required_features()

    def features_metadata(self, features: "FeatureService") -> Dict[str, Any]:
        """Model metadata for *features*, to pass to MLflow's own ``log_model``."""
        from feast.mlflow_integration.model_features import (
            ModelFeaturesError,
            to_model_metadata,
        )

        if features.model:
            raise ModelFeaturesError(
                f"FeatureService '{features.name}' only points to '{features.model}', "
                f"whose features can change. Pass the features this model was trained "
                f"on, e.g. store.mlflow.load_features('{features.model}')."
            )
        return to_model_metadata(
            features.detach(self._store.registry, self._store.project)
        )

    def check_connection(self) -> None:
        """Fail fast when the tracking server is down.

        MLflow itself retries for minutes, and its limits can only be changed for the
        whole process.

        Raises:
            ConnectionError: If the server cannot be reached or is unavailable.
        """
        uri = self._client.tracking_uri
        if not uri.startswith(("http://", "https://")):
            return
        try:
            response = requests.head(uri, timeout=_CONNECTION_CHECK_TIMEOUT_SECONDS)
        except requests.exceptions.SSLError:
            return  # It is up. MLflow has its own TLS settings.
        except requests.exceptions.RequestException as e:
            raise ConnectionError(f"Cannot reach MLflow at '{uri}': {e}") from e
        if response.status_code in (502, 503, 504):
            raise ConnectionError(
                f"MLflow at '{uri}' is unavailable: status {response.status_code}"
            )

    def load_features(
        self, model_uri: str, name: Optional[str] = None
    ) -> "FeatureService":
        """Load the features a registered model was logged with.

        Args:
            model_uri: ``models:/<name>/<version>`` or ``models:/<name>@<alias>``.
            name: Name of the returned service. Defaults to the model's name.
        """
        from feast.feature_service import FeatureService

        _, projections = self.load_model_projections(model_uri)
        parsed = _parse_model_uri(model_uri)
        assert parsed is not None
        service = FeatureService(name=name or parsed[0], features=[])
        return service._detached_copy(projections)

    def load_model_projections(
        self,
        model_uri: str,
        feature_views: Optional[Dict[str, Any]] = None,
    ) -> Tuple[str, List["FeatureViewProjection"]]:
        """Return the version *model_uri* points to and that version's projections."""
        from feast.mlflow_integration.model_features import (
            ModelFeaturesError,
            projections_from_model_metadata,
        )

        parsed = _parse_model_uri(model_uri)
        if parsed is None:
            raise ModelFeaturesError(
                f"Invalid model URI '{model_uri}'. Expected "
                f"'models:/<name>/<version>' or 'models:/<name>@<alias>'."
            )
        model_name, version_or_alias = parsed
        if version_or_alias.isdigit():
            version = version_or_alias
        else:
            # Resolve the alias once, so the version and its features always match.
            version = str(
                self._client.get_model_version_by_alias(
                    model_name, version_or_alias
                ).version
            )

        if self._tracking_uri:
            self._mlflow.set_tracking_uri(self._tracking_uri)
        info = self._mlflow.models.get_model_info(f"models:/{model_name}/{version}")
        return version, projections_from_model_metadata(
            info.metadata,
            f"models:/{model_name}/{version}",
            self._store.registry,
            self._store.project,
            feature_views,
        )

    def _log_required_features(self) -> None:
        try:
            run = self._mlflow.active_run()
            if run is None:
                return
            tags = self._client.get_run(run.info.run_id).data.tags
            refs_str = tags.get("feast.feature_refs")
            if not refs_str:
                return
            features = [r for r in refs_str.split(",") if r]
            if not features:
                return

            with tempfile.TemporaryDirectory() as tmp_dir:
                path = os.path.join(tmp_dir, "feast_features.json")
                with open(path, "w") as f:
                    json.dump(features, f)
                self._client.log_artifact(run.info.run_id, path, artifact_path="")
        except Exception as e:
            _logger.debug("Failed to log feast_features.json: %s", e)

    def register_model(self, model_uri: str, name: str):
        """Register a model and auto-tag the version with ``feast.feature_service``."""
        result = self._mlflow.register_model(model_uri, name)

        try:
            if result.run_id:
                run = self._client.get_run(result.run_id)
                fs_name = run.data.tags.get("feast.feature_service")
                if fs_name:
                    self._client.set_model_version_tag(
                        name, result.version, "feast.feature_service", fs_name
                    )
        except Exception as e:
            _logger.debug("Failed to auto-tag model version: %s", e)

        return result

    def load_model(self, model_uri: str, **kwargs: Any):
        """Load a model and auto-tag the active prediction run with training lineage."""
        load_uri = model_uri
        model_version = None
        lineage_client = self._client
        alias_lookup_attempted = False
        try:
            parsed = _parse_model_uri(model_uri)
            if (
                self._mlflow.active_run() is not None
                and parsed is not None
                and model_uri == f"models:/{parsed[0]}@{parsed[1]}"
            ):
                alias_lookup_attempted = True
                lineage_client = self._mlflow.MlflowClient()
                model_version = _get_model_version(lineage_client, parsed, model_uri)
                load_uri = f"models:/{parsed[0]}/{model_version.version}"
        except Exception as e:
            _logger.debug("Failed to resolve model alias for lineage: %s", e)

        model = self._mlflow.pyfunc.load_model(load_uri, **kwargs)

        try:
            active = self._mlflow.active_run()
            if active is None:
                return model

            run_id = active.info.run_id
            parsed = _parse_model_uri(model_uri)
            if parsed is None:
                return model

            model_name = parsed[0]
            if alias_lookup_attempted:
                if model_version is None:
                    return model
                mv = model_version
            else:
                try:
                    mv = _get_model_version(self._client, parsed, model_uri)
                except Exception:
                    return model

            lineage_client.set_tag(run_id, "feast.model_name", model_name)
            lineage_client.set_tag(run_id, "feast.model_version", str(mv.version))

            if mv.run_id:
                lineage_client.set_tag(run_id, "feast.training_run_id", mv.run_id)
                try:
                    training_run = lineage_client.get_run(mv.run_id)
                    fs_name = training_run.data.tags.get("feast.feature_service")
                    if fs_name:
                        lineage_client.set_tag(run_id, "feast.feature_service", fs_name)
                except Exception:
                    pass

        except Exception as e:
            _logger.debug("Failed to tag prediction run with training lineage: %s", e)

        return model

    # ------------------------------------------------------------------
    # Delegated to logger
    # ------------------------------------------------------------------

    def log_feature_retrieval(
        self,
        feature_refs: List[str],
        entity_count: int,
        duration_seconds: float,
        retrieval_type: str = "historical",
        feature_service: Optional[Any] = None,
        feature_service_name: Optional[str] = None,
    ) -> bool:
        """Log feature retrieval metadata to the active MLflow run."""
        return self._logger_impl.log_feature_retrieval(
            feature_refs=feature_refs,
            entity_count=entity_count,
            duration_seconds=duration_seconds,
            retrieval_type=retrieval_type,
            feature_service=feature_service,
            feature_service_name=feature_service_name,
        )

    def log_training_dataset(
        self,
        df: "pd.DataFrame",
        dataset_name: str = "feast_training_data",
        source: Optional[str] = None,
    ) -> bool:
        """Log a training DataFrame as an MLflow dataset input."""
        return self._logger_impl.log_training_dataset(
            df=df, dataset_name=dataset_name, source=source
        )

    def log_apply(
        self,
        changed_objects: List[Any],
        transition_types: Optional[Dict[str, str]] = None,
    ) -> bool:
        """Log a feast apply operation to MLflow."""
        return self._logger_impl.log_apply(
            changed_objects=changed_objects,
            transition_types=transition_types,
        )

    def log_materialize(
        self,
        feature_view_names: List[str],
        start_date: Any,
        end_date: Any,
        duration_seconds: float,
        incremental: bool = False,
    ) -> bool:
        """Log a feast materialize operation to MLflow."""
        return self._logger_impl.log_materialize(
            feature_view_names=feature_view_names,
            start_date=start_date,
            end_date=end_date,
            duration_seconds=duration_seconds,
            incremental=incremental,
        )

    def log_entity_df_metadata(
        self, entity_df: Any, start_date: Any = None, end_date: Any = None
    ) -> None:
        """Log lightweight entity_df metadata to MLflow."""
        self._logger_impl.log_entity_df_metadata(entity_df, start_date, end_date)

    def log_entity_df_artifact(self, entity_df: Any) -> None:
        """Upload entity DataFrame as a parquet artifact to MLflow."""
        self._logger_impl.log_entity_df_artifact(entity_df)

    # ------------------------------------------------------------------
    # Delegated to model resolver
    # ------------------------------------------------------------------

    def resolve_features(self, model_uri: str) -> str:
        """Resolve which Feast feature service a registered model needs."""
        return self._model_resolver.resolve(model_uri)

    # ------------------------------------------------------------------
    # Delegated to entity df builder
    # ------------------------------------------------------------------

    def get_training_entity_df(
        self,
        run_id: str,
        timestamp_column: str = "event_timestamp",
        max_rows: Optional[int] = None,
    ) -> "pd.DataFrame":
        """Pull the entity DataFrame from a past MLflow run."""
        return self._entity_df_builder.get_entity_df(
            run_id=run_id,
            timestamp_column=timestamp_column,
            max_rows=max_rows,
        )
