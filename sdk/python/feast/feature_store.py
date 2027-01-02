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
import asyncio
import copy
import itertools
import logging
import os
import time
import warnings
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import (
    TYPE_CHECKING,
    Any,
    Dict,
    Iterable,
    List,
    Mapping,
    Optional,
    Sequence,
    Tuple,
    Union,
    cast,
)

if TYPE_CHECKING:
    from feast.diff.apply_progress import ApplyProgressContext
    from feast.embedder import EmbeddingProvider

import pandas as pd
import pyarrow as pa
from colorama import Fore, Style
from google.protobuf.timestamp_pb2 import Timestamp
from tqdm import tqdm

from feast import flags_helper, utils
from feast.base_feature_view import BaseFeatureView
from feast.batch_feature_view import BatchFeatureView
from feast.data_source import (
    DataSource,
    KafkaSource,
    KinesisSource,
    PushMode,
    PushSource,
)
from feast.diff.infra_diff import InfraDiff, diff_infra_protos
from feast.diff.registry_diff import RegistryDiff, apply_diff_to_registry, diff_between
from feast.dqm.errors import ValidationFailed
from feast.entity import Entity
from feast.errors import (
    ConflictingFeatureViewNames,
    DataFrameSerializationError,
    DataSourceRepeatNamesException,
    FeatureServiceNotFoundException,
    FeatureViewNotFoundException,
    ModelFeatureSyncError,
    ProjectNotFoundException,
    ProjectObjectNotFoundException,
    PushSourceNotFoundException,
    RequestDataNotFoundInEntityDfException,
)
from feast.feast_object import FeastObject
from feast.feature_service import FeatureService
from feast.feature_view import (
    DUMMY_ENTITY,
    DUMMY_ENTITY_ID,
    DUMMY_ENTITY_NAME,
    FeatureView,
    FeatureViewState,
)
from feast.filter_models import ComparisonFilter, CompoundFilter, convert_dict_to_filter
from feast.inference import (
    update_data_sources_with_inferred_event_timestamp_col,
    update_feature_views_with_inferred_features_and_entities,
)
from feast.infra.infra_object import Infra
from feast.infra.offline_stores.offline_utils import (
    DEFAULT_ENTITY_DF_EVENT_TIMESTAMP_COL,
    resolve_offline_write_view,
)
from feast.infra.provider import (
    Provider,
    RetrievalJob,
    _sequence_read_kwargs,
    get_provider,
)
from feast.infra.registry.base_registry import BaseRegistry
from feast.infra.registry.registry import Registry
from feast.labeling.label_view import LabelView
from feast.on_demand_feature_view import OnDemandFeatureView
from feast.online_response import OnlineResponse
from feast.permissions.permission import Permission
from feast.project import Project
from feast.protos.feast.core.Registry_pb2 import Registry as RegistryProto
from feast.protos.feast.serving.ServingService_pb2 import (
    FieldStatus,
    GetOnlineFeaturesResponse,
)
from feast.protos.feast.types.EntityKey_pb2 import EntityKey
from feast.protos.feast.types.Value_pb2 import RepeatedValue, Value
from feast.protos.feast.types.Value_pb2 import Value as ValueProto
from feast.repo_config import RepoConfig, load_repo_config
from feast.repo_contents import RepoContents
from feast.saved_dataset import SavedDataset, SavedDatasetStorage, ValidationReference
from feast.ssl_ca_trust_store_setup import configure_ca_trust_store_env_variables
from feast.stream_feature_view import StreamFeatureView
from feast.transformation.pandas_transformation import PandasTransformation
from feast.transformation.python_transformation import PythonTransformation
from feast.types import FeastType, Int32, Int64
from feast.utils import (
    _distance_to_score,
    _get_feature_view_vector_field_metadata,
    _utc_now,
)
from feast.value_type import ValueType
from feast.vector_store_utils import feature_view_to_vs_id
from feast.version_utils import parse_version

try:
    from datetime import timezone as _timezone
except ImportError:
    _timezone = None  # type: ignore[assignment,misc]

_track_materialization = None  # Lazy-loaded on first materialization call
_track_materialization_loaded = False

_logger = logging.getLogger(__name__)


def _get_track_materialization():
    """Lazy-import feast.metrics only when materialization tracking is needed.

    Avoids importing the metrics module (and its prometheus_client /
    psutil dependencies plus temp-dir creation) for every FeatureStore
    usage such as ``feast apply`` or simple SDK reads.
    """
    global _track_materialization, _track_materialization_loaded
    if not _track_materialization_loaded:
        _track_materialization_loaded = True
        try:
            from feast.metrics import track_materialization

            _track_materialization = track_materialization
        except Exception:  # pragma: no cover
            _track_materialization = None
    return _track_materialization


warnings.simplefilter("once", DeprecationWarning)

_UNSET = object()


@dataclass
class _MaterializationDateRange:
    """Per-batch start dates plus shared end date for materialization watermarks."""

    end_date: datetime
    fv_start_dates: dict = field(default_factory=dict)


class FeatureStore:
    """
    A FeatureStore object is used to define, create, and retrieve features.

    Attributes:
        config: The config for the feature store.
        repo_path: The path to the feature repo.
        _registry: The registry for the feature store.
        _provider: The provider for the feature store.
        _openlineage_emitter: Optional OpenLineage emitter for lineage tracking.
    """

    config: RepoConfig
    repo_path: Path
    _registry: Optional[BaseRegistry]
    _provider: Optional[Provider]
    _openlineage_emitter: Optional[Any] = None
    _embedding_provider: Optional["EmbeddingProvider"]
    _feature_service_cache: Dict[str, List[str]]

    def __init__(
        self,
        repo_path: Optional[str] = None,
        config: Optional[RepoConfig] = None,
        fs_yaml_file: Optional[Path] = None,
        embedding_provider: Optional["EmbeddingProvider"] = None,
    ):
        """
        Creates a FeatureStore object.

        Args:
            repo_path (optional): Path to the feature repo. Defaults to the current working directory.
            config (optional): Configuration object used to configure the feature store.
            fs_yaml_file (optional): Path to the `feature_store.yaml` file used to configure the feature store.
                At most one of 'fs_yaml_file' and 'config' can be set.
            embedding_provider (optional): Custom embedding provider implementing
                the :class:`~feast.embedder.EmbeddingProvider` protocol. When not
                supplied, a :class:`~feast.embedder.SentenceTransformersEmbeddingProvider` is
                created from ``embedding_model`` in ``feature_store.yaml``.

        Raises:
            ValueError: If both or neither of repo_path and config are specified.
        """
        if fs_yaml_file is not None and config is not None:
            raise ValueError("You cannot specify both fs_yaml_file and config.")

        configure_ca_trust_store_env_variables()

        if repo_path:
            self.repo_path = Path(repo_path)
        else:
            self.repo_path = Path(os.getcwd())

        # If config is specified, or fs_yaml_file is specified, those take precedence over
        # the default feature_store.yaml location under repo_path.
        if config is not None:
            self.config = config
        elif fs_yaml_file is not None:
            self.config = load_repo_config(self.repo_path, fs_yaml_file)
        else:
            self.config = load_repo_config(
                self.repo_path, utils.get_default_yaml_file_path(self.repo_path)
            )

        # Initialize lazy-loaded components as None
        self._registry = None
        self._provider = None
        self._openlineage_emitter = None
        self._current_project: ContextVar[Optional[str]] = ContextVar(
            "current_project", default=None
        )
        self._embedding_provider = embedding_provider

        # Initialize feature service cache for performance optimization
        self._feature_service_cache = {}

        # Cache for _resolve_feature_service_name lookups
        self._fs_name_cache: Dict[frozenset, Optional[str]] = {}
        self._fs_name_index: Dict[frozenset, str] = {}
        self._fs_name_index_ts: float = -self._FS_NAME_INDEX_TTL_SECONDS

        self._mlflow_client: Any = _UNSET

    def _init_mlflow(self) -> Optional[Any]:
        """Bootstrap MLflow integration on first access.

        Checks the config, imports the module, and creates the integration
        client.  Returns the client or ``None`` if MLflow is disabled or
        unavailable.
        """
        try:
            mlflow_cfg = getattr(self.config, "mlflow", None)
            if mlflow_cfg is None or not mlflow_cfg.enabled:
                return None
            from feast.mlflow import _register_store

            _register_store(self)

            from feast.mlflow_integration.client import FeastMlflowClient

            return FeastMlflowClient(self)
        except ImportError:
            return None
        except Exception as e:
            warnings.warn(f"Failed to configure MLflow tracking: {e}")
            return None

    @property
    def mlflow(self) -> Any:
        """Access the Feast–MLflow integration client.

        Lazily initializes on first access.  Returns ``None`` when MLflow
        integration is not enabled, allowing callers to guard with
        ``if store.mlflow:``.
        """
        if self._mlflow_client is _UNSET:
            self._mlflow_client = self._init_mlflow()
        return self._mlflow_client

    @staticmethod
    def _count_entities(entity_rows: Any) -> int:
        """Count entities from either a list or columnar mapping."""
        if isinstance(entity_rows, list):
            return len(entity_rows)
        if isinstance(entity_rows, Mapping):
            try:
                _first_col = next(iter(entity_rows.values()))
                if isinstance(_first_col, RepeatedValue):
                    return len(_first_col.val)
                return len(_first_col)
            except Exception:
                return 0
        return 0

    _FS_NAME_INDEX_TTL_SECONDS = 300

    def _rebuild_fs_name_index(self) -> None:
        """Rebuild the {frozenset(refs) → service_name} index from the registry."""
        index: Dict[frozenset, str] = {}
        for fs in self.registry.list_feature_services(self.project, allow_cache=True):
            fs_refs = frozenset(
                f"{p.name_to_use()}:{f.name}"
                for p in fs.feature_view_projections
                for f in p.features
            )
            index[fs_refs] = fs.name
        self._fs_name_index = index
        self._fs_name_cache = {}
        self._fs_name_index_ts = time.monotonic()

    def _resolve_feature_service_name(self, feature_refs: List[str]) -> Optional[str]:
        """Find the best-matching feature service for the given feature refs.

        Resolution: exact match wins immediately; otherwise the smallest
        superset (fewest extra features) is returned.  The full index is
        rebuilt from the registry every _FS_NAME_INDEX_TTL_SECONDS and
        per-query results are cached for O(1) repeated lookups.
        """
        try:
            now = time.monotonic()
            if (now - self._fs_name_index_ts) >= self._FS_NAME_INDEX_TTL_SECONDS:
                self._rebuild_fs_name_index()

            ref_key = frozenset(feature_refs)
            if ref_key in self._fs_name_cache:
                return self._fs_name_cache[ref_key]

            if ref_key in self._fs_name_index:
                self._fs_name_cache[ref_key] = self._fs_name_index[ref_key]
                return self._fs_name_index[ref_key]

            best_match = None
            best_extra = float("inf")
            for fs_refs, fs_name in self._fs_name_index.items():
                if ref_key.issubset(fs_refs):
                    extra = len(fs_refs) - len(ref_key)
                    if extra < best_extra:
                        best_match = fs_name
                        best_extra = extra

            self._fs_name_cache[ref_key] = best_match
            return best_match
        except Exception as e:
            _logger.debug("Failed to resolve feature service name: %s", e)
            return None

    def _log_entity_df_metadata(self, entity_df, start_date=None, end_date=None):
        """Log lightweight entity_df metadata to MLflow."""
        try:
            if self.mlflow is not None:
                self.mlflow.log_entity_df_metadata(entity_df, start_date, end_date)
        except Exception as e:
            _logger.debug("Failed to log entity_df metadata to MLflow: %s", e)

    def _log_entity_df_artifact(self, entity_df):
        """Upload entity DataFrame as a parquet artifact to MLflow."""
        try:
            if self.mlflow is not None:
                self.mlflow.log_entity_df_artifact(entity_df)
        except Exception as e:
            _logger.debug("Failed to log entity_df artifact to MLflow: %s", e)

    def _init_openlineage_emitter(self) -> Optional[Any]:
        """Initialize OpenLineage emitter if configured and enabled."""
        try:
            if (
                hasattr(self.config, "openlineage")
                and self.config.openlineage is not None
                and self.config.openlineage.enabled
            ):
                from feast.openlineage import FeastOpenLineageEmitter

                ol_config = self.config.openlineage.to_openlineage_config()
                emitter = FeastOpenLineageEmitter(ol_config)
                if emitter.is_enabled:
                    self._wire_local_processor(emitter)
                    return emitter
        except ImportError:
            # OpenLineage not installed, silently skip
            pass
        except Exception as e:
            warnings.warn(f"Failed to initialize OpenLineage emitter: {e}")
        return None

    def _wire_local_processor(self, emitter: Any) -> None:
        """Wire the local OL consumer processor into the emitter so
        Feast-produced events are also stored in the consumer DB."""
        try:
            from feast.api.registry.rest import get_ol_processor

            processor = get_ol_processor()
            if processor and hasattr(emitter, "_client") and emitter._client:
                emitter._client.set_local_processor(processor)
                _logger.info(
                    "Feast OL emitter wired to local consumer processor (lazy)"
                )
        except Exception as e:
            _logger.debug(f"Could not wire emitter to local processor: {e}")

    def __repr__(self) -> str:
        # Show lazy loading status without triggering initialization
        registry_status = "not loaded" if self._registry is None else "loaded"
        provider_status = "not loaded" if self._provider is None else "loaded"
        return (
            f"FeatureStore(\n"
            f"    repo_path={self.repo_path!r},\n"
            f"    config={self.config!r},\n"
            f"    registry={registry_status},\n"
            f"    provider={provider_status}\n"
            f")"
        )

    @property
    def embedding_provider(self) -> "EmbeddingProvider":
        """Return the active embedding provider, creating one from config if needed."""
        if self._embedding_provider is None:
            from feast.embedder import get_embedding_provider

            embed_cfg = self.config.embedding_model
            if embed_cfg is None:
                raise ValueError(
                    "No embedding provider set and embedding_model is not "
                    "configured in feature_store.yaml. Either pass an "
                    "embedding_provider to FeatureStore() or add an "
                    "'embedding_model' section to feature_store.yaml.\n"
                    "Example:\n"
                    "  embedding_model:\n"
                    "    provider: sentence_transformers\n"
                    "    model: all-MiniLM-L6-v2"
                )
            self._embedding_provider = get_embedding_provider(embed_cfg)
        return self._embedding_provider

    @embedding_provider.setter
    def embedding_provider(self, provider: "EmbeddingProvider") -> None:
        self._embedding_provider = provider

    @property
    def registry(self) -> BaseRegistry:
        """Gets the registry of this feature store."""
        if self._registry is None:
            self._registry = self._create_registry()
            # Add feature service cache to registry for performance optimization
            if self._registry and not hasattr(self._registry, "_feature_service_cache"):
                setattr(
                    self._registry,
                    "_feature_service_cache",
                    self._feature_service_cache,
                )
        if self._registry is None:
            raise RuntimeError("Registry failed to initialize properly")
        return self._registry

    def _create_registry(self) -> BaseRegistry:
        """Create and initialize the registry."""
        registry_config = self.config.registry
        if registry_config.registry_type == "sql":
            from feast.infra.registry.sql import SqlRegistry

            return SqlRegistry(registry_config, self.config.project, None)
        elif registry_config.registry_type == "snowflake.registry":
            from feast.infra.registry.snowflake import SnowflakeRegistry

            return SnowflakeRegistry(registry_config, self.config.project, None)
        elif registry_config and registry_config.registry_type == "remote":
            from feast.infra.registry.remote import RemoteRegistry

            return RemoteRegistry(
                registry_config, self.config.project, None, self.config.auth_config
            )
        else:
            return Registry(
                self.config.project,
                registry_config,
                repo_path=self.repo_path,
                auth_config=self.config.auth_config,
            )

    @property
    def project(self) -> str:
        """Gets the project for the current request context, falling back to the configured project."""
        return self._current_project.get() or self.config.project

    def set_current_project(self, project: Optional[str]):
        return self._current_project.set(project)

    def reset_current_project(self, token):
        self._current_project.reset(token)

    @property
    def provider(self) -> Provider:
        """Gets the provider of this feature store."""
        if self._provider is None:
            self._provider = get_provider(self.config)
        return self._provider

    def _get_provider(self) -> Provider:
        # TODO: Bake self.repo_path into self.config so that we dont only have one interface to paths
        return self.provider

    def _rollback_fv_states(
        self,
        feature_views: list,
        previous_states: dict,
    ) -> None:
        """Restore feature views to their pre-materialization states."""
        for fv in feature_views:
            prev = previous_states.get(fv.name)
            if (
                hasattr(fv, "state")
                and prev is not None
                and prev != FeatureViewState.STATE_UNSPECIFIED
            ):
                fv.state = prev
                self.registry.apply_feature_view(fv, self.project, commit=True)

    def _transition_fv_to_materializing(
        self,
        feature_view,
        already_transitioned: list,
        previous_states: dict,
    ) -> None:
        """
        Transition a feature view to MATERIALIZING state.

        Rolls back all already-transitioned FVs if this one can't transition.
        Already MATERIALIZING is a no-op (async server may have reserved the state
        before returning 202); rollback target is GENERATED in that case.
        """
        current = getattr(feature_view, "state", None)
        if current == FeatureViewState.MATERIALIZING:
            previous_states[feature_view.name] = FeatureViewState.GENERATED
            return

        previous_states[feature_view.name] = current
        if (
            hasattr(feature_view, "state")
            and feature_view.state != FeatureViewState.STATE_UNSPECIFIED
        ):
            if not feature_view.state.can_transition_to(FeatureViewState.MATERIALIZING):
                self._rollback_fv_states(already_transitioned, previous_states)
                raise ValueError(
                    f"FeatureView {feature_view.name} cannot transition "
                    f"from {feature_view.state.name} to MATERIALIZING."
                )
            feature_view.state = FeatureViewState.MATERIALIZING
            self.registry.apply_feature_view(feature_view, self.project, commit=True)

    def _submit_and_process_materialization_jobs(
        self,
        provider,
        tasks: list,
        regular_fvs: list,
        previous_states: dict,
        date_range: "_MaterializationDateRange",
        openlineage_run_id: Optional[str] = None,
    ) -> None:
        """
        Submit all tasks to the engine in one call and process the results.

        For each returned job: record watermark on success, roll back state on
        error. If the engine itself raises, all states are rolled back.
        """
        from feast.infra.common.materialization_job import (
            MaterializationJobStatus,
        )

        batch_start = time.monotonic()
        materialize_kwargs: Dict[str, Any] = {}
        if openlineage_run_id and self.openlineage_emitter is not None:
            from feast.openlineage.identity import (
                LineageParentContext,
                materialize_job_name,
            )

            materialize_kwargs["lineage_parent"] = LineageParentContext(
                job_namespace=self.openlineage_emitter.namespace_for(self.project),
                job_name=materialize_job_name(self.project),
                run_id=openlineage_run_id,
            )
        try:
            jobs = provider.batch_engine.materialize(
                self.registry, tasks, **materialize_kwargs
            )
        except Exception:
            self._rollback_fv_states(regular_fvs, previous_states)
            raise

        if len(jobs) != len(regular_fvs):
            self._rollback_fv_states(regular_fvs, previous_states)
            raise RuntimeError(
                f"Engine returned {len(jobs)} jobs for {len(regular_fvs)} tasks"
            )

        first_error = None
        succeeded_fvs = []
        failed_fvs = []

        for fv, job in zip(regular_fvs, jobs):
            fv_status = job.status()

            if fv_status == MaterializationJobStatus.ERROR:
                failed_fvs.append(fv)
                if first_error is None and job.error():
                    first_error = job.error()
            else:
                succeeded_fvs.append(fv)

        if failed_fvs:
            self._rollback_fv_states(failed_fvs, previous_states)

        # Engines that apply watermarks themselves (e.g. SparkApplication pod)
        # must not get a second apply_materialization — that duplicates intervals.
        if not getattr(provider.batch_engine, "applies_materialization", False):
            for fv in succeeded_fvs:
                self.registry.apply_materialization(
                    fv,
                    self.project,
                    date_range.fv_start_dates[fv.name],
                    date_range.end_date,
                )

        _tracker = _get_track_materialization()
        if _tracker is not None:
            elapsed = time.monotonic() - batch_start
            for fv in succeeded_fvs:
                _tracker(fv.name, True, elapsed)
            for fv in failed_fvs:
                _tracker(fv.name, False, elapsed)

        if first_error:
            raise first_error

    def _materialize_fvs_batch(
        self,
        provider,
        fv_with_dates: list,
        end_date: datetime,
        tqdm_builder,
        disable_event_timestamp: bool = False,
        openlineage_run_id: Optional[str] = None,
    ) -> None:
        """Batch path: collect all FVs, submit to engine in one call.

        Only used when ``provider.batch_engine.supports_batch`` is True.
        """
        from feast.infra.common.materialization_job import MaterializationTask

        tasks: list = []
        regular_fvs: list = []
        previous_states: dict = {}
        date_range = _MaterializationDateRange(end_date=end_date)

        for feature_view, fv_start in fv_with_dates:
            self._transition_fv_to_materializing(
                feature_view, regular_fvs, previous_states
            )
            regular_fvs.append(feature_view)
            date_range.fv_start_dates[feature_view.name] = fv_start
            tasks.append(
                MaterializationTask(
                    project=self.project,
                    feature_view=feature_view,
                    start_time=fv_start,
                    end_time=end_date,
                    tqdm_builder=tqdm_builder,
                    disable_event_timestamp=disable_event_timestamp,
                )
            )

        if tasks:
            self._submit_and_process_materialization_jobs(
                provider,
                tasks,
                regular_fvs,
                previous_states,
                date_range,
                openlineage_run_id=openlineage_run_id,
            )

    @property
    def openlineage_emitter(self) -> Optional[Any]:
        """Gets the OpenLineage emitter of this feature store."""
        if self._openlineage_emitter is None:
            self._openlineage_emitter = self._init_openlineage_emitter()
        return self._openlineage_emitter

    def _clear_feature_service_cache(self):
        """Clear feature service cache to avoid stale data after registry refresh."""
        self._feature_service_cache.clear()
        if hasattr(self.registry, "_feature_service_cache"):
            getattr(self.registry, "_feature_service_cache").clear()
        self._fs_name_cache.clear()
        self._fs_name_index.clear()
        self._fs_name_index_ts = -self._FS_NAME_INDEX_TTL_SECONDS

    def refresh_registry(self):
        """Fetches and caches a copy of the feature registry in memory.

        Explicitly calling this method allows for direct control of the state of the registry cache. Every time this
        method is called the complete registry state will be retrieved from the remote registry store backend
        (e.g., GCS, S3), and the cache timer will be reset. If refresh_registry() is run before get_online_features()
        is called, then get_online_features() will use the cached registry instead of retrieving (and caching) the
        registry itself.

        Additionally, the TTL for the registry cache can be set to infinity (by setting it to 0), which means that
        refresh_registry() will become the only way to update the cached registry. If the TTL is set to a value
        greater than 0, then once the cache becomes stale (more time than the TTL has passed), a new cache will be
        downloaded synchronously, which may increase latencies if the triggering method is get_online_features().
        """

        self.registry.refresh(self.project)
        self._clear_feature_service_cache()

    def list_entities(
        self, allow_cache: bool = False, tags: Optional[dict[str, str]] = None
    ) -> List[Entity]:
        """
        Retrieves the list of entities from the registry.

        Args:
            allow_cache: Whether to allow returning entities from a cached registry.
            tags: Filter by tags.

        Returns:
            A list of entities.
        """
        return self._list_entities(allow_cache, tags=tags)

    def _list_entities(
        self,
        allow_cache: bool = False,
        hide_dummy_entity: bool = True,
        tags: Optional[dict[str, str]] = None,
    ) -> List[Entity]:
        all_entities = self.registry.list_entities(
            self.project, allow_cache=allow_cache, tags=tags
        )
        return [
            entity
            for entity in all_entities
            if entity.name != DUMMY_ENTITY_NAME or not hide_dummy_entity
        ]

    def list_feature_services(
        self, tags: Optional[dict[str, str]] = None
    ) -> List[FeatureService]:
        """
        Retrieves the list of feature services from the registry.

        Args:
            tags: Filter by tags.

        Returns:
            A list of feature services.
        """
        return self.registry.list_feature_services(self.project, tags=tags)

    def _list_all_feature_views(
        self, allow_cache: bool = False, tags: Optional[dict[str, str]] = None
    ) -> List[BaseFeatureView]:
        feature_views = []
        for fv in self.registry.list_all_feature_views(
            self.project, allow_cache=allow_cache, tags=tags
        ):
            if (
                isinstance(fv, FeatureView)
                and fv.entities
                and fv.entities[0] == DUMMY_ENTITY_NAME
            ):
                fv.entities = []
                fv.entity_columns = []
            feature_views.append(fv)
        return feature_views

    def list_all_feature_views(
        self, allow_cache: bool = False, tags: Optional[dict[str, str]] = None
    ) -> List[BaseFeatureView]:
        """
        Retrieves the list of feature views from the registry.

        Args:
            allow_cache: Whether to allow returning entities from a cached registry.

        Returns:
            A list of feature views.
        """
        return self._list_all_feature_views(allow_cache, tags=tags)

    def list_feature_views(
        self, allow_cache: bool = False, tags: Optional[dict[str, str]] = None
    ) -> List[FeatureView]:
        """
        Retrieves the list of feature views from the registry.

        Args:
            allow_cache: Whether to allow returning entities from a cached registry.
            tags: Filter by tags.

        Returns:
            A list of feature views.
        """
        return utils._list_feature_views(
            self.registry, self.project, allow_cache, tags=tags
        )

    def list_batch_feature_views(
        self, allow_cache: bool = False, tags: Optional[dict[str, str]] = None
    ) -> List[FeatureView]:
        """
        Retrieves the list of feature views from the registry.

        Args:
            allow_cache: Whether to allow returning entities from a cached registry.
            tags: Filter by tags.

        Returns:
            A list of feature views.
        """
        return self._list_batch_feature_views(allow_cache=allow_cache, tags=tags)

    def _list_batch_feature_views(
        self,
        allow_cache: bool = False,
        hide_dummy_entity: bool = True,
        tags: Optional[dict[str, str]] = None,
    ) -> List[FeatureView]:
        feature_views = []
        for fv in self.registry.list_feature_views(
            self.project, allow_cache=allow_cache, tags=tags
        ):
            if (
                hide_dummy_entity
                and fv.entities
                and fv.entities[0] == DUMMY_ENTITY_NAME
            ):
                fv.entities = []
                fv.entity_columns = []
            feature_views.append(fv)
        return feature_views

    def _list_stream_feature_views(
        self,
        allow_cache: bool = False,
        hide_dummy_entity: bool = True,
        tags: Optional[dict[str, str]] = None,
    ) -> List[StreamFeatureView]:
        stream_feature_views = []
        for sfv in self.registry.list_stream_feature_views(
            self.project, allow_cache=allow_cache, tags=tags
        ):
            if hide_dummy_entity and sfv.entities[0] == DUMMY_ENTITY_NAME:
                sfv.entities = []
                sfv.entity_columns = []
            stream_feature_views.append(sfv)
        return stream_feature_views

    def list_on_demand_feature_views(
        self, allow_cache: bool = False, tags: Optional[dict[str, str]] = None
    ) -> List[OnDemandFeatureView]:
        """
        Retrieves the list of on demand feature views from the registry.

        Args:
            allow_cache: Whether to allow returning entities from a cached registry.
            tags: Filter by tags.

        Returns:
            A list of on demand feature views.
        """
        return self.registry.list_on_demand_feature_views(
            self.project, allow_cache=allow_cache, tags=tags
        )

    def list_stream_feature_views(
        self, allow_cache: bool = False, tags: Optional[dict[str, str]] = None
    ) -> List[StreamFeatureView]:
        """
        Retrieves the list of stream feature views from the registry.

        Returns:
            A list of stream feature views.
        """
        return self._list_stream_feature_views(allow_cache, tags=tags)

    def list_label_views(
        self, allow_cache: bool = False, tags: Optional[dict[str, str]] = None
    ) -> List[LabelView]:
        """
        Retrieves the list of label views from the registry.

        Args:
            allow_cache: Whether to allow returning label views from a cached registry.
            tags: Filter by tags.

        Returns:
            A list of label views.
        """
        return self.registry.list_label_views(
            self.project, allow_cache=allow_cache, tags=tags
        )

    def get_label_view(
        self, name: str, allow_registry_cache: bool = False
    ) -> LabelView:
        """
        Retrieves a label view by name.

        Args:
            name: Name of the label view.
            allow_registry_cache: Whether to allow returning the label view from a cached registry.

        Returns:
            The specified label view.

        Raises:
            FeatureViewNotFoundException: The label view could not be found.
        """
        return self.registry.get_label_view(
            name, self.project, allow_cache=allow_registry_cache
        )

    def list_data_sources(
        self, allow_cache: bool = False, tags: Optional[dict[str, str]] = None
    ) -> List[DataSource]:
        """
        Retrieves the list of data sources from the registry.

        Args:
            allow_cache: Whether to allow returning data sources from a cached registry.
            tags: Filter by tags.

        Returns:
            A list of data sources.
        """
        return self.registry.list_data_sources(
            self.project, allow_cache=allow_cache, tags=tags
        )

    def get_entity(self, name: str, allow_registry_cache: bool = False) -> Entity:
        """
        Retrieves an entity.

        Args:
            name: Name of entity.
            allow_registry_cache: (Optional) Whether to allow returning this entity from a cached registry

        Returns:
            The specified entity.

        Raises:
            EntityNotFoundException: The entity could not be found.
        """
        return self.registry.get_entity(
            name, self.project, allow_cache=allow_registry_cache
        )

    def get_feature_service(
        self,
        name: str,
        allow_cache: bool = False,
        model_version: Optional[str] = None,
    ) -> FeatureService:
        """
        Retrieves a feature service.

        Args:
            name: Name of feature service.
            allow_cache: Whether to allow returning feature services from a cached registry.
            model_version: For a service backed by a model, the model version whose
                features to use instead of the version synced last.

        Returns:
            The specified feature service.

        Raises:
            FeatureServiceNotFoundException: The feature service could not be found.
            ModelVersionNotFoundException: The model version has not been synced.
        """
        service = self.registry.get_feature_service(name, self.project, allow_cache)
        if model_version is not None:
            return service.for_model_version(model_version)
        return service

    def get_feature_view(
        self, name: str, allow_registry_cache: bool = False
    ) -> FeatureView:
        """
        Retrieves a feature view.

        Args:
            name: Name of feature view.
            allow_registry_cache: (Optional) Whether to allow returning this entity from a cached registry

        Returns:
            The specified feature view.

        Raises:
            FeatureViewNotFoundException: The feature view could not be found.
        """
        return self._get_feature_view(name, allow_registry_cache=allow_registry_cache)

    def _get_feature_view(
        self,
        name: str,
        hide_dummy_entity: bool = True,
        allow_registry_cache: bool = False,
    ) -> FeatureView:
        feature_view = self.registry.get_feature_view(
            name, self.project, allow_cache=allow_registry_cache
        )
        if hide_dummy_entity and feature_view.entities[0] == DUMMY_ENTITY_NAME:
            feature_view.entities = []
        return feature_view

    def list_feature_view_versions(self, name: str) -> List[Dict[str, Any]]:
        """
        List version history for a feature view.

        Args:
            name: Name of feature view.

        Returns:
            List of version records.
        """
        return self.registry.list_feature_view_versions(name, self.project)

    def get_stream_feature_view(
        self, name: str, allow_registry_cache: bool = False
    ) -> StreamFeatureView:
        """
        Retrieves a stream feature view.

        Args:
            name: Name of stream feature view.
            allow_registry_cache: (Optional) Whether to allow returning this entity from a cached registry

        Returns:
            The specified stream feature view.

        Raises:
            FeatureViewNotFoundException: The feature view could not be found.
        """
        return self._get_stream_feature_view(
            name, allow_registry_cache=allow_registry_cache
        )

    def _get_stream_feature_view(
        self,
        name: str,
        hide_dummy_entity: bool = True,
        allow_registry_cache: bool = False,
    ) -> StreamFeatureView:
        stream_feature_view = self.registry.get_stream_feature_view(
            name, self.project, allow_cache=allow_registry_cache
        )
        if hide_dummy_entity and stream_feature_view.entities[0] == DUMMY_ENTITY_NAME:
            stream_feature_view.entities = []
        return stream_feature_view

    def get_on_demand_feature_view(
        self, name: str, allow_registry_cache: bool = False
    ) -> OnDemandFeatureView:
        """
        Retrieves a feature view.

        Args:
            name: Name of feature view.
            allow_registry_cache: (Optional) Whether to allow returning this entity from a cached registry
        Returns:
            The specified feature view.

        Raises:
            FeatureViewNotFoundException: The feature view could not be found.
        """
        return self.registry.get_on_demand_feature_view(
            name, self.project, allow_cache=allow_registry_cache
        )

    def get_data_source(self, name: str) -> DataSource:
        """
        Retrieves the list of data sources from the registry.

        Args:
            name: Name of the data source.

        Returns:
            The specified data source.

        Raises:
            DataSourceObjectNotFoundException: The data source could not be found.
        """
        return self.registry.get_data_source(name, self.project)

    def delete_feature_view(self, name: str):
        """
        Deletes a feature view of any kind (FeatureView, OnDemandFeatureView, StreamFeatureView).

        Args:
            name: Name of feature view.

        Raises:
            FeatureViewNotFoundException: The feature view could not be found.
        """
        return self.registry.delete_feature_view(name, self.project)

    def enable_feature_view(self, name: str):
        """
        Enable a feature view for serving and materialization.

        Args:
            name: Name of feature view.
        """
        fv = self.registry.get_any_feature_view(name, self.project)
        fv.enabled = True  # type: ignore[attr-defined]
        self.registry.apply_feature_view(fv, self.project)

    def disable_feature_view(self, name: str):
        """
        Disable a feature view to prevent serving and materialization.

        Args:
            name: Name of feature view.
        """
        fv = self.registry.get_any_feature_view(name, self.project)
        fv.enabled = False  # type: ignore[attr-defined]
        self.registry.apply_feature_view(fv, self.project)

    def set_feature_view_state(self, name: str, state: FeatureViewState):
        """
        Set the lifecycle state of a feature view.

        Args:
            name: Name of feature view.
            state: Target state.
        """
        fv = self.registry.get_any_feature_view(name, self.project)
        if not fv.state.can_transition_to(state):  # type: ignore[attr-defined]
            raise ValueError(
                f"Invalid state transition: {fv.state.name} -> {state.name}."  # type: ignore[attr-defined]
            )
        fv.state = state  # type: ignore[attr-defined]
        self.registry.apply_feature_view(fv, self.project)

    def delete_feature_service(self, name: str):
        """
        Deletes a feature service.

        Args:
            name: Name of feature service.

        Raises:
            FeatureServiceNotFoundException: The feature view could not be found.
        """
        return self.registry.delete_feature_service(name, self.project)

    def _should_use_plan(self):
        """Returns True if plan and _apply_diffs should be used, False otherwise."""
        # Currently only the local provider with sqlite online store supports plan and _apply_diffs.
        return self.config.provider == "local" and (
            self.config.online_store and self.config.online_store.type == "sqlite"
        )

    def _validate_all_feature_views(
        self,
        views_to_update: List[FeatureView],
        odfvs_to_update: List[OnDemandFeatureView],
        sfvs_to_update: List[StreamFeatureView],
        lvs_to_update: Optional[List[LabelView]] = None,
    ):
        """Validates all feature views."""
        if len(odfvs_to_update) > 0 and not flags_helper.is_test():
            warnings.warn(
                "On demand feature view is an experimental feature. "
                "This API is stable, but the functionality does not scale well for offline retrieval",
                RuntimeWarning,
            )
        _validate_feature_views(
            [
                *views_to_update,
                *odfvs_to_update,
                *sfvs_to_update,
                *(lvs_to_update or []),
            ]
        )

    def _make_inferences(
        self,
        data_sources_to_update: List[DataSource],
        entities_to_update: List[Entity],
        views_to_update: List[FeatureView],
        odfvs_to_update: List[OnDemandFeatureView],
        sfvs_to_update: List[StreamFeatureView],
        feature_services_to_update: List[FeatureService],
        lvs_to_update: Optional[List[LabelView]] = None,
    ):
        """Makes inferences for entities, feature views, odfvs, and feature services."""
        lvs_to_update = lvs_to_update or []

        update_data_sources_with_inferred_event_timestamp_col(
            data_sources_to_update, self.config
        )

        update_data_sources_with_inferred_event_timestamp_col(
            [
                view.batch_source
                for view in views_to_update
                if view.batch_source is not None
            ],
            self.config,
        )

        update_data_sources_with_inferred_event_timestamp_col(
            [
                view.batch_source
                for view in sfvs_to_update
                if view.batch_source is not None
            ],
            self.config,
        )

        update_data_sources_with_inferred_event_timestamp_col(
            [lv.batch_source for lv in lvs_to_update if lv.batch_source is not None],
            self.config,
        )

        # New feature views may reference previously applied entities.
        entities = self._list_entities()
        provider = self._get_provider()
        update_feature_views_with_inferred_features_and_entities(
            provider,
            views_to_update,
            entities + entities_to_update,
            self.config,
        )
        update_feature_views_with_inferred_features_and_entities(
            provider,
            sfvs_to_update,
            entities + entities_to_update,
            self.config,
        )
        # We need to attach the time stamp fields to the underlying data sources
        # and cascade the dependencies
        update_feature_views_with_inferred_features_and_entities(
            provider, odfvs_to_update, entities + entities_to_update, self.config
        )
        # TODO(kevjumba): Update schema inference
        for sfv in sfvs_to_update:
            if not sfv.schema:
                raise ValueError(
                    f"schema inference not yet supported for stream feature views. please define schema for stream feature view: {sfv.name}"
                )

        for odfv in odfvs_to_update:
            odfv.infer_features()

        odfvs_to_write = [
            odfv for odfv in odfvs_to_update if odfv.write_to_online_store
        ]
        fvs_to_update_map = {
            view.name: view
            for view in [
                *views_to_update,
                *sfvs_to_update,
                *odfvs_to_write,
                *lvs_to_update,
            ]
        }
        # Includes all ODFVs (not just write-enabled) so string refs can
        # resolve any ODFV created in the same apply.
        fvs_to_resolve_map = {
            view.name: view
            for view in [
                *views_to_update,
                *sfvs_to_update,
                *odfvs_to_update,
                *lvs_to_update,
            ]
        }
        unreachable = (
            self._model_registry_error()
            if any(fs.model for fs in feature_services_to_update)
            else None
        )
        for feature_service in feature_services_to_update:
            if feature_service.model:
                self._load_model_features_for_apply(
                    feature_service, fvs_to_resolve_map, unreachable
                )
                continue
            # Resolve string feature refs (e.g. "driver_stats@v2") before
            # inference. No-op for object-only services.
            feature_service.resolve_pending_refs(
                self.project, self.registry, fvs_to_update=fvs_to_resolve_map
            )
            feature_service.infer_features(fvs_to_update=fvs_to_update_map)

    def _model_registry_error(self) -> Optional[Exception]:
        """Check once whether models can be read, instead of waiting for each one."""
        if self.mlflow is not None:
            try:
                self.mlflow.check_connection()
            except ConnectionError as e:
                return e
        return None

    def _load_model_features(
        self,
        feature_service: FeatureService,
        feature_views: Optional[Dict[str, BaseFeatureView]] = None,
    ) -> None:
        """Set *feature_service*'s features from the model it points to."""
        assert feature_service.model
        if self.mlflow is None:
            raise ValueError(
                f"FeatureService '{feature_service.name}' reads its features from "
                f"'{feature_service.model}'. Enable 'mlflow' in feature_store.yaml "
                f"and install the 'feast[mlflow]' extra."
            )
        version, projections = self.mlflow.load_model_projections(
            feature_service.model, feature_views
        )
        feature_service.set_model_version(version, projections)

    def _load_model_features_for_apply(
        self,
        feature_service: FeatureService,
        feature_views: Dict[str, BaseFeatureView],
        unreachable: Optional[Exception] = None,
    ) -> None:
        """Fill in a model-backed service that is defined in the feature repo.

        The repo only holds the pointer, so versions synced earlier are carried
        over. If the model cannot be read, applying still succeeds: the pointer may
        be created before the first model, and an MLflow outage must not block
        unrelated changes.

        Raises:
            ModelFeatureSyncError: If the model cannot be read and the service, as it
                is applied now, serves features that this definition would drop.
        """
        try:
            applied = self.registry.get_feature_service(
                feature_service.name, self.project
            )
        except FeatureServiceNotFoundException:
            applied = None
        if applied is not None and applied.model == feature_service.model:
            feature_service.model_versions = applied.model_versions
            feature_service.current_model_version = applied.current_model_version
            feature_service.feature_view_projections = applied.feature_view_projections

        try:
            if unreachable is not None:
                raise unreachable
            self._load_model_features(feature_service, feature_views)
        except Exception as e:
            kept = feature_service.current_model_version
            if applied is not None and applied.feature_view_projections and not kept:
                raise ModelFeatureSyncError(
                    {
                        feature_service.name: ValueError(
                            f"it serves features now and would lose them, because "
                            f"'{feature_service.model}' cannot be read. Apply this "
                            f"change when the model can be read. Cause: {e}"
                        )
                    },
                    {},
                ) from e
            warnings.warn(
                f"Could not read the features of '{feature_service.model}' for "
                f"feature service '{feature_service.name}'; "
                + (f"keeping version {kept}" if kept else "it has no features yet")
                + f". Run `feast feature-services sync` to retry. Cause: {e}"
            )

    def sync_model_feature_services(
        self, names: Optional[List[str]] = None
    ) -> Dict[str, Tuple[Optional[str], str]]:
        """Update model-backed feature services to the versions they point to now.

        Run this after promoting a model, or on a schedule. Each service is updated
        on its own: one that fails keeps serving its last good version.

        Args:
            names: Feature services to sync. Defaults to all model-backed ones.

        Returns:
            The previous and current model version by feature service name.

        Raises:
            ModelFeatureSyncError: If any service could not be synced. The others
                have still been updated.
        """
        if names:
            services = [self.get_feature_service(name) for name in names]
            for service in services:
                if not service.model:
                    raise ValueError(
                        f"FeatureService '{service.name}' is not backed by a model."
                    )
        else:
            services = [s for s in self.list_feature_services() if s.model]

        versions: Dict[str, Tuple[Optional[str], str]] = {}
        errors: Dict[str, Exception] = {}
        unreachable = self._model_registry_error() if services else None
        for service in services:
            try:
                if unreachable is not None:
                    raise unreachable
                self._load_model_features(service)
                assert service.current_model_version
                # Reading the model can be slow. Save onto the service as it is
                # now, so that a `feast apply` or teardown in between is kept.
                latest = self.registry.get_feature_service(service.name, self.project)
                if latest.model != service.model:
                    raise ValueError(
                        f"it was changed from '{service.model}' to '{latest.model}' "
                        f"during the sync. Sync it again."
                    )
                previous = latest.current_model_version
                latest.set_model_version(
                    service.current_model_version, service.feature_view_projections
                )
                self.registry.apply_feature_service(latest, self.project)
            except Exception as e:
                errors[service.name] = e
                continue
            versions[service.name] = (previous, service.current_model_version)

        self._clear_feature_service_cache()
        if errors:
            raise ModelFeatureSyncError(errors, versions)
        return versions

    def _validate_materialize_version(
        self,
        version: Optional[str],
        feature_views: Optional[List[str]],
    ) -> Optional[int]:
        """Validate and parse the version parameter for materialize calls.

        Returns the parsed version number, or None if no version was specified.
        """
        if version is None:
            return None

        if not feature_views or len(feature_views) != 1:
            raise ValueError(
                "--version requires --views with exactly one feature view."
            )

        if not self.config.registry.enable_online_feature_view_versioning:
            raise ValueError(
                "Version-aware materialization requires "
                "'enable_online_feature_view_versioning: true' under 'registry' "
                "in feature_store.yaml."
            )

        is_latest, version_number = parse_version(version)
        if is_latest:
            return None
        return version_number

    def _get_feature_views_to_materialize(
        self,
        feature_views: Optional[List[str]],
        version: Optional[int] = None,
    ) -> List[Union[FeatureView, OnDemandFeatureView]]:
        """
        Returns the list of feature views that should be materialized.

        If no feature views are specified, all feature views will be returned.
        LabelViews are excluded because they receive data via ``push()`` and
        are not supported by the batch materialization providers.

        Args:
            feature_views: List of names of feature views to materialize.
            version: If set, load this specific version number from the registry
                instead of the active definition. Requires exactly one feature view name.

        Raises:
            FeatureViewNotFoundException: One of the specified feature views could not be found.
            ValueError: One of the specified feature views is not configured for materialization.
        """
        feature_views_to_materialize: List[Union[FeatureView, OnDemandFeatureView]] = []

        if feature_views is None:
            regular_feature_views = utils._list_feature_views(
                self.registry, self.project, hide_dummy_entity=False
            )
            feature_views_to_materialize.extend(
                [fv for fv in regular_feature_views if fv.online and fv.enabled]
            )
            stream_feature_views_to_materialize = self._list_stream_feature_views(
                hide_dummy_entity=False
            )
            feature_views_to_materialize.extend(
                [
                    sfv
                    for sfv in stream_feature_views_to_materialize
                    if sfv.online and sfv.enabled
                ]
            )
            on_demand_feature_views_to_materialize = self.list_on_demand_feature_views()
            feature_views_to_materialize.extend(
                [
                    odfv
                    for odfv in on_demand_feature_views_to_materialize
                    if odfv.write_to_online_store and odfv.enabled
                ]
            )
        else:
            for name in feature_views:
                feature_view: Union[FeatureView, OnDemandFeatureView]
                if version is not None:
                    feature_view = cast(
                        Union[FeatureView, OnDemandFeatureView],
                        self.registry.get_feature_view_by_version(
                            name, self.project, version
                        ),
                    )
                else:
                    try:
                        feature_view = self._get_feature_view(
                            name, hide_dummy_entity=False
                        )
                    except FeatureViewNotFoundException:
                        try:
                            feature_view = self._get_stream_feature_view(
                                name, hide_dummy_entity=False
                            )
                        except FeatureViewNotFoundException:
                            try:
                                feature_view = self.get_on_demand_feature_view(name)
                            except FeatureViewNotFoundException:
                                try:
                                    label_view = self.registry.get_label_view(
                                        name, self.project
                                    )
                                    raise ValueError(
                                        f"LabelView {label_view.name} cannot be materialized via "
                                        f"materialize(). Use FeatureStore.push() to write labels."
                                    )
                                except FeatureViewNotFoundException:
                                    raise

                if isinstance(feature_view, LabelView):
                    raise ValueError(
                        f"LabelView {feature_view.name} cannot be materialized via "
                        f"materialize(). Use FeatureStore.push() to write labels."
                    )

                if hasattr(feature_view, "enabled") and not feature_view.enabled:
                    raise ValueError(
                        f"FeatureView {feature_view.name} is disabled. "
                        f"Enable it before materializing."
                    )
                if hasattr(feature_view, "online") and not feature_view.online:
                    if not getattr(feature_view, "offline", False):
                        raise ValueError(
                            f"FeatureView {feature_view.name} is not configured to be served online."
                        )
                elif (
                    hasattr(feature_view, "write_to_online_store")
                    and not feature_view.write_to_online_store
                ):
                    raise ValueError(
                        f"OnDemandFeatureView {feature_view.name} is not configured for write_to_online_store."
                    )
                feature_views_to_materialize.append(feature_view)

        return feature_views_to_materialize

    def plan(
        self,
        desired_repo_contents: RepoContents,
        skip_feature_view_validation: bool = False,
        progress_ctx: Optional["ApplyProgressContext"] = None,
    ) -> Tuple[RegistryDiff, InfraDiff, Infra]:
        """Dry-run registering objects to metadata store.

        The plan method dry-runs registering one or more definitions (e.g., Entity, FeatureView), and produces
        a list of all the changes the that would be introduced in the feature repo. The changes computed by the plan
        command are for informational purposes, and are not actually applied to the registry.

        Args:
            desired_repo_contents: The desired repo state.
            skip_feature_view_validation: If True, skip validation of feature views. This can be useful when the validation
                system is being overly strict. Use with caution and report any issues on GitHub. Default is False.

        Raises:
            ValueError: The 'objects' parameter could not be parsed properly.

        Examples:
            Generate a plan adding an Entity and a FeatureView.

            >>> from feast import FeatureStore, Entity, FeatureView, Feature, FileSource, RepoConfig
            >>> from feast.feature_store import RepoContents
            >>> from datetime import timedelta
            >>> fs = FeatureStore(repo_path="project/feature_repo")
            >>> driver = Entity(name="driver_id", description="driver id")
            >>> driver_hourly_stats = FileSource(
            ...     path="data/driver_stats.parquet",
            ...     timestamp_field="event_timestamp",
            ...     created_timestamp_column="created",
            ... )
            >>> driver_hourly_stats_view = FeatureView(
            ...     name="driver_hourly_stats",
            ...     entities=[driver],
            ...     ttl=timedelta(seconds=86400 * 1),
            ...     source=driver_hourly_stats,
            ... )
            >>> registry_diff, infra_diff, new_infra = fs.plan(RepoContents(
            ...     projects=[Project(name="project")],
            ...     data_sources=[driver_hourly_stats],
            ...     feature_views=[driver_hourly_stats_view],
            ...     on_demand_feature_views=list(),
            ...     stream_feature_views=list(),
            ...     label_views=list(),
            ...     entities=[driver],
            ...     feature_services=list(),
            ...     permissions=list())) # register entity and feature view
        """
        # Validate and run inference on all the objects to be registered.
        if not skip_feature_view_validation:
            self._validate_all_feature_views(
                desired_repo_contents.feature_views,
                desired_repo_contents.on_demand_feature_views,
                desired_repo_contents.stream_feature_views,
                desired_repo_contents.label_views,
            )
        all_fvs_for_validation = [
            *desired_repo_contents.feature_views,
            *desired_repo_contents.on_demand_feature_views,
            *desired_repo_contents.stream_feature_views,
            *desired_repo_contents.label_views,
        ]
        _validate_data_sources(
            desired_repo_contents.data_sources,
            all_feature_views=all_fvs_for_validation,
        )
        # As in apply(), entityless feature views use DUMMY_ENTITY as a placeholder.
        self._make_inferences(
            desired_repo_contents.data_sources,
            [*desired_repo_contents.entities, DUMMY_ENTITY],
            desired_repo_contents.feature_views,
            desired_repo_contents.on_demand_feature_views,
            desired_repo_contents.stream_feature_views,
            desired_repo_contents.feature_services,
            desired_repo_contents.label_views,
        )

        # Compute the desired difference between the current objects in the registry and
        # the desired repo state.
        registry_diff = diff_between(self.registry, self.project, desired_repo_contents)

        if progress_ctx:
            progress_ctx.update_phase_progress("Computing infrastructure diff")

        # Compute the desired difference between the current infra, as stored in the registry,
        # and the desired infra.
        self.registry.refresh(project=self.project)
        self._clear_feature_service_cache()
        current_infra_proto = self.registry.get_infra(self.project).to_proto()
        desired_registry_proto = desired_repo_contents.to_registry_proto()
        new_infra = self.provider.plan_infra(self.config, desired_registry_proto)
        new_infra_proto = new_infra.to_proto()
        infra_diff = diff_infra_protos(
            current_infra_proto, new_infra_proto, project=self.project
        )

        return registry_diff, infra_diff, new_infra

    def _apply_diffs(
        self,
        registry_diff: RegistryDiff,
        infra_diff: InfraDiff,
        new_infra: Infra,
        progress_ctx: Optional["ApplyProgressContext"] = None,
        no_promote: bool = False,
    ):
        """Applies the given diffs to the metadata store and infrastructure.

        Args:
            registry_diff: The diff between the current registry and the desired registry.
            infra_diff: The diff between the current infra and the desired infra.
            new_infra: The desired infra.
            progress_ctx: Optional progress context for tracking apply progress.
        """
        try:
            # Infrastructure phase
            if progress_ctx:
                infra_ops_count = len(infra_diff.infra_object_diffs)
                progress_ctx.start_phase("Updating infrastructure", infra_ops_count)

            infra_diff.update(progress_ctx=progress_ctx)

            if progress_ctx:
                progress_ctx.complete_phase()
                progress_ctx.start_phase("Updating registry", 2)

            # Registry phase
            apply_diff_to_registry(
                self.registry,
                registry_diff,
                self.project,
                commit=False,
                no_promote=no_promote,
            )

            if progress_ctx:
                progress_ctx.update_phase_progress("Committing registry changes")

            self.registry.update_infra(new_infra, self.project, commit=True)

            if progress_ctx:
                progress_ctx.update_phase_progress("Registry update complete")
                progress_ctx.complete_phase()
        finally:
            # Always cleanup progress bars
            if progress_ctx:
                progress_ctx.cleanup()

        # Emit OpenLineage events for applied objects
        self._emit_openlineage_apply_diffs(registry_diff)

        # Emit MLflow events for applied objects (Phase 7)
        self._mlflow_log_apply_diffs(registry_diff)

    def _mlflow_log_apply_diffs(self, registry_diff: RegistryDiff):
        """Log apply operation to MLflow ops experiment."""
        try:
            if self.mlflow is None or not self.config.mlflow.log_operations:
                return
            from feast.diff.property_diff import TransitionType

            objects: List[Any] = []
            transition_types: Dict[str, str] = {}
            for feast_object_diff in registry_diff.feast_object_diffs:
                obj = (
                    feast_object_diff.new_feast_object
                    or feast_object_diff.current_feast_object
                )
                if obj is None:
                    continue
                tt = feast_object_diff.transition_type
                if tt == TransitionType.UNCHANGED:
                    continue
                objects.append(obj)
                transition_types[feast_object_diff.name] = tt.name
            if objects:
                self._mlflow_log_apply(objects, transition_types=transition_types)
        except Exception as e:
            _logger.debug("MLflow apply logging failed: %s", e)

    def _emit_openlineage_apply_diffs(self, registry_diff: RegistryDiff):
        """Emit OpenLineage events for objects applied via diffs."""
        if self.openlineage_emitter is None:
            return

        # Collect all objects that were added or updated
        objects: List[Any] = []
        for feast_object_diff in registry_diff.feast_object_diffs:
            if feast_object_diff.new_feast_object is not None:
                objects.append(feast_object_diff.new_feast_object)

        if objects:
            self._emit_openlineage_apply(objects)

    def apply(
        self,
        objects: Union[
            Project,
            DataSource,
            Entity,
            FeatureView,
            OnDemandFeatureView,
            BatchFeatureView,
            StreamFeatureView,
            LabelView,
            FeatureService,
            ValidationReference,
            Permission,
            List[FeastObject],
        ],
        objects_to_delete: Optional[List[FeastObject]] = None,
        partial: bool = True,
        skip_feature_view_validation: bool = False,
        no_promote: bool = False,
    ):
        """Register objects to metadata store and update related infrastructure.

        The apply method registers one or more definitions (e.g., Entity, FeatureView) and registers or updates these
        objects in the Feast registry. Once the apply method has updated the infrastructure (e.g., create tables in
        an online store), it will commit the updated registry. All operations are idempotent, meaning they can safely
        be rerun.

        Note: The apply method does NOT delete objects that are removed from the provided list. To delete objects
        from the registry, use explicit delete methods like delete_feature_view(), delete_feature_service(), or
        pass objects to the objects_to_delete parameter with partial=False.

        Args:
            objects: A single object, or a list of objects that should be registered with the Feature Store.
            objects_to_delete: A list of objects to be deleted from the registry and removed from the
                provider's infrastructure. This deletion will only be performed if partial is set to False.
            partial: If True, apply will only handle the specified objects; if False, apply will also delete
                all the objects in objects_to_delete, and tear down any associated cloud resources.
            skip_feature_view_validation: If True, skip validation of feature views. This can be useful when the validation
                system is being overly strict. Use with caution and report any issues on GitHub. Default is False.

        Raises:
            ValueError: The 'objects' parameter could not be parsed properly.

        Examples:
            Register an Entity and a FeatureView.

            >>> from feast import FeatureStore, Entity, FeatureView, Feature, FileSource, RepoConfig
            >>> from datetime import timedelta
            >>> fs = FeatureStore(repo_path="project/feature_repo")
            >>> driver = Entity(name="driver_id", description="driver id")
            >>> driver_hourly_stats = FileSource(
            ...     path="data/driver_stats.parquet",
            ...     timestamp_field="event_timestamp",
            ...     created_timestamp_column="created",
            ... )
            >>> driver_hourly_stats_view = FeatureView(
            ...     name="driver_hourly_stats",
            ...     entities=[driver],
            ...     ttl=timedelta(seconds=86400 * 1),
            ...     source=driver_hourly_stats,
            ... )
            >>> fs.apply([driver_hourly_stats_view, driver]) # register entity and feature view
        """
        # TODO: Add locking
        if not isinstance(objects, Iterable):
            objects = [objects]
        assert isinstance(objects, list)
        if not objects_to_delete:
            objects_to_delete = []

        # Separate all objects into entities, feature services, and different feature view types.
        projects_to_update = [ob for ob in objects if isinstance(ob, Project)]
        if len(projects_to_update) > 1:
            raise ValueError("Only one project can be applied at a time.")
        entities_to_update = [ob for ob in objects if isinstance(ob, Entity)]
        views_to_update = [
            ob
            for ob in objects
            if (
                # BFVs are not handled separately from FVs right now.
                (isinstance(ob, FeatureView) or isinstance(ob, BatchFeatureView))
                and not isinstance(ob, StreamFeatureView)
            )
        ]
        sfvs_to_update = [ob for ob in objects if isinstance(ob, StreamFeatureView)]
        lvs_to_update = [ob for ob in objects if isinstance(ob, LabelView)]
        odfvs_to_update = [ob for ob in objects if isinstance(ob, OnDemandFeatureView)]
        odfvs_with_writes_to_update = [
            ob
            for ob in objects
            if isinstance(ob, OnDemandFeatureView) and ob.write_to_online_store
        ]
        services_to_update = [ob for ob in objects if isinstance(ob, FeatureService)]
        data_sources_set_to_update = {
            ob for ob in objects if isinstance(ob, DataSource)
        }
        validation_references_to_update = [
            ob for ob in objects if isinstance(ob, ValidationReference)
        ]
        permissions_to_update = [ob for ob in objects if isinstance(ob, Permission)]

        batch_sources_to_add: List[DataSource] = []
        for data_source in data_sources_set_to_update:
            if (
                isinstance(data_source, PushSource)
                or isinstance(data_source, KafkaSource)
                or isinstance(data_source, KinesisSource)
            ):
                assert data_source.batch_source
                batch_sources_to_add.append(data_source.batch_source)
        for batch_source in batch_sources_to_add:
            data_sources_set_to_update.add(batch_source)

        for fv in itertools.chain(
            views_to_update, sfvs_to_update, odfvs_with_writes_to_update
        ):
            if isinstance(fv, FeatureView) and fv.batch_source:
                data_sources_set_to_update.add(fv.batch_source)
            if hasattr(fv, "stream_source"):
                if fv.stream_source:
                    data_sources_set_to_update.add(fv.stream_source)
            if isinstance(fv, OnDemandFeatureView):
                for source_fvp in fv.source_feature_view_projections:
                    odfv_batch_source: Optional[DataSource] = (
                        fv.source_feature_view_projections[source_fvp].batch_source
                    )
                    if odfv_batch_source is not None:
                        data_sources_set_to_update.add(odfv_batch_source)
            else:
                pass

        for lv in lvs_to_update:
            if lv.source is not None:
                data_sources_set_to_update.add(lv.source)
                if isinstance(lv.source, PushSource) and lv.source.batch_source:
                    data_sources_set_to_update.add(lv.source.batch_source)

        for odfv in odfvs_to_update:
            for v in odfv.source_request_sources.values():
                data_sources_set_to_update.add(v)

        data_sources_to_update = list(data_sources_set_to_update)

        # Handle all entityless feature views by using DUMMY_ENTITY as a placeholder entity.
        entities_to_update.append(DUMMY_ENTITY)

        # Validate all feature views and data sources, then make inferences.
        if not skip_feature_view_validation:
            self._validate_all_feature_views(
                views_to_update,
                odfvs_to_update,
                sfvs_to_update,
                lvs_to_update,
            )
        all_fvs_for_validation = [
            *views_to_update,
            *odfvs_to_update,
            *sfvs_to_update,
            *(lvs_to_update or []),
        ]
        _validate_data_sources(
            data_sources_to_update,
            all_feature_views=all_fvs_for_validation,
        )
        self._make_inferences(
            data_sources_to_update,
            entities_to_update,
            views_to_update,
            odfvs_to_update,
            sfvs_to_update,
            services_to_update,
            lvs_to_update,
        )

        # Add all objects to the registry and update the provider's infrastructure.
        for project in projects_to_update:
            self.registry.apply_project(project, commit=False)
        for ds in data_sources_to_update:
            self.registry.apply_data_source(ds, project=self.project, commit=False)
        for view in itertools.chain(
            views_to_update, odfvs_to_update, sfvs_to_update, lvs_to_update
        ):
            self.registry.apply_feature_view(
                view, project=self.project, commit=False, no_promote=no_promote
            )
        for ent in entities_to_update:
            self.registry.apply_entity(ent, project=self.project, commit=False)

        for feature_service in services_to_update:
            self.registry.apply_feature_service(
                feature_service, project=self.project, commit=False
            )
        for validation_references in validation_references_to_update:
            self.registry.apply_validation_reference(
                validation_references, project=self.project, commit=False
            )
        for permission in permissions_to_update:
            self.registry.apply_permission(
                permission, project=self.project, commit=False
            )

        entities_to_delete = []
        views_to_delete = []
        sfvs_to_delete = []
        permissions_to_delete = []
        if not partial:
            # Delete all registry objects that should not exist.
            entities_to_delete = [
                ob for ob in objects_to_delete if isinstance(ob, Entity)
            ]
            views_to_delete = [
                ob
                for ob in objects_to_delete
                if (
                    (isinstance(ob, FeatureView) or isinstance(ob, BatchFeatureView))
                    and not isinstance(ob, StreamFeatureView)
                )
            ]
            odfvs_to_delete = [
                ob for ob in objects_to_delete if isinstance(ob, OnDemandFeatureView)
            ]
            sfvs_to_delete = [
                ob for ob in objects_to_delete if isinstance(ob, StreamFeatureView)
            ]
            services_to_delete = [
                ob for ob in objects_to_delete if isinstance(ob, FeatureService)
            ]
            data_sources_to_delete = [
                ob for ob in objects_to_delete if isinstance(ob, DataSource)
            ]
            validation_references_to_delete = [
                ob for ob in objects_to_delete if isinstance(ob, ValidationReference)
            ]
            permissions_to_delete = [
                ob for ob in objects_to_delete if isinstance(ob, Permission)
            ]
            lvs_to_delete = [
                ob for ob in objects_to_delete if isinstance(ob, LabelView)
            ]
            saved_datasets_to_delete = [
                ob for ob in objects_to_delete if isinstance(ob, SavedDataset)
            ]

            for data_source in data_sources_to_delete:
                self.registry.delete_data_source(
                    data_source.name, project=self.project, commit=False
                )
            for entity in entities_to_delete:
                self.registry.delete_entity(
                    entity.name, project=self.project, commit=False
                )
            for view in views_to_delete:
                self.registry.delete_feature_view(
                    view.name, project=self.project, commit=False
                )
            for odfv in odfvs_to_delete:
                self.registry.delete_feature_view(
                    odfv.name, project=self.project, commit=False
                )
            for sfv in sfvs_to_delete:
                self.registry.delete_feature_view(
                    sfv.name, project=self.project, commit=False
                )
            for lv in lvs_to_delete:
                self.registry.delete_feature_view(
                    lv.name, project=self.project, commit=False
                )
            for service in services_to_delete:
                self.registry.delete_feature_service(
                    service.name, project=self.project, commit=False
                )
            for validation_references in validation_references_to_delete:
                self.registry.delete_validation_reference(
                    validation_references.name, project=self.project, commit=False
                )
            for saved_dataset in saved_datasets_to_delete:
                self.registry.delete_saved_dataset(
                    saved_dataset.name, project=self.project, commit=False
                )
            for permission in permissions_to_delete:
                self.registry.delete_permission(
                    permission.name, project=self.project, commit=False
                )

        tables_to_delete: List[FeatureView] = (
            views_to_delete + sfvs_to_delete + lvs_to_delete  # type: ignore
            if not partial
            else []
        )
        tables_to_keep: List[
            Union[FeatureView, StreamFeatureView, OnDemandFeatureView, LabelView]
        ] = (
            views_to_update
            + sfvs_to_update
            + odfvs_with_writes_to_update
            + lvs_to_update
        )  # type: ignore

        self._get_provider().update_infra(
            project=self.project,
            tables_to_delete=tables_to_delete,
            tables_to_keep=tables_to_keep,
            entities_to_delete=entities_to_delete if not partial else [],
            entities_to_keep=entities_to_update,
            partial=partial,
        )

        self.registry.commit()

        # Refresh the registry cache to ensure that changes are immediately visible
        # This is especially important for UI and other clients that may be reading
        # from the registry, as it ensures they see the updated state without waiting
        # for the cache TTL to expire.
        #
        # Behavior by cache_mode:
        # - sync mode: Immediate consistency - refresh after apply
        # - thread mode: Eventual consistency - skip refresh, background thread handles it
        if self.config.registry.cache_mode == "sync":
            self.refresh_registry()

        # Emit OpenLineage events for applied objects
        self._emit_openlineage_apply(objects)

        # Emit MLflow events for applied objects (Phase 7)
        self._mlflow_log_apply(objects)

    def _mlflow_log_apply(
        self,
        objects: List[Any],
        transition_types: Optional[Dict[str, str]] = None,
    ):
        """Log applied objects to MLflow ops experiment."""
        try:
            if self.mlflow is None or not self.config.mlflow.log_operations:
                return
            self.mlflow.log_apply(
                changed_objects=objects,
                transition_types=transition_types,
            )
        except Exception as e:
            _logger.debug("MLflow apply logging failed: %s", e)

    def _emit_openlineage_apply(self, objects: List[Any]):
        """Emit OpenLineage events for applied objects.

        Skips when using a remote registry — the RegistryServer already
        emits OL events in its Apply* handlers, so emitting here would
        double-count every object.
        """
        if self.openlineage_emitter is None:
            return
        from feast.infra.registry.remote import RemoteRegistry

        if isinstance(self._registry, RemoteRegistry):
            return
        try:
            self.openlineage_emitter.emit_apply(objects, self.project)
        except Exception as e:
            warnings.warn(f"Failed to emit OpenLineage apply events: {e}")

    def teardown(self):
        """Tears down all local and cloud resources for the feature store."""
        from feast.constants import PROTECTED_PROJECT_TAG

        # Prevent teardown of protected projects
        try:
            current = self.registry.get_project(name=self.project, allow_cache=False)
            if current and current.tags.get(PROTECTED_PROJECT_TAG) == "true":
                raise ValueError(
                    f'Teardown is not allowed on protected project "{self.project}". '
                    "Protected projects are managed externally and cannot be torn down via Feast."
                )
        except ValueError:
            raise
        except Exception:
            pass

        tables: List[BaseFeatureView] = []
        tables.extend(self.list_feature_views())
        tables.extend(self.list_label_views())

        entities = self.list_entities()

        # Computed before teardown_infra: building infra objects can open
        # connections (a SqliteTable creates its database file), which must not
        # happen once the provider has removed them.
        remaining_infra = self._infra_remaining_after_teardown(tables)

        self._get_provider().teardown_infra(self.project, tables, entities)  # type: ignore[arg-type]

        # Forget the torn-down infra objects, otherwise the next apply diffs
        # against them and does not re-create the tables. This runs while the
        # project is still registered, so the file registry does not re-create
        # it. SQL registries also drop the record in delete_project.
        self.registry.update_infra(remaining_infra, self.project, commit=True)

        try:
            self.registry.delete_project(self.project)
        except (ProjectNotFoundException, ProjectObjectNotFoundException):
            pass

        self._teardown_openlineage()

    def _infra_remaining_after_teardown(self, tables: List[BaseFeatureView]) -> Infra:
        """Returns the tracked infra minus the objects that tearing down `tables` removes.

        The file registry keeps a single infra record for every project in it,
        so it can't simply be cleared: records of other projects' tables must
        survive, or a later apply of those projects can't reconcile them.
        """
        torn_down_views = RegistryProto()
        for table in tables:
            if isinstance(table, LabelView):
                torn_down_views.label_views.append(table.to_proto())
            elif isinstance(table, StreamFeatureView):
                torn_down_views.stream_feature_views.append(table.to_proto())
            else:
                torn_down_views.feature_views.append(table.to_proto())
        torn_down = [
            infra_object.to_infra_object_proto()
            for infra_object in self._get_provider()
            .plan_infra(self.config, torn_down_views)
            .infra_objects
        ]

        current_infra = self.registry.get_infra(self.project)
        return Infra(
            infra_objects=[
                infra_object
                for infra_object in current_infra.infra_objects
                if infra_object.to_infra_object_proto() not in torn_down
            ]
        )

    def _teardown_openlineage(self):
        """Clean up OpenLineage data for this project's namespace during teardown."""
        try:
            emitter = self.openlineage_emitter
            if emitter is not None:
                emitter.teardown_project(self.project)
        except Exception as e:
            warnings.warn(f"Failed to clean up OpenLineage data during teardown: {e}")

    def get_historical_features(
        self,
        entity_df: Optional[Union[pd.DataFrame, str]] = None,
        features: Union[List[str], FeatureService] = [],
        full_feature_names: bool = False,
        start_date: Optional[datetime] = None,
        end_date: Optional[datetime] = None,
        filter_by_created_timestamp: bool = False,
    ) -> RetrievalJob:
        """Enrich an entity dataframe with historical feature values for either training or batch scoring.

        This method joins historical feature data from one or more feature views to an entity dataframe by using a time
        travel join. Alternatively, features can be retrieved for a specific timestamp range without requiring an entity
        dataframe.

        Each feature view is joined to the entity dataframe using all entities configured for the respective feature
        view. All configured entities must be available in the entity dataframe. Therefore, the entity dataframe must
        contain all entities found in all feature views, but the individual feature views can have different entities.

        Time travel is based on the configured TTL for each feature view. A shorter TTL will limit the
        amount of scanning that will be done in order to find feature data for a specific entity key. Setting a short
        TTL may result in null values being returned.

        Args:
            features: The list of features that should be retrieved from the offline store. These features can be
                specified either as a list of string feature references or as a feature service. String feature
                references must have format "feature_view:feature", e.g. "customer_fv:daily_transactions".
            entity_df (Optional[Union[pd.DataFrame, str]]): An entity dataframe is a collection of rows containing all entity
                columns (e.g., customer_id, driver_id) on which features need to be joined, as well as a event_timestamp
                column used to ensure point-in-time correctness. Either a Pandas DataFrame can be provided or a string
                SQL query. The query must be of a format supported by the configured offline store (e.g., BigQuery).
                If not provided, features will be retrieved for the specified timestamp range without entity joins.
            full_feature_names: If True, feature names will be prefixed with the corresponding feature view name,
                changing them from the format "feature" to "feature_view__feature" (e.g. "daily_transactions"
                changes to "customer_fv__daily_transactions").
            start_date (Optional[datetime]): Start date for the timestamp range when retrieving features without entity_df.
                Required when entity_df is not provided.
            end_date (Optional[datetime]): End date for the timestamp range when retrieving features without entity_df.
                Required when entity_df is not provided. By default, the current time is used.
            filter_by_created_timestamp (bool): If True, exclude feature values whose created timestamp
                (the batch source's ``created_timestamp_column``) is later than the entity row's event
                timestamp, so retrieval only reflects what was known at the event time and backfilled
                values cannot leak into training data. Feature views without a
                ``created_timestamp_column`` are unaffected. Defaults to False.

        Returns:
            RetrievalJob which can be used to materialize the results.

        Raises:
            ValueError: Both or neither of features and feature_refs are specified.

        Examples:
            Retrieve historical features from a local offline store.

            >>> from feast import FeatureStore, RepoConfig
            >>> import pandas as pd
            >>> fs = FeatureStore(repo_path="project/feature_repo")
            >>> entity_df = pd.DataFrame.from_dict(
            ...     {
            ...         "driver_id": [1001, 1002],
            ...         "event_timestamp": [
            ...             datetime(2021, 4, 12, 10, 59, 42),
            ...             datetime(2021, 4, 12, 8, 12, 10),
            ...         ],
            ...     }
            ... )
            >>> retrieval_job = fs.get_historical_features(
            ...     entity_df=entity_df,
            ...     features=[
            ...         "driver_hourly_stats:conv_rate",
            ...         "driver_hourly_stats:acc_rate",
            ...         "driver_hourly_stats:avg_daily_trips",
            ...     ],
            ... )
            >>> feature_data = retrieval_job.to_df()
        """

        if entity_df is not None and (start_date is not None or end_date is not None):
            raise ValueError(
                "Cannot specify both entity_df and start_date/end_date. Use either entity_df for entity-based retrieval or start_date/end_date for timestamp range retrieval."
            )

        if entity_df is None and end_date is None:
            end_date = datetime.now(tz=_timezone.utc)

        _feature_refs = utils._get_features(
            self.registry, self.project, features, allow_cache=True
        )
        (
            all_feature_views,
            all_on_demand_feature_views,
        ) = utils._get_feature_views_to_use(self.registry, self.project, features)

        # TODO(achal): _group_feature_refs returns the on demand feature views, but it's not passed into the provider.
        # This is a weird interface quirk - we should revisit the `get_historical_features` to
        # pass in the on demand feature views as well.

        # Deliberately disable writing to online store for ODFVs during historical retrieval
        # since it's not applicable in this context.
        # This does not change the output, since it forces to recompute ODFVs on historical retrieval
        # but that is fine, since ODFVs precompute does not to work for historical retrieval (as per docs), only for online retrieval
        # Copy to avoid side effects outside of this method
        all_on_demand_feature_views = copy.deepcopy(all_on_demand_feature_views)

        for odfv in all_on_demand_feature_views:
            odfv.write_to_online_store = False

        fvs, odfvs = utils._group_feature_refs(
            _feature_refs,
            all_feature_views,
            all_on_demand_feature_views,
        )
        feature_views = list(view for view, _ in fvs)
        on_demand_feature_views = list(view for view, _ in odfvs)

        # ODFV source FV dependencies (e.g. driver_stats:conv_rate) are resolved
        # by _group_feature_refs and included in `fvs`, but not in _feature_refs.
        # Offline stores use feature_refs to map which features to fetch from each
        # FV, so we must include these implicit dependency refs.
        _feature_refs_for_provider = list(_feature_refs)
        existing_refs = set(_feature_refs)
        for view, feats in fvs:
            for feat in feats:
                ref = f"{view.projection.name_to_use()}:{feat}"
                if ref not in existing_refs:
                    _feature_refs_for_provider.append(ref)
                    existing_refs.add(ref)

        # The dependency refs added above are only needed to compute the ODFVs, so
        # their columns are dropped from the result unless a requested feature or
        # an entity_df column has the same name.
        def _column_name(ref: str) -> str:
            view_name, feature_name = ref.split(":", 1)
            return (
                f"{view_name}__{feature_name}" if full_feature_names else feature_name
            )

        kept_columns = {_column_name(ref) for ref in _feature_refs}
        if isinstance(entity_df, pd.DataFrame):
            kept_columns.update(entity_df.columns)
        unrequested_odfv_input_columns = frozenset(
            _column_name(ref)
            for ref in _feature_refs_for_provider[len(_feature_refs) :]
            if _column_name(ref) not in kept_columns
        )

        # Check that the right request data is present in the entity_df
        if type(entity_df) == pd.DataFrame:
            if self.config.coerce_tz_aware:
                entity_df = utils.make_df_tzaware(cast(pd.DataFrame, entity_df))
            for odfv in on_demand_feature_views:
                odfv_request_data_schema = odfv.get_request_data_schema()
                for feature_name in odfv_request_data_schema.keys():
                    if feature_name not in entity_df.columns:
                        raise RequestDataNotFoundInEntityDfException(
                            feature_name=feature_name,
                            feature_view_name=odfv.name,
                        )

        utils._validate_feature_refs(_feature_refs, full_feature_names)
        provider = self._get_provider()

        # Optional kwargs
        kwargs: Dict[str, Any] = {}
        if start_date is not None:
            kwargs["start_date"] = start_date
        if end_date is not None:
            kwargs["end_date"] = end_date
        if filter_by_created_timestamp:
            kwargs["filter_by_created_timestamp"] = filter_by_created_timestamp

        _retrieval_start = time.monotonic()

        job = provider.get_historical_features(
            self.config,
            feature_views,
            _feature_refs_for_provider,
            entity_df,
            self.registry,
            self.project,
            full_feature_names,
            **kwargs,
        )
        if unrequested_odfv_input_columns:
            job._unrequested_odfv_input_columns = unrequested_odfv_input_columns

        # Auto-log to MLflow if configured
        try:
            if self.mlflow is not None and self.config.mlflow.auto_log:
                _duration = time.monotonic() - _retrieval_start
                if isinstance(entity_df, pd.DataFrame):
                    _entity_count = len(entity_df)
                elif isinstance(entity_df, str):
                    _entity_count = -1
                else:
                    _entity_count = 0
                _fs = features if isinstance(features, FeatureService) else None
                _fs_name = (
                    features.name
                    if isinstance(features, FeatureService)
                    else self._resolve_feature_service_name(_feature_refs)
                )
                self.mlflow.log_feature_retrieval(
                    feature_refs=_feature_refs,
                    entity_count=_entity_count,
                    duration_seconds=_duration,
                    retrieval_type="historical",
                    feature_service=_fs,
                    feature_service_name=_fs_name,
                )

                self._log_entity_df_metadata(
                    entity_df, start_date=start_date, end_date=end_date
                )

                if self.config.mlflow.auto_log_entity_df:
                    self._log_entity_df_artifact(entity_df)
        except Exception as e:
            _logger.debug("MLflow auto-log failed for historical retrieval: %s", e)

        return job

    def create_saved_dataset(
        self,
        from_: RetrievalJob,
        name: str,
        storage: SavedDatasetStorage,
        tags: Optional[Dict[str, str]] = None,
        feature_service: Optional[FeatureService] = None,
        allow_overwrite: bool = False,
    ) -> SavedDataset:
        """
        Execute provided retrieval job and persist its outcome in given storage.
        Storage type (eg, BigQuery or Redshift) must be the same as globally configured offline store.
        After data successfully persisted saved dataset object with dataset metadata is committed to the registry.
        Name for the saved dataset should be unique within project, since it's possible to overwrite previously stored dataset
        with the same name.

        Args:
            from_: The retrieval job whose result should be persisted.
            name: The name of the saved dataset.
            storage: The saved dataset storage object indicating where the result should be persisted.
            tags (optional): A dictionary of key-value pairs to store arbitrary metadata.
            feature_service (optional): The feature service that should be associated with this saved dataset.
            allow_overwrite (optional): If True, the persisted result can overwrite an existing table or file.

        Returns:
            SavedDataset object with attached RetrievalJob

        Raises:
            ValueError if given retrieval job doesn't have metadata
        """
        if not flags_helper.is_test():
            warnings.warn(
                "Saving dataset is an experimental feature. "
                "This API is unstable and it could and most probably will be changed in the future. "
                "We do not guarantee that future changes will maintain backward compatibility.",
                RuntimeWarning,
            )

        if not from_.metadata:
            raise ValueError(
                f"The RetrievalJob {type(from_)} must implement the metadata property."
            )

        # Derive actual entity join keys from feature views rather than using
        # all metadata keys (which include ODFV request-data inputs).
        entity_join_keys: List[str] = []
        try:
            all_fv_join_keys: set = set()
            for feat_ref in from_.metadata.features:
                fv_name = feat_ref.split(":")[0]
                try:
                    fv = self.get_feature_view(fv_name)
                    for jk in fv.join_keys:
                        all_fv_join_keys.add(jk)
                except Exception:
                    pass
            if all_fv_join_keys:
                entity_join_keys = [
                    k for k in from_.metadata.keys if k in all_fv_join_keys
                ]
            else:
                entity_join_keys = list(from_.metadata.keys)
        except Exception:
            entity_join_keys = list(from_.metadata.keys)

        dataset = SavedDataset(
            name=name,
            features=from_.metadata.features,
            join_keys=entity_join_keys,
            full_feature_names=from_.full_feature_names,
            storage=storage,
            tags=tags,
            feature_service_name=feature_service.name if feature_service else None,
        )
        # Populate catalog fields (uuid, format, metadata_location, …) from
        # storage / lakehouse table format when the caller left them empty.
        dataset.fill_catalog_defaults()

        dataset.min_event_timestamp = from_.metadata.min_event_timestamp
        dataset.max_event_timestamp = from_.metadata.max_event_timestamp

        from_.persist(storage=storage, allow_overwrite=allow_overwrite)

        dataset = dataset.with_retrieval_job(
            self._get_provider().retrieve_saved_dataset(
                config=self.config, dataset=dataset
            )
        )

        self.registry.apply_saved_dataset(dataset, self.project, commit=True)
        return dataset

    def get_saved_dataset(self, name: str) -> SavedDataset:
        """
        Find a saved dataset in the registry by provided name and
        create a retrieval job to pull whole dataset from storage (offline store).

        If dataset couldn't be found by provided name SavedDatasetNotFound exception will be raised.

        Data will be retrieved from globally configured offline store.

        Returns:
            SavedDataset with RetrievalJob attached

        Raises:
            SavedDatasetNotFound
        """
        if not flags_helper.is_test():
            warnings.warn(
                "Retrieving datasets is an experimental feature. "
                "This API is unstable and it could and most probably will be changed in the future. "
                "We do not guarantee that future changes will maintain backward compatibility.",
                RuntimeWarning,
            )

        dataset = self.registry.get_saved_dataset(name, self.project)
        provider = self._get_provider()

        retrieval_job = provider.retrieve_saved_dataset(
            config=self.config, dataset=dataset
        )
        return dataset.with_retrieval_job(retrieval_job)

    def get_saved_dataset_by_uuid(self, asset_uuid: str) -> SavedDataset:
        """Find a saved dataset by stable ``uuid`` and attach a retrieval job."""
        if not flags_helper.is_test():
            warnings.warn(
                "Retrieving datasets is an experimental feature. "
                "This API is unstable and it could and most probably will be changed in the future. "
                "We do not guarantee that future changes will maintain backward compatibility.",
                RuntimeWarning,
            )
        dataset = self.registry.get_saved_dataset_by_uuid(asset_uuid, self.project)
        retrieval_job = self._get_provider().retrieve_saved_dataset(
            config=self.config, dataset=dataset
        )
        return dataset.with_retrieval_job(retrieval_job)

    def list_saved_datasets_by_label(
        self, label: str, allow_cache: bool = False
    ) -> List[SavedDataset]:
        """List saved datasets that carry a catalog label."""
        return self.registry.list_saved_datasets_by_label(
            self.project, label, allow_cache=allow_cache
        )

    def create_dataset_from_retrieval(
        self,
        name: str,
        entity_df: "pd.DataFrame",
        features: Union[List[str], "FeatureService"],
        storage: "SavedDatasetStorage",
        tags: Optional[Dict[str, str]] = None,
        allow_overwrite: bool = False,
    ) -> "SavedDataset":
        """Run historical retrieval and persist the result as a saved dataset.

        This is a convenience method that combines get_historical_features and
        create_saved_dataset into a single call.

        Args:
            name: Name for the saved dataset (must be unique within project).
            entity_df: DataFrame with entity columns and event_timestamp.
            features: Feature references or a FeatureService.
            storage: Storage backend to persist the dataset to.
            tags: Optional key-value metadata.
            allow_overwrite: Whether to overwrite existing data at storage path.

        Returns:
            The created SavedDataset with retrieval job attached.
        """
        retrieval_job = self.get_historical_features(
            entity_df=entity_df, features=features
        )
        return self.create_saved_dataset(
            from_=retrieval_job,
            name=name,
            storage=storage,
            tags=tags,
            allow_overwrite=allow_overwrite,
        )

    def retrieve_dataset_data(
        self,
        name: str,
        limit: int = 10,
    ) -> "pd.DataFrame":
        """Retrieve preview data from a saved dataset's storage.

        Args:
            name: Name of the saved dataset in the registry.
            limit: Maximum number of rows to return.

        Returns:
            pandas DataFrame with up to `limit` rows from the dataset.

        Raises:
            SavedDatasetNotFound: If the dataset doesn't exist.
            ValueError: If data cannot be retrieved from storage.
        """
        dataset = self.registry.get_saved_dataset(name, self.project)
        provider = self._get_provider()

        try:
            retrieval_job = provider.retrieve_saved_dataset(
                config=self.config, dataset=dataset
            )
            df = retrieval_job.to_df()
        except Exception as e:
            raise ValueError(f"Unable to load preview for dataset '{name}': {e}") from e

        if df.empty:
            return df
        return df.head(limit)

    def _materialize_odfv(
        self,
        feature_view: OnDemandFeatureView,
        start_date: datetime,
        end_date: datetime,
        full_feature_names: bool,
    ):
        """Helper to materialize a single OnDemandFeatureView."""
        if not feature_view.source_feature_view_projections:
            _logger.warning(
                "ODFV %s materialization: No source feature views found.",
                feature_view.name,
            )
            return
        start_date = utils.make_tzaware(start_date)
        end_date = utils.make_tzaware(end_date)

        source_features_from_projections = []
        all_join_keys = set()
        entity_timestamp_col_names = set()
        source_fvs = {
            self._get_feature_view(p.name)
            for p in feature_view.source_feature_view_projections.values()
        }

        for source_fv in source_fvs:
            all_join_keys.update(source_fv.join_keys)
            if source_fv.batch_source:
                entity_timestamp_col_names.add(source_fv.batch_source.timestamp_field)

        for proj in feature_view.source_feature_view_projections.values():
            source_features_from_projections.extend(
                [f"{proj.name}:{f.name}" for f in proj.features]
            )

        all_join_keys = {key for key in all_join_keys if key}

        if not all_join_keys:
            _logger.warning(
                "ODFV %s materialization: No join keys found in source views. "
                "Cannot create entity_df. Skipping.",
                feature_view.name,
            )
            return

        if len(entity_timestamp_col_names) > 1:
            _logger.warning(
                "ODFV %s materialization: Found multiple timestamp columns in "
                "sources (%s). This is not supported. Skipping.",
                feature_view.name,
                entity_timestamp_col_names,
            )
            return

        if not entity_timestamp_col_names:
            _logger.warning(
                "ODFV %s materialization: No batch sources with timestamp "
                "columns found for sources. Skipping.",
                feature_view.name,
            )
            return

        event_timestamp_col = list(entity_timestamp_col_names)[0]
        all_source_dfs = []
        provider = self._get_provider()

        for source_fv in source_fvs:
            if not source_fv.batch_source:
                continue

            # The offline store reads the columns by their names in the source, so
            # undo the field mapping for the query and apply it to the result.
            (
                join_key_columns,
                feature_name_columns,
                timestamp_field,
                created_timestamp_column,
            ) = utils._get_column_names(
                source_fv,
                [
                    self.registry.get_entity(entity_name, self.project)
                    for entity_name in source_fv.entities
                ],
            )
            job = provider.offline_store.pull_latest_from_table_or_query(
                config=self.config,
                data_source=source_fv.batch_source,
                join_key_columns=join_key_columns,
                feature_name_columns=feature_name_columns,
                timestamp_field=timestamp_field,
                created_timestamp_column=created_timestamp_column,
                start_date=start_date,
                end_date=end_date,
            )
            df = job.to_df().rename(
                columns={
                    **(source_fv.batch_source.field_mapping or {}),
                    timestamp_field: event_timestamp_col,
                }
            )
            if not df.empty:
                all_source_dfs.append(df)

        if not all_source_dfs:
            _logger.warning(
                "No source data found for ODFV %s in the given time range. "
                "Skipping materialization.",
                feature_view.name,
            )
            return

        entity_df_cols = list(all_join_keys) + [event_timestamp_col]
        all_sources_combined_df = pd.concat(all_source_dfs, ignore_index=True)
        if all_sources_combined_df.empty:
            return

        entity_df = (
            all_sources_combined_df[entity_df_cols]
            .drop_duplicates()
            .reset_index(drop=True)
        )

        if event_timestamp_col != DEFAULT_ENTITY_DF_EVENT_TIMESTAMP_COL:
            entity_df = entity_df.rename(
                columns={event_timestamp_col: DEFAULT_ENTITY_DF_EVENT_TIMESTAMP_COL}
            )

        retrieval_job = self.get_historical_features(
            entity_df=entity_df,
            features=source_features_from_projections,
            full_feature_names=full_feature_names,
        )
        input_df = retrieval_job.to_df()
        transformed_df = self._transform_on_demand_feature_view_df(
            feature_view, input_df
        )
        self.write_to_online_store(feature_view.name, df=transformed_df)

    def _get_remote_materialize_url(self) -> str:
        """Get the feature server URL from online_store.path for remote materialization."""
        online_cfg = self.config.online_store
        url = getattr(online_cfg, "path", None)
        if not url:
            raise ValueError(
                "online_store.path must be set to use remote materialization. "
                "Configure online_store with type: remote and a valid path."
            )
        return url.rstrip("/")

    def _get_remote_http_session(self):
        """Get an HTTP session with auth configured for the feature server."""
        import requests

        auth_config = getattr(self.config, "auth_config", None)
        if auth_config and getattr(auth_config, "type", "no_auth") != "no_auth":
            from feast.permissions.client.http_auth_requests_wrapper import (
                get_http_auth_requests_session,
            )

            return get_http_auth_requests_session(auth_config)

        return requests.Session()

    def _is_remote_topology(self) -> bool:
        """True when this client talks to a remote feature server for online ops."""
        return getattr(self.config.online_store, "type", None) == "remote"

    def _post_to_feature_server(
        self,
        endpoint: str,
        payload: Dict[str, Any],
        query_params: Optional[Dict[str, str]] = None,
    ) -> Dict[str, Any]:
        """POST JSON to the feature server; raise on 409 / 4xx / 5xx."""
        url = f"{self._get_remote_materialize_url()}{endpoint}"
        session = self._get_remote_http_session()
        cert = getattr(self.config.online_store, "cert", "") or ""
        verify: Any = cert if cert else True
        try:
            response = session.post(
                url,
                json=payload,
                params=query_params or {},
                verify=verify,
            )
            if response.status_code == 409:
                try:
                    detail = response.json()
                    message = detail.get("error", response.text)
                except Exception:
                    message = response.text
                raise RuntimeError(
                    f"Remote materialization conflict (409): {message}"
                ) from None
            if response.status_code >= 400:
                raise RuntimeError(
                    f"Remote materialization failed "
                    f"({response.status_code}): {response.text}"
                )
            if not response.content:
                return {}
            try:
                return response.json()
            except Exception:
                return {"status": "accepted", "raw": response.text}
        finally:
            session.close()

    def _delegate_remote_materialize(
        self,
        endpoint: str,
        payload: Dict[str, Any],
        force: bool = False,
        run_async: bool = False,
    ) -> None:
        """POST materialize to the feature server.

        When run_async=False (default), omits async and blocks until the server
        finishes synchronous materialization (HTTP response).
        When run_async=True, sends ?async=true and returns after 202.
        force=True is only valid with run_async=True (server force applies to async).
        """
        if force and not run_async:
            raise ValueError(
                "force=True requires run_async=True. "
                "force only overrides stuck MATERIALIZING on the async path."
            )

        query_params: Dict[str, str] = {}
        if run_async:
            query_params["async"] = "true"
        if force:
            query_params["force"] = "true"

        result = self._post_to_feature_server(endpoint, payload, query_params or None)
        if run_async:
            _logger.info("Remote materialization accepted (%s): %s", endpoint, result)
        else:
            _logger.info("Remote materialization completed (%s): %s", endpoint, result)

    def materialize_incremental(
        self,
        end_date: datetime,
        feature_views: Optional[List[str]] = None,
        full_feature_names: bool = False,
        version: Optional[str] = None,
        force: bool = False,
        run_async: bool = False,
    ) -> None:
        """
        Materialize incremental new data from the offline store into the online store.

        This method loads incremental new feature data up to the specified end time from either
        the specified feature views, or all feature views if none are specified,
        into the online store where it is available for online serving. The start time of
        the interval materialized is either the most recent end time of a prior materialization or
        (now - ttl) if no such prior materialization exists.

        Args:
            end_date (datetime): End date for time range of data to materialize into the online store
            feature_views (List[str]): Optional list of feature view names. If selected, will only run
                materialization for the specified feature views.
            full_feature_names (bool): If True, feature names will be prefixed with the corresponding
                feature view name.
            version (str): Optional version to materialize (e.g., 'v2'). Requires feature_views
                with exactly one entry and enable_online_feature_view_versioning to be enabled.
            force (bool): When using remote topology with run_async=True, pass force=true to
                override stuck MATERIALIZING state on the feature server. Ignored for local topology.
            run_async (bool): When using remote topology, if False (default) POST without async and
                block until the server finishes sync materialization. If True, POST with ?async=true
                and return after 202. Ignored for local topology.

        Raises:
            Exception: A feature view being materialized does not have a TTL set.

        Examples:
            Materialize all features into the online store up to 5 minutes ago.

            >>> from feast import FeatureStore, RepoConfig
            >>> from datetime import datetime, timedelta
            >>> fs = FeatureStore(repo_path="project/feature_repo")
            >>> fs.materialize_incremental(end_date=_utc_now() - timedelta(minutes=5))
            Materializing...
            <BLANKLINE>
            ...
        """
        if self._is_remote_topology():
            payload: Dict[str, Any] = {
                "end_ts": end_date.isoformat(),
                "feature_views": feature_views,
                "full_feature_names": full_feature_names,
            }
            if version is not None:
                payload["version"] = version
            self._delegate_remote_materialize(
                "/materialize-incremental",
                payload,
                force=force,
                run_async=run_async,
            )
            return

        parsed_version = self._validate_materialize_version(version, feature_views)
        feature_views_to_materialize = self._get_feature_views_to_materialize(
            feature_views, version=parsed_version
        )
        _print_materialization_log(
            None,
            end_date,
            len(feature_views_to_materialize),
            self.config.online_store.type,
        )

        # Emit OpenLineage START event for incremental materialization
        ol_run_id = self._emit_openlineage_materialize_start(
            feature_views_to_materialize, None, end_date
        )

        _mat_start = time.monotonic()
        try:
            provider = self._get_provider()
            end_date_tz = utils.make_tzaware(end_date) or _utc_now()

            def tqdm_builder(length):
                return tqdm(total=length, ncols=100)

            # (feature_view, start_date) — start_date is always set before append
            regular_fvs_with_dates: list[tuple[Any, datetime]] = []

            for feature_view in feature_views_to_materialize:
                if isinstance(feature_view, OnDemandFeatureView):
                    if feature_view.write_to_online_store:
                        source_fvs = {
                            self._get_feature_view(p.name)
                            for p in feature_view.source_feature_view_projections.values()
                        }
                        max_ttl = timedelta(0)
                        for fv in source_fvs:
                            if fv.ttl and fv.ttl > max_ttl:
                                max_ttl = fv.ttl

                        if max_ttl.total_seconds() > 0:
                            odfv_start_date = end_date - max_ttl
                        else:
                            odfv_start_date = end_date - timedelta(weeks=52)

                        print(
                            f"{Style.BRIGHT + Fore.GREEN}{feature_view.name}{Style.RESET_ALL}:"
                        )
                        self._materialize_odfv(
                            feature_view,
                            odfv_start_date,
                            end_date,
                            full_feature_names=full_feature_names,
                        )
                    continue

                start_date = feature_view.most_recent_end_time
                if start_date is None:
                    if feature_view.ttl is None:
                        raise Exception(
                            f"No start time found for feature view {feature_view.name}. materialize_incremental() requires"
                            f" either a ttl to be set or for materialize() to have been run at least once."
                        )
                    elif feature_view.ttl.total_seconds() > 0:
                        start_date = _utc_now() - feature_view.ttl
                    else:
                        # TODO(felixwang9817): Find the earliest timestamp for this specific feature
                        # view from the offline store, and set the start date to that timestamp.
                        print(
                            f"Since the ttl is 0 for feature view {Style.BRIGHT + Fore.GREEN}{feature_view.name}{Style.RESET_ALL}, "
                            "the start date will be set to 1 year before the current time."
                        )
                        start_date = _utc_now() - timedelta(weeks=52)

                start_date = utils.make_tzaware(start_date)
                print(
                    f"{Style.BRIGHT + Fore.GREEN}{feature_view.name}{Style.RESET_ALL}"
                    f" from {Style.BRIGHT + Fore.GREEN}{utils.make_tzaware(start_date.replace(microsecond=0))}{Style.RESET_ALL}"
                    f" to {Style.BRIGHT + Fore.GREEN}{utils.make_tzaware(end_date.replace(microsecond=0))}{Style.RESET_ALL}:"
                )

                regular_fvs_with_dates.append((feature_view, start_date))

            # batch_engine is on PassthroughProvider (concrete); same access as
            # _submit_and_process_materialization_jobs via untyped provider.
            batch_engine = getattr(provider, "batch_engine", None)
            if batch_engine and getattr(batch_engine, "supports_batch", False):
                self._materialize_fvs_batch(
                    provider,
                    regular_fvs_with_dates,
                    end_date_tz,
                    tqdm_builder,
                    openlineage_run_id=ol_run_id,
                )
            else:
                for feature_view, start_date in regular_fvs_with_dates:
                    previous_state = getattr(feature_view, "state", None)
                    if previous_state == FeatureViewState.MATERIALIZING:
                        previous_state = FeatureViewState.GENERATED
                    elif (
                        hasattr(feature_view, "state")
                        and feature_view.state != FeatureViewState.STATE_UNSPECIFIED
                    ):
                        if not feature_view.state.can_transition_to(
                            FeatureViewState.MATERIALIZING
                        ):
                            raise ValueError(
                                f"FeatureView {feature_view.name} cannot transition "
                                f"from {feature_view.state.name} to MATERIALIZING."
                            )
                        feature_view.state = FeatureViewState.MATERIALIZING
                        self.registry.apply_feature_view(
                            feature_view, self.project, commit=True
                        )

                    fv_start = time.monotonic()
                    fv_success = True
                    try:
                        provider.materialize_single_feature_view(
                            config=self.config,
                            feature_view=feature_view,
                            start_date=start_date,
                            end_date=end_date_tz,
                            registry=self.registry,
                            project=self.project,
                            tqdm_builder=tqdm_builder,
                        )
                    except Exception:
                        fv_success = False
                        if (
                            hasattr(feature_view, "state")
                            and previous_state is not None
                            and previous_state != FeatureViewState.STATE_UNSPECIFIED
                        ):
                            feature_view.state = previous_state
                            self.registry.apply_feature_view(
                                feature_view, self.project, commit=True
                            )
                        raise
                    finally:
                        _tracker = _get_track_materialization()
                        if _tracker is not None:
                            _tracker(
                                feature_view.name,
                                fv_success,
                                time.monotonic() - fv_start,
                            )

                    self.registry.apply_materialization(
                        feature_view,
                        self.project,
                        start_date,
                        end_date_tz,
                    )

            materialized_fv_names = [
                fv.name
                for fv in feature_views_to_materialize
                if not isinstance(fv, OnDemandFeatureView)
            ]
            if materialized_fv_names:
                self._precompute_affected_services(materialized_fv_names)

            # Emit OpenLineage COMPLETE event
            self._emit_openlineage_materialize_complete(
                ol_run_id, feature_views_to_materialize
            )

            # Emit MLflow event for materialization (Phase 7)
            _mat_duration = time.monotonic() - _mat_start
            self._mlflow_log_materialize(
                feature_views_to_materialize,
                None,
                end_date,
                _mat_duration,
                incremental=True,
            )
        except Exception as e:
            # Emit OpenLineage FAIL event
            self._emit_openlineage_materialize_fail(ol_run_id, str(e))
            raise

    def materialize(
        self,
        start_date: datetime,
        end_date: datetime,
        feature_views: Optional[List[str]] = None,
        disable_event_timestamp: bool = False,
        full_feature_names: bool = False,
        version: Optional[str] = None,
        force: bool = False,
        run_async: bool = False,
    ) -> None:
        """
        Materialize data from the offline store into the online store.

        This method loads feature data in the specified interval from either
        the specified feature views, or all feature views if none are specified,
        into the online store where it is available for online serving.

        Args:
            start_date (datetime): Start date for time range of data to materialize into the online store
            end_date (datetime): End date for time range of data to materialize into the online store
            feature_views (List[str]): Optional list of feature view names. If selected, will only run
                materialization for the specified feature views.
            disable_event_timestamp (bool): If True, materializes all available data (from 1970-01-01 up to the current UTC time). Rows keep their source event timestamps.
            full_feature_names (bool): If True, feature names will be prefixed with the corresponding
                feature view name.
            version (str): Optional version to materialize (e.g., 'v2'). Requires feature_views
                with exactly one entry and enable_online_feature_view_versioning to be enabled.
            force (bool): When using remote topology with run_async=True, pass force=true to
                override stuck MATERIALIZING state on the feature server. Ignored for local topology.
            run_async (bool): When using remote topology, if False (default) POST without async and
                block until the server finishes sync materialization. If True, POST with ?async=true
                and return after 202. Ignored for local topology.

        Examples:
            Materialize all features into the online store over the interval
            from 3 hours ago to 10 minutes ago.
            >>> from feast import FeatureStore, RepoConfig
            >>> from datetime import datetime, timedelta
            >>> fs = FeatureStore(repo_path="project/feature_repo")
            >>> fs.materialize(
            ...     start_date=_utc_now() - timedelta(hours=3), end_date=_utc_now() - timedelta(minutes=10)
            ... )
            Materializing...
            <BLANKLINE>
            ...
        """
        if self._is_remote_topology():
            payload: Dict[str, Any] = {
                "start_ts": start_date.isoformat(),
                "end_ts": end_date.isoformat(),
                "feature_views": feature_views,
                "disable_event_timestamp": disable_event_timestamp,
                "full_feature_names": full_feature_names,
            }
            if version is not None:
                payload["version"] = version
            self._delegate_remote_materialize(
                "/materialize", payload, force=force, run_async=run_async
            )
            return

        if utils.make_tzaware(start_date) > utils.make_tzaware(end_date):
            raise ValueError(
                f"The given start_date {start_date} is greater than the given end_date {end_date}."
            )

        parsed_version = self._validate_materialize_version(version, feature_views)
        feature_views_to_materialize = self._get_feature_views_to_materialize(
            feature_views, version=parsed_version
        )
        _print_materialization_log(
            start_date,
            end_date,
            len(feature_views_to_materialize),
            self.config.online_store.type,
        )

        # Emit OpenLineage START event
        ol_run_id = self._emit_openlineage_materialize_start(
            feature_views_to_materialize, start_date, end_date
        )

        _mat_start = time.monotonic()
        try:
            provider = self._get_provider()
            start_date = utils.make_tzaware(start_date)
            end_date = utils.make_tzaware(end_date)

            def tqdm_builder(length):
                return tqdm(total=length, ncols=100)

            regular_fvs_with_dates: list[tuple[Any, datetime]] = []

            for feature_view in feature_views_to_materialize:
                if isinstance(feature_view, OnDemandFeatureView):
                    if feature_view.write_to_online_store:
                        print(
                            f"{Style.BRIGHT + Fore.GREEN}{feature_view.name}{Style.RESET_ALL}:"
                        )
                        self._materialize_odfv(
                            feature_view,
                            start_date,
                            end_date,
                            full_feature_names=full_feature_names,
                        )
                    continue

                print(
                    f"{Style.BRIGHT + Fore.GREEN}{feature_view.name}{Style.RESET_ALL}:"
                )

                regular_fvs_with_dates.append((feature_view, start_date))

            # batch_engine is on PassthroughProvider (concrete); same access as
            # _submit_and_process_materialization_jobs via untyped provider.
            batch_engine = getattr(provider, "batch_engine", None)
            if batch_engine and getattr(batch_engine, "supports_batch", False):
                self._materialize_fvs_batch(
                    provider,
                    regular_fvs_with_dates,
                    end_date,
                    tqdm_builder,
                    disable_event_timestamp=disable_event_timestamp,
                    openlineage_run_id=ol_run_id,
                )
            else:
                for feature_view, fv_start in regular_fvs_with_dates:
                    previous_state = getattr(feature_view, "state", None)
                    if previous_state == FeatureViewState.MATERIALIZING:
                        previous_state = FeatureViewState.GENERATED
                    elif (
                        hasattr(feature_view, "state")
                        and feature_view.state != FeatureViewState.STATE_UNSPECIFIED
                    ):
                        if not feature_view.state.can_transition_to(
                            FeatureViewState.MATERIALIZING
                        ):
                            raise ValueError(
                                f"FeatureView {feature_view.name} cannot transition "
                                f"from {feature_view.state.name} to MATERIALIZING."
                            )
                        feature_view.state = FeatureViewState.MATERIALIZING
                        self.registry.apply_feature_view(
                            feature_view, self.project, commit=True
                        )

                    fv_start_time = time.monotonic()
                    fv_success = True
                    try:
                        provider.materialize_single_feature_view(
                            config=self.config,
                            feature_view=feature_view,
                            start_date=fv_start,
                            end_date=end_date,
                            registry=self.registry,
                            project=self.project,
                            tqdm_builder=tqdm_builder,
                            disable_event_timestamp=disable_event_timestamp,
                        )
                    except Exception:
                        fv_success = False
                        if (
                            hasattr(feature_view, "state")
                            and previous_state is not None
                            and previous_state != FeatureViewState.STATE_UNSPECIFIED
                        ):
                            feature_view.state = previous_state
                            self.registry.apply_feature_view(
                                feature_view, self.project, commit=True
                            )
                        raise
                    finally:
                        _tracker = _get_track_materialization()
                        if _tracker is not None:
                            _tracker(
                                feature_view.name,
                                fv_success,
                                time.monotonic() - fv_start_time,
                            )

                    self.registry.apply_materialization(
                        feature_view,
                        self.project,
                        fv_start,
                        end_date,
                    )

            materialized_fv_names = [
                fv.name
                for fv in feature_views_to_materialize
                if not isinstance(fv, OnDemandFeatureView)
            ]
            if materialized_fv_names:
                self._precompute_affected_services(materialized_fv_names)

            # Emit OpenLineage COMPLETE event
            self._emit_openlineage_materialize_complete(
                ol_run_id, feature_views_to_materialize
            )

            # Emit MLflow event for materialization (Phase 7)
            _mat_duration = time.monotonic() - _mat_start
            self._mlflow_log_materialize(
                feature_views_to_materialize,
                start_date,
                end_date,
                _mat_duration,
                incremental=False,
            )
        except Exception as e:
            # Emit OpenLineage FAIL event
            self._emit_openlineage_materialize_fail(ol_run_id, str(e))
            raise

    def _mlflow_log_materialize(
        self,
        feature_views: List[Any],
        start_date: Optional[datetime],
        end_date: datetime,
        duration_seconds: float,
        incremental: bool = False,
    ):
        """Log materialization to MLflow ops experiment."""
        try:
            if self.mlflow is None or not self.config.mlflow.log_operations:
                return
            fv_names = [getattr(fv, "name", str(fv)) for fv in feature_views]
            self.mlflow.log_materialize(
                feature_view_names=fv_names,
                start_date=start_date,
                end_date=end_date,
                duration_seconds=duration_seconds,
                incremental=incremental,
            )
        except Exception as e:
            _logger.debug("MLflow materialize logging failed: %s", e)

    def _emit_openlineage_materialize_start(
        self,
        feature_views: List[Any],
        start_date: Optional[datetime],
        end_date: datetime,
    ) -> Optional[str]:
        """Emit OpenLineage START event for materialization."""
        if self.openlineage_emitter is None:
            return None
        try:
            run_id, success = self.openlineage_emitter.emit_materialize_start(
                feature_views,
                start_date,
                end_date,
                self.project,
                online_store=getattr(self.config, "online_store", None),
            )
            # Return run_id only if START was successfully emitted
            # This prevents orphaned COMPLETE/FAIL events
            return run_id if run_id and success else None
        except Exception as e:
            warnings.warn(f"Failed to emit OpenLineage materialize start event: {e}")
            return None

    def _emit_openlineage_materialize_complete(
        self,
        run_id: Optional[str],
        feature_views: List[Any],
    ):
        """Emit OpenLineage COMPLETE event for materialization."""
        if self.openlineage_emitter is None or not run_id:
            return
        try:
            self.openlineage_emitter.emit_materialize_complete(
                run_id,
                feature_views,
                self.project,
                online_store=getattr(self.config, "online_store", None),
            )
        except Exception as e:
            warnings.warn(f"Failed to emit OpenLineage materialize complete event: {e}")

    def _emit_openlineage_materialize_fail(
        self,
        run_id: Optional[str],
        error_message: str,
    ):
        """Emit OpenLineage FAIL event for materialization."""
        if self.openlineage_emitter is None or not run_id:
            return
        try:
            self.openlineage_emitter.emit_materialize_fail(
                run_id, self.project, error_message
            )
        except Exception as e:
            warnings.warn(f"Failed to emit OpenLineage materialize fail event: {e}")

    def _fvs_for_push_source_or_raise(
        self, push_source_name: str, allow_cache: bool
    ) -> set[BaseFeatureView]:
        from feast.data_source import PushSource

        all_fvs: list[Union[FeatureView, StreamFeatureView]] = list(
            self.list_feature_views(allow_cache=allow_cache)
        )
        all_fvs += self.list_stream_feature_views(allow_cache=allow_cache)

        fvs_with_push_sources: set[BaseFeatureView] = {
            fv
            for fv in all_fvs
            if (
                fv.stream_source is not None
                and isinstance(fv.stream_source, PushSource)
                and fv.stream_source.name == push_source_name
            )
        }

        for lv in self.list_label_views(allow_cache=allow_cache):
            if (
                lv.source is not None
                and isinstance(lv.source, PushSource)
                and lv.source.name == push_source_name
            ):
                fvs_with_push_sources.add(lv)

        if not fvs_with_push_sources:
            raise PushSourceNotFoundException(push_source_name)

        return fvs_with_push_sources

    def precompute_feature_service(
        self,
        feature_service_name: Optional[str] = None,
        batch_size: int = 1000,
        entity_keys: Optional[List[EntityKey]] = None,
    ) -> int:
        """Pre-compute feature vectors for one or all FeatureServices.

        For each FeatureService with ``precompute_online=True`` (or matching
        *feature_service_name*), reads every entity's features from the online
        store via :meth:`OnlineStore.online_read` and writes a single serialized
        blob per entity via :meth:`OnlineStore.write_precomputed_vector`.

        Works with **all** online store backends (Redis, DynamoDB, PostgreSQL, etc.).

        When ``entity_keys`` is given, only those entities are rebuilt and the store
        is not scanned, so a push can refresh exactly the rows it wrote.

        Returns the total number of entity vectors written.
        """
        from feast.protos.feast.core.PrecomputedFeatureVector_pb2 import (
            FeatureViewTimestamp,
            PrecomputedFeatureVector,
        )

        provider = self._get_provider()
        online_store = provider.online_store

        services = self.registry.list_feature_services(self.project)
        if feature_service_name:
            services = [s for s in services if s.name == feature_service_name]

        total_written = 0
        for svc in services:
            if not svc.precompute_online and not feature_service_name:
                continue

            fv_projections = svc.feature_view_projections
            feature_views = []
            for proj in fv_projections:
                fv = self.registry.get_any_feature_view(
                    proj.name, self.project, allow_cache=True
                )
                feature_views.append((fv, proj))

            if not feature_views:
                continue

            feature_names: List[str] = []
            for _fv, proj in feature_views:
                fv_name = proj.name_to_use()
                for f in proj.features:
                    feature_names.append(f"{fv_name}__{f.name}")

            # Collect all unique entity key protos from the primary feature view.
            # Use online_read to discover entities that exist in the store.
            primary_fv = feature_views[0][0]

            # Read entity keys by scanning the primary FV's online data.
            # We use get_online_features with the full FeatureService to read
            # all features for each entity in a single call, then build vectors.
            #
            # For stores that support native scanning (like Redis), we try the
            # native scan; for others, we use the materialized entity list.
            entity_key_protos: List[EntityKey] = []
            if entity_keys is not None:
                entity_key_protos = list(entity_keys)
            else:
                try:
                    from feast.infra.online_stores.redis import RedisOnlineStore

                    if isinstance(online_store, RedisOnlineStore):
                        from feast.infra.key_encoding_utils import (
                            deserialize_entity_key,
                        )
                        from feast.infra.online_stores.helpers import _redis_key_prefix

                        join_keys = (
                            list(primary_fv.join_keys)
                            if hasattr(primary_fv, "join_keys")
                            else []
                        )  # type: ignore[union-attr]
                        client = online_store._get_client(  # type: ignore[attr-defined]
                            self.config.online_store
                        )
                        scan_prefix = _redis_key_prefix(join_keys)
                        project_bytes = self.config.project.encode("utf-8")
                        seen_keys: set = set()
                        raw_keys: List[bytes] = []
                        for key in client.scan_iter(
                            b"".join([scan_prefix, b"*", project_bytes])
                        ):
                            if key not in seen_keys:
                                seen_keys.add(key)
                                raw_keys.append(key)
                        proj_len = len(project_bytes)
                        for rk in raw_keys:
                            try:
                                ek = deserialize_entity_key(
                                    rk[:-proj_len],
                                    self.config.entity_key_serialization_version,
                                )
                                if set(ek.join_keys) == set(join_keys):
                                    entity_key_protos.append(ek)
                            except (ValueError, Exception):
                                continue
                    else:
                        raise NotImplementedError
                except (ImportError, NotImplementedError):
                    _logger.warning(
                        "Entity scanning not supported for '%s' — "
                        "precompute requires a store that supports entity scanning",
                        type(online_store).__name__,
                    )
                    continue

            if not entity_key_protos:
                continue

            for batch_start in range(0, len(entity_key_protos), batch_size):
                batch_keys = entity_key_protos[batch_start : batch_start + batch_size]

                # Read features for each FV via base class online_read.
                fv_data: Dict[
                    str,
                    List[Tuple[Optional[datetime], Optional[Dict[str, ValueProto]]]],
                ] = {}
                for fv_obj, proj in feature_views:
                    req_features = [f.name for f in proj.features]
                    assert isinstance(fv_obj, FeatureView)
                    rows = online_store.online_read(
                        config=self.config,
                        table=fv_obj,
                        entity_keys=batch_keys,
                        requested_features=req_features,
                    )
                    fv_data[proj.name_to_use()] = rows

                for entity_idx, entity_key in enumerate(batch_keys):
                    values: List[ValueProto] = []
                    fv_timestamps: list = []

                    for _fv, proj in feature_views:
                        fv_name = proj.name_to_use()
                        fv_row_ts, feat_dict = fv_data[fv_name][entity_idx]

                        if fv_row_ts:
                            fv_ts = Timestamp()
                            fv_ts.FromDatetime(utils.make_tzaware(fv_row_ts))
                            fv_timestamps.append(
                                FeatureViewTimestamp(
                                    feature_view_name=fv_name,
                                    event_timestamp=fv_ts,
                                )
                            )

                        for f in proj.features:
                            if feat_dict and f.name in feat_dict:
                                values.append(feat_dict[f.name])
                            else:
                                values.append(ValueProto())

                    now_ts = Timestamp()
                    now_ts.FromDatetime(datetime.now(tz=_timezone.utc))

                    vector = PrecomputedFeatureVector(
                        feature_names=[]
                        if svc.precompute_omit_names
                        else feature_names,
                        values=values,
                        fv_timestamps=fv_timestamps,
                        precomputed_at=now_ts,
                        schema_fingerprint=svc.precompute_schema_fingerprint(),
                    )

                    online_store.write_precomputed_vector(
                        config=self.config,
                        feature_service_name=svc.name,
                        project=self.config.project,
                        entity_key=entity_key,
                        vector_bytes=vector.SerializeToString(),
                    )
                    total_written += 1

            _logger.info(
                "Pre-computed %d entity vectors for FeatureService '%s'",
                total_written,
                svc.name,
            )

        return total_written

    def _precompute_affected_services(self, materialized_fv_names: List[str]) -> None:
        """Trigger precomputation for services affected by materialized FVs."""
        try:
            services = self.registry.list_feature_services(self.project)
        except Exception:
            return

        for svc in services:
            if not svc.precompute_online:
                continue
            svc_fv_names = {p.name for p in svc.feature_view_projections}
            if svc_fv_names & set(materialized_fv_names):
                try:
                    self.precompute_feature_service(svc.name)
                except Exception:
                    _logger.warning(
                        "Failed to precompute vectors for service '%s'",
                        svc.name,
                        exc_info=True,
                    )

    def _precompute_for_push(self, feature_view_name: str, df: "pd.DataFrame") -> None:
        """Re-compute pre-computed vectors for entities affected by a push."""
        try:
            services = self.registry.list_feature_services(self.project)
        except Exception:
            return

        affected = [
            svc
            for svc in services
            if svc.precompute_online
            and any(p.name == feature_view_name for p in svc.feature_view_projections)
        ]

        if not affected:
            return

        fv = self.registry.get_any_feature_view(
            feature_view_name, self.project, allow_cache=True
        )
        entity_keys = _entity_keys_from_dataframe(fv, df)
        if not entity_keys:
            return

        for svc in affected:
            try:
                self.precompute_feature_service(svc.name, entity_keys=entity_keys)
            except Exception:
                _logger.warning(
                    "Failed to precompute vectors for service '%s' after push",
                    svc.name,
                    exc_info=True,
                )

    def push(
        self,
        push_source_name: str,
        df: pd.DataFrame,
        allow_registry_cache: bool = True,
        to: PushMode = PushMode.ONLINE,
        transform_on_write: bool = True,
    ):
        """
        Push features to a push source. This updates all the feature views that have the push source as stream source.

        Args:
            push_source_name: The name of the push source we want to push data to.
            df: The data being pushed.
            allow_registry_cache: Whether to allow cached versions of the registry.
            to: Whether to push to online or offline store. Defaults to online store only.
            transform_on_write: Whether to transform the data before pushing.
        """
        pushed_fv_names = []
        for fv in self._fvs_for_push_source_or_raise(
            push_source_name, allow_registry_cache
        ):
            if to == PushMode.ONLINE or to == PushMode.ONLINE_AND_OFFLINE:
                self.write_to_online_store(
                    fv.name,
                    df,
                    allow_registry_cache=allow_registry_cache,
                    transform_on_write=transform_on_write,
                )
                pushed_fv_names.append(fv.name)
            if to == PushMode.OFFLINE or to == PushMode.ONLINE_AND_OFFLINE:
                self.write_to_offline_store(
                    fv.name, df, allow_registry_cache=allow_registry_cache
                )

        if pushed_fv_names:
            self._precompute_for_push(pushed_fv_names[0], df)

    async def push_async(
        self,
        push_source_name: str,
        df: pd.DataFrame,
        allow_registry_cache: bool = True,
        to: PushMode = PushMode.ONLINE,
        **kwargs,
    ):
        fvs = self._fvs_for_push_source_or_raise(push_source_name, allow_registry_cache)

        if to == PushMode.ONLINE or to == PushMode.ONLINE_AND_OFFLINE:
            _ = await asyncio.gather(
                *[
                    self.write_to_online_store_async(
                        fv.name, df, allow_registry_cache=allow_registry_cache
                    )
                    for fv in fvs
                ]
            )

        if to == PushMode.OFFLINE or to == PushMode.ONLINE_AND_OFFLINE:

            def _offline_write():
                for fv in fvs:
                    self.write_to_offline_store(
                        fv.name, df, allow_registry_cache=allow_registry_cache
                    )

            from fastapi.concurrency import run_in_threadpool

            await run_in_threadpool(_offline_write)

    def _validate_and_convert_input_data(
        self,
        df: Optional[pd.DataFrame],
        inputs: Optional[Union[Dict[str, List[Any]], pd.DataFrame]],
    ) -> Optional[pd.DataFrame]:
        """
        Validates input parameters and converts them to a pandas DataFrame.

        Args:
            df: Optional DataFrame input
            inputs: Optional dictionary or DataFrame input

        Returns:
            Validated pandas DataFrame or None

        Raises:
            ValueError: If both df and inputs are provided
            DataFrameSerializationError: If input data cannot be converted to DataFrame
        """
        if df is not None and inputs is not None:
            raise ValueError("Both df and inputs cannot be provided at the same time.")

        if df is None and inputs is not None:
            if isinstance(inputs, dict) or isinstance(inputs, List):
                try:
                    return pd.DataFrame(inputs)
                except Exception as _:
                    raise DataFrameSerializationError(inputs)
            elif isinstance(inputs, pd.DataFrame):
                return inputs
            else:
                raise ValueError("inputs must be a dictionary or a pandas DataFrame.")

        if df is not None and inputs is None:
            if isinstance(df, dict) or isinstance(df, List):
                try:
                    return pd.DataFrame(df)
                except Exception as _:
                    raise DataFrameSerializationError(df)

        return df

    def _transform_on_demand_feature_view_df(
        self, feature_view: OnDemandFeatureView, df: pd.DataFrame
    ) -> pd.DataFrame:
        """
        Apply transformations for an OnDemandFeatureView to the input dataframe.

        Args:
            feature_view: The OnDemandFeatureView containing the transformation
            df: The input dataframe to transform

        Returns:
            Transformed dataframe

        Raises:
            Exception: For unsupported OnDemandFeatureView modes
        """
        _should_track = False
        try:
            from feast.metrics import _config as _metrics_config

            _should_track = _metrics_config.online_features and getattr(
                feature_view, "track_metrics", False
            )
        except Exception:
            pass

        if _should_track:
            import time as _time

            _t0 = _time.monotonic()

        try:
            if feature_view.mode == "python" and isinstance(
                feature_view.feature_transformation, PythonTransformation
            ):
                if feature_view.singleton:
                    return self._transform_singleton_feature_view_df(feature_view, df)

                input_dict = df.to_dict(orient="list")
                transformed_data = feature_view.feature_transformation.udf(input_dict)

                if feature_view.write_to_online_store:
                    entities = [
                        self.get_entity(entity)
                        for entity in (feature_view.entities or [])
                    ]
                    join_keys = [entity.join_key for entity in entities if entity]
                    join_keys = [k for k in join_keys if k in input_dict.keys()]
                    transformed_df = (
                        pd.DataFrame(transformed_data)
                        if not isinstance(transformed_data, pd.DataFrame)
                        else transformed_data
                    )
                    input_df = pd.DataFrame(input_dict)
                    if input_df.shape[0] == transformed_df.shape[0]:
                        for k in input_dict:
                            if k not in transformed_data:
                                transformed_data[k] = input_dict[k]
                        transformed_df = pd.DataFrame(transformed_data)
                    else:
                        transformed_df = pd.merge(
                            transformed_df,
                            input_df,
                            how="left",
                            on=join_keys,
                        )
                else:
                    # overwrite any transformed features and update the dictionary
                    for k in input_dict:
                        if k not in transformed_data:
                            transformed_data[k] = input_dict[k]

                return pd.DataFrame(transformed_data)

            elif feature_view.mode == "pandas" and isinstance(
                feature_view.feature_transformation, PandasTransformation
            ):
                transformed_df = feature_view.feature_transformation.udf(df)
                for col in df.columns:
                    transformed_df[col] = df[col]
                return transformed_df
            else:
                raise Exception("Unsupported OnDemandFeatureView mode")
        finally:
            if _should_track:
                from feast.metrics import track_write_transformation

                track_write_transformation(
                    feature_view.name,
                    feature_view.mode,
                    _time.monotonic() - _t0,
                )

    def _transform_singleton_feature_view_df(
        self, feature_view: OnDemandFeatureView, df: pd.DataFrame
    ) -> pd.DataFrame:
        """
        Apply a singleton Python transformation to every row of the input dataframe.

        The UDF is called once per row and returns either scalars (one output row) or
        lists (one output row per list entry). When an output stays a single row, every
        input column the UDF did not return is carried over, as in the non-singleton
        path. When an output fans out into several rows, only the join keys and schema
        fields are carried over, so raw inputs such as document bytes are not copied
        into every output row. Integer features are built with a nullable integer
        dtype, so a null in the batch does not turn them into lossy floats.
        """
        entities = [self.get_entity(entity) for entity in (feature_view.entities or [])]
        needed_columns = {entity.join_key for entity in entities if entity} | {
            field.name for field in feature_view.schema
        }
        carried_columns = [column for column in df.columns if column in needed_columns]
        udf = cast(PythonTransformation, feature_view.feature_transformation).udf

        output_rows: List[Dict[str, Any]] = []
        for row in df.to_dict(orient="records"):
            # Pass a copy so a UDF that pops or edits inputs cannot change the
            # values carried over from the original row.
            expanded_rows = _expand_singleton_output(udf(row.copy()))
            fans_out = len(expanded_rows) > 1
            kept_columns = carried_columns if fans_out else row.keys()
            carried = (
                {k: row[k] for k in kept_columns if k not in expanded_rows[0]}
                if expanded_rows
                else {}
            )
            output_rows.extend(
                {**output_row, **carried} for output_row in expanded_rows
            )

        transformed_df = pd.DataFrame(output_rows)
        for schema_field in feature_view.schema:
            pandas_dtype = _NULLABLE_INTEGER_DTYPES.get(schema_field.dtype)
            if pandas_dtype and schema_field.name in transformed_df.columns:
                transformed_df[schema_field.name] = pd.array(
                    [output_row.get(schema_field.name) for output_row in output_rows],
                    dtype=pandas_dtype,
                )
        return transformed_df

    def _validate_vector_features(self, feature_view, df: pd.DataFrame) -> None:
        """
        Validates vector features in the DataFrame against the feature view specifications.

        Resolves the vector field from the feature view schema rather than assuming it is
        the first feature, and checks lengths in a single pass over the column.

        Args:
            feature_view: The feature view containing vector feature specifications
            df: The DataFrame to validate

        Raises:
            ValueError: If vector dimension constraints are violated
        """
        vector_field = _get_feature_view_vector_field_metadata(feature_view)
        if vector_field is None or not vector_field.vector_index:
            return

        name = vector_field.name
        if name not in df.columns:
            return

        column = df[name]
        declared = vector_field.vector_length or None

        # Null vectors carry no length to compare. Skipping them keeps this
        # consistent with the Arrow path, which also tolerates null rows, and
        # stops a genuine null being reported as "not a sequence".
        is_null = column.isna()

        # Single pass over the column. na_action leaves nulls as NaN, so a NaN
        # length that is not null means the value was not a sequence at all.
        lengths = column.map(
            lambda v: len(v) if hasattr(v, "__len__") else None, na_action="ignore"
        )

        not_a_sequence = lengths.isna() & ~is_null

        expected = declared
        if expected is None:
            # No declared width, so take the contract from the first usable row.
            # An ANN index needs a fixed width, so a ragged column is a defect
            # regardless of whether anyone declared vector_length.
            usable = lengths.notna()
            if not usable.any():
                # Nothing to infer from, so only the type check below applies.
                if not not_a_sequence.any():
                    return
                expected = -1
            else:
                expected = int(lengths[usable].iloc[0])

        mismatched = lengths.notna() & (lengths != expected)
        offending = not_a_sequence | mismatched
        if not offending.any():
            return

        # Report the first offending row across both failure modes, by position,
        # so the message is right regardless of which failure comes first and
        # correct even when the index has duplicates.
        position = int(offending.to_numpy().argmax())
        label = column.index[position]

        if bool(not_a_sequence.to_numpy()[position]):
            raise ValueError(
                f"Row {label}: Vector feature '{name}' is not a sequence. "
                f"Got: {type(column.iloc[position])}"
            )

        source = (
            f"expected {expected}"
            if declared
            else f"expected {expected}, inferred from the first row"
        )
        raise ValueError(
            f"Row {label}: Vector length {int(lengths.iloc[position])} does not match "
            f"{source} for feature '{name}' in feature view '{feature_view.name}'."
        )

    def _get_feature_view_version_for_online_write(
        self, feature_view: BaseFeatureView, version: str
    ) -> BaseFeatureView:
        """Resolve ``version`` to a pinned definition; "latest" keeps the active one."""
        is_latest, version_number = parse_version(version)
        if is_latest:
            return feature_view

        if not self.config.registry.enable_online_feature_view_versioning:
            raise ValueError(
                f"Cannot write to '{feature_view.name}@{version}': versioned online "
                "writes require "
                "'enable_online_feature_view_versioning: true' under 'registry' "
                "in feature_store.yaml."
            )
        if isinstance(feature_view, LabelView):
            raise ValueError(
                f"Cannot write to '{feature_view.name}@{version}': label views do "
                "not support versioned online writes."
            )
        # Other stores ignore the version and would overwrite the active rows.
        online_store = self._get_provider().online_store
        if online_store and not online_store._is_versioned_read_supported():
            raise ValueError(
                f"Cannot write to '{feature_view.name}@{version}': "
                f"{type(online_store).__name__} does not support versioned feature views."
            )
        versioned_view = self.registry.get_feature_view_by_version(
            feature_view.name, self.project, version_number
        )
        # Pin it, so that a remote store can tell this from an ordinary write.
        versioned_view.projection.version_tag = version_number
        return versioned_view

    def _get_feature_view_and_df_for_online_write(
        self,
        feature_view_name: str,
        df: Optional[pd.DataFrame] = None,
        inputs: Optional[Union[Dict[str, List[Any]], pd.DataFrame]] = None,
        allow_registry_cache: bool = True,
        transform_on_write: bool = True,
        version: Optional[str] = None,
    ):
        feature_view_dict = {
            fv_proto.name: fv_proto
            for fv_proto in self.list_all_feature_views(allow_registry_cache)
        }
        try:
            feature_view = feature_view_dict[feature_view_name]
        except FeatureViewNotFoundException:
            raise FeatureViewNotFoundException(feature_view_name, self.project)

        if version is not None:
            feature_view = self._get_feature_view_version_for_online_write(
                feature_view, version
            )

        # Convert inputs/df to a consistent DataFrame format
        df = self._validate_and_convert_input_data(df, inputs)

        if df is not None:
            self._validate_vector_features(feature_view, df)

        # # Apply transformations if this is an OnDemandFeatureView with write_to_online_store=True
        if (
            isinstance(feature_view, OnDemandFeatureView)
            and feature_view.write_to_online_store
            and transform_on_write
        ):
            df = self._transform_on_demand_feature_view_df(feature_view, df)

        return feature_view, df

    def write_to_online_store(
        self,
        feature_view_name: str,
        df: Optional[pd.DataFrame] = None,
        inputs: Optional[Union[Dict[str, List[Any]], pd.DataFrame]] = None,
        allow_registry_cache: bool = True,
        transform_on_write: bool = True,
        version: Optional[str] = None,
    ):
        """
        Persists a dataframe to the online store.

        Args:
            feature_view_name: The feature view to which the dataframe corresponds.
            df: The dataframe to be persisted.
            inputs: Optional the dictionary object to be written
            allow_registry_cache (optional): Whether to allow retrieving feature views from a cached registry.
            transform_on_write (optional): Whether to transform the data before pushing.
            version (optional): Version to write to (e.g. "v2"). Defaults to the active version.
                Requires 'enable_online_feature_view_versioning' and an online store that
                supports versioned reads. Not available for label views.
        """

        feature_view, df = self._get_feature_view_and_df_for_online_write(
            feature_view_name=feature_view_name,
            df=df,
            inputs=inputs,
            allow_registry_cache=allow_registry_cache,
            transform_on_write=transform_on_write,
            version=version,
        )

        from feast.aggregation.tiling.serving import is_tiled_feature_view

        if is_tiled_feature_view(feature_view) and df is not None and not df.empty:
            # Tiling-enabled stream feature view: the incoming rows are raw
            # events (the aggregation source columns), not the feature view's
            # windowed features, so tile them for request-time merge rather
            # than running the materialized-write validation and ingest below.
            from feast.aggregation.tiling.producer import (
                produce_tiles_for_feature_view,
            )

            produce_tiles_for_feature_view(
                self._get_provider().online_store, self.config, feature_view, df
            )
            return

        # Validate that the dataframe has meaningful feature data
        if df is not None:
            if df.empty:
                warnings.warn("Cannot write empty dataframe to online store")
                return  # Early return for empty dataframe

            # Check if feature columns are empty (entity columns may have data but feature columns are empty)
            feature_column_names = _feature_columns_in_df(feature_view, df)
            if feature_column_names:
                feature_df = df[feature_column_names]
                if feature_df.empty or feature_df.isnull().all().all():
                    warnings.warn(
                        "Cannot write dataframe with empty feature columns to online store"
                    )
                    return  # Early return for empty feature columns

        provider = self._get_provider()
        provider.ingest_df(feature_view, df)

    async def write_to_online_store_async(
        self,
        feature_view_name: str,
        df: Optional[pd.DataFrame] = None,
        inputs: Optional[Union[Dict[str, List[Any]], pd.DataFrame]] = None,
        allow_registry_cache: bool = True,
    ):
        """
        Persists a dataframe to the online store asynchronously.

        Args:
            feature_view_name: The feature view to which the dataframe corresponds.
            df: The dataframe to be persisted.
            inputs: Optional the dictionary object to be written
            allow_registry_cache (optional): Whether to allow retrieving feature views from a cached registry.
        """

        feature_view, df = self._get_feature_view_and_df_for_online_write(
            feature_view_name=feature_view_name,
            df=df,
            inputs=inputs,
            allow_registry_cache=allow_registry_cache,
        )

        from feast.aggregation.tiling.serving import is_tiled_feature_view

        if is_tiled_feature_view(feature_view) and df is not None and not df.empty:
            # Raw events, tiled as in write_to_online_store. The tiles are merged into
            # the stored ones under a lock, so run that in a thread rather than block
            # the event loop.
            from fastapi.concurrency import run_in_threadpool

            from feast.aggregation.tiling.producer import (
                produce_tiles_for_feature_view,
            )

            await run_in_threadpool(
                produce_tiles_for_feature_view,
                self._get_provider().online_store,
                self.config,
                feature_view,
                df,
            )
            return

        # Validate that the dataframe has meaningful feature data
        if df is not None:
            if df.empty:
                warnings.warn("Cannot write empty dataframe to online store")
                return  # Early return for empty dataframe

            # Check if feature columns are empty (entity columns may have data but feature columns are empty)
            feature_column_names = _feature_columns_in_df(feature_view, df)
            if feature_column_names:
                feature_df = df[feature_column_names]
                if feature_df.empty or feature_df.isnull().all().all():
                    warnings.warn(
                        "Cannot write dataframe with empty feature columns to online store"
                    )
                    return  # Early return for empty feature columns

        provider = self._get_provider()
        await provider.ingest_df_async(feature_view, df)

    async def update_online_store(
        self,
        feature_view_name: str,
        df: pd.DataFrame,
        update_expressions: Dict[str, str],
        allow_registry_cache: bool = True,
    ) -> None:
        """
        Update features using DynamoDB-specific list operations.

        This method provides efficient in-place list updates using DynamoDB's native
        UpdateItem operations with list_append and other expressions. This is more
        efficient than the read-modify-write pattern for array-based features.

        Args:
            feature_view_name: The feature view to update.
            df: DataFrame with new values to append/prepend to existing lists.
            update_expressions: Dict mapping feature names to DynamoDB update expressions.
                Examples:
                - {"transactions": "list_append(transactions, :new_val)"}  # append
                - {"recent_items": "list_append(:new_val, recent_items)"}  # prepend
            allow_registry_cache: Whether to allow cached registry.

        Raises:
            NotImplementedError: If online store doesn't support update expressions.
            ValueError: If the feature view or update expressions are invalid.

        Example:
            # Append new transactions to existing transaction history
            await store.update_online_store(
                feature_view_name="user_transactions",
                df=new_transactions_df,
                update_expressions={
                    "transaction_history": "list_append(transaction_history, :new_val)",
                    "recent_amounts": "list_append(:new_val, recent_amounts)"  # prepend
                }
            )
        """
        # Check if online store supports update expressions
        provider = self._get_provider()
        if not hasattr(provider.online_store, "update_online_store_async"):
            raise NotImplementedError(
                f"Online store {type(provider.online_store).__name__} "
                "does not support async update expressions. This feature is only available "
                "with DynamoDB online store."
            )

        feature_view, df = self._get_feature_view_and_df_for_online_write(
            feature_view_name=feature_view_name,
            df=df,
            allow_registry_cache=allow_registry_cache,
            transform_on_write=False,  # Don't transform for updates
        )

        # Validate that the dataframe has meaningful feature data
        if df is not None:
            if df.empty:
                warnings.warn("Cannot update with empty dataframe")
                return

            # Check if feature columns are empty
            feature_column_names = _feature_columns_in_df(feature_view, df)
            if feature_column_names:
                feature_df = df[feature_column_names]
                if feature_df.empty or feature_df.isnull().all().all():
                    warnings.warn("Cannot update with empty feature columns")
                    return

        # Prepare data for online store
        from feast.infra.passthrough_provider import PassthroughProvider

        rows_to_write = PassthroughProvider._prep_rows_to_write_for_ingestion(
            feature_view=feature_view,
            df=df,
        )

        # Call DynamoDB-specific async method
        await provider.online_store.update_online_store_async(
            config=self.config,
            table=feature_view,
            data=rows_to_write,
            update_expressions=update_expressions,
            progress=None,
        )

    def write_to_offline_store(
        self,
        feature_view_name: str,
        df: pd.DataFrame,
        allow_registry_cache: bool = True,
        reorder_columns: bool = True,
    ):
        """
        Persists the dataframe directly into the batch data source for the given feature view.

        Fails if the dataframe columns do not match the columns of the batch data source. Optionally
        reorders the columns of the dataframe to match.
        """
        # Resolve the feature view with a single registry lookup regardless of its
        # type. The previous try/except chain tried get_stream_feature_view, then
        # get_feature_view, then get_label_view in turn, so the common plain
        # FeatureView always paid one guaranteed-miss lookup first. On a
        # RemoteRegistry each miss is a wasted gRPC round-trip on this per-batch
        # write path (see #6671).
        # TODO: validate that the resolved feature view type supports offline writes.
        feature_view = resolve_offline_write_view(
            cast(
                FeatureView,
                self.registry.get_any_feature_view(
                    feature_view_name, self.project, allow_cache=allow_registry_cache
                ),
            )
        )

        provider = self._get_provider()
        # Get columns of the batch source and the input dataframe.
        if feature_view.batch_source is None:
            raise ValueError(f"Feature view '{feature_view.name}' has no batch_source.")
        column_names_and_types = (
            provider.get_table_column_names_and_types_from_data_source(
                self.config, feature_view.batch_source
            )
        )
        source_columns = [column for column, _ in column_names_and_types]
        input_columns = df.columns.values.tolist()

        input_columns_set = set(input_columns)
        source_columns_set = set(source_columns)

        if input_columns_set != source_columns_set:
            missing_expected_columns = sorted(source_columns_set - input_columns_set)
            extra_unexpected_columns = sorted(input_columns_set - source_columns_set)

            raise ValueError(
                "The input dataframe columns do not match the batch source columns. "
                f"missing_expected_columns: {missing_expected_columns}, "
                f"extra_unexpected_columns: {extra_unexpected_columns}."
            )

        if reorder_columns:
            df = df.reindex(columns=source_columns)

        table = pa.Table.from_pandas(df, preserve_index=False)
        provider.ingest_df_to_offline_store(feature_view, table)

    def get_online_features(
        self,
        features: Union[List[str], FeatureService],
        entity_rows: Union[
            List[Dict[str, Any]],
            Mapping[str, Union[Sequence[Any], Sequence[Value], RepeatedValue]],
        ],
        full_feature_names: bool = False,
        include_feature_view_version_metadata: bool = False,
        sequence_length: int = 1,
        sequence_offset: int = 0,
        sequence_order: str = "desc",
    ) -> OnlineResponse:
        """
        Retrieves the latest online feature data.

        Note: This method will download the full feature registry the first time it is run. If you are using a
        remote registry like GCS or S3 then that may take a few seconds. The registry remains cached up to a TTL
        duration (which can be set to infinity). If the cached registry is stale (more time than the TTL has
        passed), then a new registry will be downloaded synchronously by this method. This download may
        introduce latency to online feature retrieval. In order to avoid synchronous downloads, please call
        refresh_registry() prior to the TTL being reached. Remember it is possible to set the cache TTL to
        infinity (cache forever).

        Args:
            features: The list of features that should be retrieved from the online store. These features can be
                specified either as a list of string feature references or as a feature service. String feature
                references must have format "feature_view:feature", e.g. "customer_fv:daily_transactions".
            entity_rows: A list of dictionaries where each key-value is an entity-name, entity-value pair.
            full_feature_names: If True, feature names will be prefixed with the corresponding feature view name,
                changing them from the format "feature" to "feature_view__feature" (e.g. "daily_transactions"
                changes to "customer_fv__daily_transactions").
            sequence_length: The number of events to return per entity for feature views with
                online_config mode="sequence". 0 or 1 returns one value per feature. Above 1, each
                feature value is a list, with a "<feature>__timestamps" list of event times next to
                it. Feature views without sequence mode return their latest value, but a request
                where no feature view uses sequence mode raises an error when this is above 1.
            sequence_offset: The number of events to skip per entity, for paging through a sequence.
            sequence_order: "desc" for newest first, "asc" for oldest first.

        Returns:
            OnlineResponse containing the feature data in records.

        Raises:
            Exception: No entity with the specified name exists.

        Examples:
            Retrieve online features from an online store.

            >>> from feast import FeatureStore, RepoConfig
            >>> fs = FeatureStore(repo_path="project/feature_repo")
            >>> online_response = fs.get_online_features(
            ...     features=[
            ...         "driver_hourly_stats:conv_rate",
            ...         "driver_hourly_stats:acc_rate",
            ...         "driver_hourly_stats:avg_daily_trips",
            ...     ],
            ...     entity_rows=[{"driver_id": 1001}, {"driver_id": 1002}, {"driver_id": 1003}, {"driver_id": 1004}],
            ... )
            >>> online_response_dict = online_response.to_dict()
        """
        provider = self._get_provider()

        _retrieval_start = time.monotonic()

        response = provider.get_online_features(
            config=self.config,
            features=features,
            entity_rows=entity_rows,
            registry=self.registry,
            project=self.project,
            full_feature_names=full_feature_names,
            include_feature_view_version_metadata=include_feature_view_version_metadata,
            **_sequence_read_kwargs(sequence_length, sequence_offset, sequence_order),
        )

        # Auto-log to MLflow if configured
        try:
            if self.mlflow is not None and self.config.mlflow.auto_log:
                _duration = time.monotonic() - _retrieval_start
                _feature_refs = utils._get_features(
                    self.registry, self.project, features, allow_cache=True
                )
                _entity_count = self._count_entities(entity_rows)
                _fs = features if isinstance(features, FeatureService) else None
                _fs_name = (
                    features.name
                    if isinstance(features, FeatureService)
                    else self._resolve_feature_service_name(_feature_refs)
                )
                self.mlflow.log_feature_retrieval(
                    feature_refs=_feature_refs,
                    entity_count=_entity_count,
                    duration_seconds=_duration,
                    retrieval_type="online",
                    feature_service=_fs,
                    feature_service_name=_fs_name,
                )
        except Exception as e:
            _logger.debug("MLflow auto-log failed for online retrieval: %s", e)

        return response

    async def get_online_features_async(
        self,
        features: Union[List[str], FeatureService],
        entity_rows: Union[
            List[Dict[str, Any]],
            Mapping[str, Union[Sequence[Any], Sequence[Value], RepeatedValue]],
        ],
        full_feature_names: bool = False,
        include_feature_view_version_metadata: bool = False,
        sequence_length: int = 1,
        sequence_offset: int = 0,
        sequence_order: str = "desc",
    ) -> OnlineResponse:
        """
        [Alpha] Retrieves the latest online feature data asynchronously.

        Note: This method will download the full feature registry the first time it is run. If you are using a
        remote registry like GCS or S3 then that may take a few seconds. The registry remains cached up to a TTL
        duration (which can be set to infinity). If the cached registry is stale (more time than the TTL has
        passed), then a new registry will be downloaded synchronously by this method. This download may
        introduce latency to online feature retrieval. In order to avoid synchronous downloads, please call
        refresh_registry() prior to the TTL being reached. Remember it is possible to set the cache TTL to
        infinity (cache forever).

        Args:
            features: The list of features that should be retrieved from the online store. These features can be
                specified either as a list of string feature references or as a feature service. String feature
                references must have format "feature_view:feature", e.g. "customer_fv:daily_transactions".
            entity_rows: A list of dictionaries where each key-value is an entity-name, entity-value pair.
            full_feature_names: If True, feature names will be prefixed with the corresponding feature view name,
                changing them from the format "feature" to "feature_view__feature" (e.g. "daily_transactions"
                changes to "customer_fv__daily_transactions").
            sequence_length: The number of events to return per entity for feature views with
                online_config mode="sequence". 0 or 1 returns one value per feature. Above 1, each
                feature value is a list, with a "<feature>__timestamps" list of event times next to
                it. Feature views without sequence mode return their latest value, but a request
                where no feature view uses sequence mode raises an error when this is above 1.
            sequence_offset: The number of events to skip per entity, for paging through a sequence.
            sequence_order: "desc" for newest first, "asc" for oldest first.

        Returns:
            OnlineResponse containing the feature data in records.

        Raises:
            Exception: No entity with the specified name exists.
        """
        provider = self._get_provider()

        _retrieval_start = time.monotonic()

        response = await provider.get_online_features_async(
            config=self.config,
            features=features,
            entity_rows=entity_rows,
            registry=self.registry,
            project=self.project,
            full_feature_names=full_feature_names,
            include_feature_view_version_metadata=include_feature_view_version_metadata,
            **_sequence_read_kwargs(sequence_length, sequence_offset, sequence_order),
        )

        try:
            if self.mlflow is not None and self.config.mlflow.auto_log:
                _duration = time.monotonic() - _retrieval_start
                _mlflow_client = self.mlflow
                _registry = self.registry
                _project = self.project

                def _log_sync():
                    try:
                        _feature_refs = utils._get_features(
                            _registry, _project, features, allow_cache=True
                        )
                        _entity_count = self._count_entities(entity_rows)
                        _fs = features if isinstance(features, FeatureService) else None
                        _fs_name = (
                            features.name
                            if isinstance(features, FeatureService)
                            else self._resolve_feature_service_name(_feature_refs)
                        )
                        _mlflow_client.log_feature_retrieval(
                            feature_refs=_feature_refs,
                            entity_count=_entity_count,
                            duration_seconds=_duration,
                            retrieval_type="online",
                            feature_service=_fs,
                            feature_service_name=_fs_name,
                        )
                    except Exception as exc:
                        _logger.debug(
                            "MLflow auto-log failed for async online retrieval: %s",
                            exc,
                        )

                def _on_done(fut):
                    if not fut.cancelled() and fut.exception() is not None:
                        _logger.debug(
                            "MLflow auto-log executor failed: %s", fut.exception()
                        )

                loop = asyncio.get_running_loop()
                fut = loop.run_in_executor(None, _log_sync)
                fut.add_done_callback(_on_done)
        except Exception as e:
            _logger.debug("MLflow auto-log failed for online retrieval: %s", e)

        return response

    def retrieve_online_documents(
        self,
        query: Union[str, List[float]],
        top_k: int,
        features: List[str],
        distance_metric: Optional[str] = "L2",
    ) -> OnlineResponse:
        """
        Retrieves the top k closest document features. Note, embeddings are a subset of features.

        Args:
            features: The list of features that should be retrieved from the online store.
            query: The query to retrieve the closest document features for.
            top_k: The number of closest document features to retrieve.
            distance_metric: The distance metric to use for retrieval.
        """
        if isinstance(query, str):
            raise ValueError(
                "Using embedding functionality is not supported for document retrieval. Please embed the query before calling retrieve_online_documents."
            )

        (
            available_feature_views,
            _,
        ) = utils._get_feature_views_to_use(
            registry=self.registry,
            project=self.project,
            features=features,
            allow_cache=True,
            hide_dummy_entity=False,
        )
        feature_view_set = set()
        for _feature in features:
            fv_name, _, _ = utils._parse_feature_ref(_feature)
            feature_view = self.get_feature_view(fv_name)
            feature_view_set.add(feature_view.name)
        if len(feature_view_set) > 1:
            raise ValueError("Document retrieval only supports a single feature view.")
        requested_features = [
            utils._parse_feature_ref(f)[2]
            for f in features
            if isinstance(f, str) and ":" in f
        ]
        requested_feature_view_name = list(feature_view_set)[0]
        for feature_view in available_feature_views:
            if feature_view.name == requested_feature_view_name:
                requested_feature_view = feature_view
                break
        else:
            raise ValueError(
                f"Feature view {requested_feature_view} not found in the registry."
            )

        provider = self._get_provider()
        document_features = self._retrieve_from_online_store(
            provider,
            requested_feature_view,
            requested_features,
            query,
            top_k,
            distance_metric,
        )

        # TODO currently not return the vector value since it is same as feature value, if embedding is supported,
        # the feature value can be raw text before embedded
        def _doc_feature(x):
            return [feature[x] for feature in document_features]

        entity_key_vals, document_feature_vals, document_feature_distance_vals = map(
            _doc_feature, (1, 4, 5)
        )
        join_key_values: Dict[str, List[ValueProto]] = {}
        for entity_key_val in entity_key_vals:
            if entity_key_val is not None:
                for join_key, entity_value in zip(
                    entity_key_val.join_keys, entity_key_val.entity_values
                ):
                    if join_key not in join_key_values:
                        join_key_values[join_key] = []
                    join_key_values[join_key].append(entity_value)
        online_features_response = GetOnlineFeaturesResponse(results=[])
        if vector_field_metadata := _get_feature_view_vector_field_metadata(
            requested_feature_view
        ):
            vector_field_name = vector_field_metadata.name
        data = {
            **join_key_values,
            vector_field_name: document_feature_vals,
            "distance": document_feature_distance_vals,
        }
        _requested_features = [_feature.split(":")[-1] for _feature in features]
        requested_features_data = {
            _feature: data[_feature]
            for _feature in _requested_features
            if _feature in data
        }
        utils._populate_result_rows_from_columnar(
            online_features_response=online_features_response,
            data=requested_features_data,
        )
        feature_types = {
            f.name: f.dtype.to_value_type() for f in requested_feature_view.features
        }
        return OnlineResponse(online_features_response, feature_types=feature_types)

    def retrieve_online_documents_v2(
        self,
        features: List[str],
        top_k: int,
        query: Optional[List[float]] = None,
        query_string: Optional[str] = None,
        distance_metric: Optional[str] = "L2",
        query_image_bytes: Optional[bytes] = None,
        query_image_model: Optional[str] = "resnet34",
        combine_with_text: bool = False,
        text_weight: float = 0.5,
        image_weight: float = 0.5,
        combine_strategy: str = "weighted_sum",
        include_feature_view_version_metadata: bool = False,
        filters: Optional[Union[ComparisonFilter, CompoundFilter]] = None,
    ) -> OnlineResponse:
        """
        Retrieves the top k closest document features. Note, embeddings are a subset of features.

        Args:
            features: The list of features that should be retrieved from the online document store. These features can be
                specified either as a list of string document feature references or as a feature service. String feature
                references must have format "feature_view:feature", e.g, "document_fv:document_embeddings".
            top_k: The number of closest document features to retrieve.
            query_string: Text query for hybrid search (alternative to query parameter)
            distance_metric: The distance metric to use for retrieval.
            query_image_bytes: Query image as bytes (for image similarity search)
            query_image_model: Model name for image embedding generation
            combine_with_text: Whether to combine text and image embeddings for multi-modal search
            text_weight: Weight for text embedding in combined search (0.0 to 1.0)
            image_weight: Weight for image embedding in combined search (0.0 to 1.0)
            combine_strategy: Strategy for combining embeddings ("weighted_sum", "concatenate", "average")

        Returns:
            OnlineResponse with similar documents and metadata

        Examples:
            Text search only::

                results = store.retrieve_online_documents_v2(
                    features=["documents:embedding", "documents:title"],
                    query=[0.1, 0.2, 0.3],  # text embedding vector
                    top_k=5
                )

            Image search only::

                results = store.retrieve_online_documents_v2(
                    features=["images:embedding", "images:filename"],
                    query_image_bytes=b"image_data",  # image bytes
                    top_k=5
                )

            Combined text + image search::

                results = store.retrieve_online_documents_v2(
                    features=["documents:embedding", "documents:title"],
                    query=[0.1, 0.2, 0.3],  # text embedding vector
                    query_image_bytes=b"image_data",  # image bytes
                    combine_with_text=True,
                    text_weight=0.3,
                    image_weight=0.7,
                    top_k=5
                )
        """
        if query is None and not query_image_bytes and not query_string:
            raise ValueError(
                "Must provide either query (text embedding), "
                "query_image_bytes, or query_string"
            )

        if combine_with_text and not (query is not None and query_image_bytes):
            raise ValueError(
                "combine_with_text=True requires both query (text embedding) "
                "and query_image_bytes"
            )

        if combine_with_text and abs(text_weight + image_weight - 1.0) > 1e-6:
            raise ValueError("text_weight + image_weight must equal 1.0 when combining")

        image_embedding = None
        if query_image_bytes is not None:
            try:
                from feast.image_utils import ImageFeatureExtractor

                model_name = query_image_model or "resnet34"
                extractor = ImageFeatureExtractor(model_name)
                image_embedding = extractor.extract_embedding(query_image_bytes)
            except ImportError:
                raise ImportError(
                    "Image processing dependencies are not installed. "
                    "Please install with: pip install feast[image]"
                )

        text_embedding = query

        if (
            combine_with_text
            and text_embedding is not None
            and image_embedding is not None
        ):
            # Combine text and image embeddings
            from feast.image_utils import combine_embeddings

            final_query = combine_embeddings(
                text_embedding=text_embedding,
                image_embedding=image_embedding,
                strategy=combine_strategy,
                text_weight=text_weight,
                image_weight=image_weight,
            )
        elif image_embedding is not None:
            final_query = image_embedding
        elif text_embedding is not None:
            final_query = text_embedding
        else:
            final_query = None

        effective_query = final_query

        assert effective_query is not None or query_string is not None, (
            "Either query embedding or query_string must be provided."
        )

        (
            available_feature_views,
            available_odfv_views,
        ) = utils._get_feature_views_to_use(
            registry=self.registry,
            project=self.project,
            features=features,
            allow_cache=True,
            hide_dummy_entity=False,
        )
        feature_view_set = set()
        for feature in features:
            fv_name, _, _ = utils._parse_feature_ref(feature)
            if fv_name in [fv.name for fv in available_odfv_views]:
                feature_view: Union[OnDemandFeatureView, FeatureView] = (
                    self.get_on_demand_feature_view(fv_name)
                )
            else:
                feature_view = self.get_feature_view(fv_name)
            feature_view_set.add(feature_view.name)
        if len(feature_view_set) > 1:
            raise ValueError("Document retrieval only supports a single feature view.")
        requested_features = [
            utils._parse_feature_ref(f)[2]
            for f in features
            if isinstance(f, str) and ":" in f
        ]
        if len(available_feature_views) == 0:
            available_feature_views.extend(available_odfv_views)  # type: ignore[arg-type]

        requested_feature_view = available_feature_views[0]
        if not requested_feature_view:
            raise ValueError(
                f"Feature view {requested_feature_view} not found in the registry."
            )

        provider = self._get_provider()
        return self._retrieve_from_online_store_v2(
            provider,
            requested_feature_view,
            requested_features,
            effective_query,
            top_k,
            distance_metric,
            query_string,
            filters,
            include_feature_view_version_metadata,
        )

    async def openai_search(
        self,
        vector_store_id: str,
        query: Union[str, List[str]],
        *,
        vs_id: Optional[str] = None,
        max_num_results: int = 10,
        filters: Optional[
            Union[ComparisonFilter, CompoundFilter, Dict[str, Any]]
        ] = None,
        ranking_options: Optional[Dict[str, Any]] = None,
        rewrite_query: Optional[bool] = None,
        features_to_retrieve: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        """
        OpenAI-compatible vector store search.

        Accepts a raw query string, embeds it via the configured embedding
        provider (when ``embedding_model`` is configured in feature_store.yaml),
        and returns results in OpenAI's ``vector_store.search_results.page``
        format.

        Args:
            vector_store_id: Feature view name (maps to the OpenAI
                ``vector_store_id`` path parameter).
            query: Natural language query string, or list of strings.
            max_num_results: Maximum number of results to return.
            filters: OpenAI-compatible filters applied to the search.
            ranking_options: OpenAI-compatible ranking options. Currently
                unsupported; a ``ValueError`` is raised if
                ``score_threshold`` or ``ranker`` are provided.
            rewrite_query: Whether to rewrite the query. Currently
                unsupported; ``False`` (the default/no-op) is accepted,
                but ``True`` raises a ``ValueError``.
            features_to_retrieve: Specific feature names to return.
                If None, all features from the feature view are used.

        Returns:
            Dict matching the OpenAI ``vector_store.search_results.page``
            schema.

        Examples:
            Keyword search (no embedding model configured)::

                result = await store.openai_search(
                    vector_store_id="city_embeddings",
                    query="cities in California",
                    max_num_results=5,
                )

            Vector search (embedding model configured in YAML)::

                # feature_store.yaml has:
                #   embedding_model:
                #     model: text-embedding-3-small
                result = await store.openai_search(
                    vector_store_id="product_embeddings",
                    query="wireless audio device",
                    max_num_results=3,
                    features_to_retrieve=["name", "description"],
                )
        """
        unsupported: List[str] = []
        if ranking_options:
            if ranking_options.get("score_threshold") is not None:
                unsupported.append("ranking_options.score_threshold")
            if ranking_options.get("ranker") is not None:
                unsupported.append("ranking_options.ranker")
        if rewrite_query is True:
            unsupported.append("rewrite_query")
        if unsupported:
            raise ValueError(
                f"The following parameters are not yet supported: "
                f"{', '.join(unsupported)}. Remove them from the request or "
                f"wait for a future release that implements them."
            )

        feature_view = self.get_feature_view(vector_store_id)
        display_id = vs_id or feature_view_to_vs_id(self.project, vector_store_id)

        vector_field_metadata = _get_feature_view_vector_field_metadata(feature_view)
        distance_metric: Optional[str] = None
        if vector_field_metadata and vector_field_metadata.vector_search_metric:
            distance_metric = vector_field_metadata.vector_search_metric

        if features_to_retrieve:
            feature_names = features_to_retrieve
        else:
            feature_names = [
                f.name for f in feature_view.features if not f.vector_index
            ]

        features = [f"{feature_view.name}:{name}" for name in feature_names]
        query_text = query if isinstance(query, str) else " ".join(query)

        embeddings = await self.embedding_provider.aembed([query_text])
        query_embedding = embeddings[0]

        typed_filters: Optional[Union[ComparisonFilter, CompoundFilter]] = None
        if filters is not None:
            if isinstance(filters, dict):
                typed_filters = convert_dict_to_filter(filters)
            else:
                typed_filters = filters

        from fastapi.concurrency import run_in_threadpool

        response = await run_in_threadpool(
            lambda: self.retrieve_online_documents_v2(
                features=features,
                query=query_embedding,
                top_k=max_num_results,
                filters=typed_filters,
            )
        )

        response_dict = response.to_dict()

        entity_key_names = {
            col.name
            for col in feature_view.entity_columns
            if col.name != DUMMY_ENTITY_ID
        }

        result_data = []
        if response_dict:
            first_key = next(iter(response_dict))
            num_rows = len(response_dict.get(first_key, []))
            for i in range(num_rows):
                score = 0.0
                attributes: Dict[str, Any] = {}
                content_parts: List[Dict[str, str]] = []

                for key, values in response_dict.items():
                    val = values[i] if i < len(values) else None
                    if key == "distance":
                        raw = float(val) if val is not None else 0.0
                        score = _distance_to_score(raw, distance_metric)
                    elif key not in entity_key_names:
                        attributes[key] = val
                        if isinstance(val, str):
                            content_parts.append({"type": "text", "text": val})

                if entity_key_names:
                    key_parts = [
                        str(response_dict[k][i])
                        for k in sorted(entity_key_names)
                        if k in response_dict and i < len(response_dict[k])
                    ]
                    file_id = f"{display_id}_{'_'.join(key_parts)}"
                else:
                    file_id = f"{display_id}_{i}"

                result_data.append(
                    {
                        "file_id": file_id,
                        "filename": display_id,
                        "score": score,
                        "attributes": attributes,
                        "content": content_parts
                        if content_parts
                        else [{"type": "text", "text": str(attributes)}],
                    }
                )

        search_query = query if isinstance(query, list) else [query]
        return {
            "object": "vector_store.search_results.page",
            "search_query": search_query,
            "data": result_data,
            "has_more": False,
            "next_page": None,
        }

    def _retrieve_from_online_store(
        self,
        provider: Provider,
        table: FeatureView,
        requested_features: Optional[List[str]],
        query: List[float],
        top_k: int,
        distance_metric: Optional[str],
    ) -> List[
        Tuple[
            Timestamp, Optional[EntityKey], "FieldStatus.ValueType", Value, Value, Value
        ]
    ]:
        """
        Search and return document features from the online document store.
        """
        documents = provider.retrieve_online_documents(
            config=self.config,
            table=table,
            requested_features=requested_features,
            query=query,
            top_k=top_k,
            distance_metric=distance_metric,
        )

        read_row_protos = []
        row_ts_proto = Timestamp()

        for row_ts, entity_key, feature_val, vector_value, distance_val in documents:  # type: ignore[misc]
            # Reset timestamp to default or update if row_ts is not None
            if row_ts is not None:
                row_ts_proto.FromDatetime(row_ts)

            if feature_val is None or vector_value is None or distance_val is None:
                feature_val = Value()
                vector_value = Value()
                distance_val = Value()
                status = FieldStatus.NOT_FOUND
            else:
                status = FieldStatus.PRESENT

            read_row_protos.append(
                (
                    row_ts_proto,
                    entity_key,
                    status,
                    feature_val,
                    vector_value,
                    distance_val,
                )
            )
        return read_row_protos

    def _retrieve_from_online_store_v2(
        self,
        provider: Provider,
        table: FeatureView,
        requested_features: List[str],
        query: Optional[List[float]],
        top_k: int,
        distance_metric: Optional[str],
        query_string: Optional[str],
        filters: Optional[Union[ComparisonFilter, CompoundFilter]] = None,
        include_feature_view_version_metadata: bool = False,
    ) -> OnlineResponse:
        """
        Search and return document features from the online document store.
        """
        vector_field_metadata = _get_feature_view_vector_field_metadata(table)
        if vector_field_metadata and vector_field_metadata.vector_search_metric:
            distance_metric = vector_field_metadata.vector_search_metric

        documents = provider.retrieve_online_documents_v2(
            config=self.config,
            table=table,
            requested_features=requested_features,
            embedding=query,
            top_k=top_k,
            distance_metric=distance_metric,
            query_string=query_string,
            filters=filters,
            include_feature_view_version_metadata=include_feature_view_version_metadata,
        )

        entity_key_dict: Dict[str, List[ValueProto]] = {}
        datevals, entityvals, list_of_feature_dicts = [], [], []
        for row_ts, entity_key, feature_dict in documents:  # type: ignore[misc]
            datevals.append(row_ts)
            entityvals.append(entity_key)
            list_of_feature_dicts.append(feature_dict)
            if entity_key:
                for key, value in zip(entity_key.join_keys, entity_key.entity_values):
                    python_value = value
                    if key not in entity_key_dict:
                        entity_key_dict[key] = []
                    entity_key_dict[key].append(python_value)

        features_to_request: List[str] = []
        if requested_features:
            features_to_request = requested_features + ["distance"]
            # Add text_rank for text search queries
            if query_string is not None:
                features_to_request.append("text_rank")
        else:
            features_to_request = ["distance"]
            # Add text_rank for text search queries
            if query_string is not None:
                features_to_request.append("text_rank")

        if not datevals:
            online_features_response = GetOnlineFeaturesResponse(results=[])
            for feature in features_to_request:
                field = online_features_response.results.add()
                field.values.extend([])
                field.statuses.extend([])
                field.event_timestamps.extend([])
            online_features_response.metadata.feature_names.val.extend(
                features_to_request
            )
            feature_types = {f.name: f.dtype.to_value_type() for f in table.features}
            return OnlineResponse(online_features_response, feature_types=feature_types)

        table_entity_values, idxs, output_len = utils._get_unique_entities_from_values(
            entity_key_dict,
        )

        online_features_response = GetOnlineFeaturesResponse(results=[])
        read_rows = list(zip(datevals, list_of_feature_dicts))
        utils._populate_response_from_feature_data(
            requested_features=features_to_request,
            read_rows=[read_rows[positions[0]] for positions in idxs],
            indexes=idxs,
            online_features_response=online_features_response,
            full_feature_names=False,
            table=table,
            output_len=output_len,
            include_feature_view_version_metadata=include_feature_view_version_metadata,
        )

        utils._populate_result_rows_from_columnar(
            online_features_response=online_features_response,
            data=entity_key_dict,
        )

        feature_types = {f.name: f.dtype.to_value_type() for f in table.features}
        return OnlineResponse(online_features_response, feature_types=feature_types)

    def serve(
        self,
        host: str,
        port: int,
        type_: str = "http",
        no_access_log: bool = True,
        workers: int = 1,
        worker_connections: int = 1000,
        max_requests: int = 1000,
        max_requests_jitter: int = 50,
        metrics: bool = False,
        keep_alive_timeout: int = 30,
        tls_key_path: str = "",
        tls_cert_path: str = "",
        registry_ttl_sec: int = 60,
        gc_freeze: bool = False,
    ) -> None:
        """Start the feature consumption server locally on a given port."""
        type_ = type_.lower()
        if type_ != "http":
            raise ValueError(
                f"Python server only supports 'http'. Got '{type_}' instead."
            )
        # Start the python server
        from feast import feature_server

        feature_server.start_server(
            self,
            host=host,
            port=port,
            no_access_log=no_access_log,
            workers=workers,
            worker_connections=worker_connections,
            max_requests=max_requests,
            max_requests_jitter=max_requests_jitter,
            metrics=metrics,
            keep_alive_timeout=keep_alive_timeout,
            tls_key_path=tls_key_path,
            tls_cert_path=tls_cert_path,
            registry_ttl_sec=registry_ttl_sec,
            gc_freeze=gc_freeze,
        )

    def get_feature_server_endpoint(self) -> Optional[str]:
        """Returns endpoint for the feature server, if it exists."""
        return self.provider.get_feature_server_endpoint()

    def serve_ui(
        self,
        host: str,
        port: int,
        root_path: str = "",
        tls_key_path: str = "",
        tls_cert_path: str = "",
        cors_origins: Optional[List[str]] = None,
    ) -> None:
        """Start the UI server locally"""
        if flags_helper.is_test():
            warnings.warn(
                "The Feast UI is an experimental feature. "
                "We do not guarantee that future changes will maintain backward compatibility.",
                RuntimeWarning,
            )
        from feast import ui_server

        ui_server.start_server(
            self,
            host=host,
            port=port,
            project_id=self.config.project,
            root_path=root_path,
            tls_key_path=tls_key_path,
            tls_cert_path=tls_cert_path,
            cors_origins=cors_origins,
        )

    def serve_registry(
        self,
        port: int,
        tls_key_path: str = "",
        tls_cert_path: str = "",
        rest_api: bool = False,
        host: str = "::",
    ) -> None:
        """Start registry server locally on a given port. `host` only applies
        to the REST server (rest_api=True); defaults to dual-stack "::"."""
        if rest_api:
            from feast.api.registry.rest import rest_registry_server

            server = rest_registry_server.RestRegistryServer(self)

            server.start_server(
                port=port,
                host=host,
                tls_key_path=tls_key_path,
                tls_cert_path=tls_cert_path,
            )
        else:
            from feast import registry_server

            registry_server.start_server(
                self, port=port, tls_key_path=tls_key_path, tls_cert_path=tls_cert_path
            )

    def serve_offline(
        self,
        host: str,
        port: int,
        tls_key_path: str = "",
        tls_cert_path: str = "",
    ) -> None:
        """Start offline server locally on a given port."""
        from feast import offline_server

        offline_server.start_server(self, host, port, tls_key_path, tls_cert_path)

    def serve_transformations(self, port: int) -> None:
        """Start the feature transformation server locally on a given port."""
        warnings.warn(
            "On demand feature view is an experimental feature. "
            "This API is stable, but the functionality does not scale well for offline retrieval",
            RuntimeWarning,
        )

        from feast import transformation_server

        transformation_server.start_server(self, port)

    def write_logged_features(
        self, logs: Union[pa.Table, Path], source: FeatureService
    ):
        """
        Write logs produced by a source (currently only feature service is supported as a source)
        to an offline store.

        Args:
            logs: Arrow Table or path to parquet dataset directory on disk
            source: Object that produces logs
        """
        if not isinstance(source, FeatureService):
            raise ValueError("Only feature service is currently supported as a source")

        assert source.logging_config is not None, (
            "Feature service must be configured with logging config in order to use this functionality"
        )

        assert isinstance(logs, (pa.Table, Path))

        self._get_provider().write_feature_service_logs(
            feature_service=source,
            logs=logs,
            config=self.config,
            registry=self.registry,
        )

    def validate_logged_features(
        self,
        source: FeatureService,
        start: datetime,
        end: datetime,
        reference: ValidationReference,
        throw_exception: bool = True,
        cache_profile: bool = True,
    ) -> Optional[ValidationFailed]:
        """
        Load logged features from an offline store and validate them against provided validation reference.

        Args:
            source: Logs source object (currently only feature services are supported)
            start: lower bound for loading logged features
            end:  upper bound for loading logged features
            reference: validation reference
            throw_exception: throw exception or return it as a result
            cache_profile: store cached profile in Feast registry

        Returns:
            Throw or return (depends on parameter) ValidationFailed exception if validation was not successful
            or None if successful.

        """
        if not flags_helper.is_test():
            warnings.warn(
                "Logged features validation is an experimental feature. "
                "This API is unstable and it could and most probably will be changed in the future. "
                "We do not guarantee that future changes will maintain backward compatibility.",
                RuntimeWarning,
            )

        if not isinstance(source, FeatureService):
            raise ValueError("Only feature service is currently supported as a source")

        j = self._get_provider().retrieve_feature_service_logs(
            feature_service=source,
            start_date=start,
            end_date=end,
            config=self.config,
            registry=self.registry,
        )

        # read and run validation
        try:
            t = j.to_arrow(validation_reference=reference)
        except ValidationFailed as exc:
            if throw_exception:
                raise

            return exc
        else:
            print(f"{t.shape[0]} rows were validated.")

        if cache_profile:
            self.apply(reference)

        return None

    def get_validation_reference(
        self, name: str, allow_cache: bool = False
    ) -> ValidationReference:
        """
        Retrieves a validation reference.

        Raises:
            ValidationReferenceNotFoundException: The validation reference could not be found.
        """
        ref = self.registry.get_validation_reference(
            name, project=self.project, allow_cache=allow_cache
        )
        ref._dataset = self.get_saved_dataset(ref.dataset_name)
        return ref

    def list_validation_references(
        self, allow_cache: bool = False, tags: Optional[dict[str, str]] = None
    ) -> List[ValidationReference]:
        """
        Retrieves the list of validation references from the registry.

        Args:
            allow_cache: Whether to allow returning validation references from a cached registry.
            tags: Filter by tags.

        Returns:
            A list of validation references.
        """
        return self.registry.list_validation_references(
            self.project, allow_cache=allow_cache, tags=tags
        )

    def list_permissions(
        self, allow_cache: bool = False, tags: Optional[dict[str, str]] = None
    ) -> List[Permission]:
        """
        Retrieves the list of permissions from the registry.

        Args:
            allow_cache: Whether to allow returning permissions from a cached registry.
            tags: Filter by tags.

        Returns:
            A list of permissions.
        """
        return self.registry.list_permissions(
            self.project, allow_cache=allow_cache, tags=tags
        )

    def get_permission(self, name: str) -> Permission:
        """
        Retrieves a permission from the registry.

        Args:
            name: Name of the permission.

        Returns:
            The specified permission.

        Raises:
            PermissionObjectNotFoundException: The permission could not be found.
        """
        return self.registry.get_permission(name, self.project)

    def list_projects(
        self, allow_cache: bool = False, tags: Optional[dict[str, str]] = None
    ) -> List[Project]:
        """
        Retrieves the list of projects from the registry.

        Protected projects (feast.dev/protected-project=true) are automatically
        excluded from the results.

        Args:
            allow_cache: Whether to allow returning projects from a cached registry.
            tags: Filter by tags.

        Returns:
            A list of projects.
        """
        from feast.constants import PROTECTED_PROJECT_TAG

        projects = self.registry.list_projects(allow_cache=allow_cache, tags=tags)
        return [p for p in projects if p.tags.get(PROTECTED_PROJECT_TAG) != "true"]

    def get_project(self, name: Optional[str]) -> Project:
        """
        Retrieves a project from the registry.

        Args:
            name: Name of the project.

        Returns:
            The specified project.

        Raises:
            ProjectObjectNotFoundException: The project could not be found.
        """
        return self.registry.get_project(name or self.project)

    def delete_project(self, name: str, commit: bool = True) -> None:
        """
        Deletes a project from the registry.

        Args:
            name: Name of the project to delete.
            commit: Whether the change should be persisted immediately.

        Raises:
            ProjectNotFoundException: The project could not be found.
            ValueError: If the project is protected.
        """
        from feast.constants import PROTECTED_PROJECT_TAG

        try:
            project = self.registry.get_project(name=name, allow_cache=False)
            if project and project.tags.get(PROTECTED_PROJECT_TAG) == "true":
                raise ValueError(
                    f'Cannot delete protected project "{name}". '
                    "Protected projects are managed externally."
                )
        except ValueError:
            raise
        except Exception:
            pass
        return self.registry.delete_project(name, commit=commit)

    def list_saved_datasets(
        self,
        allow_cache: bool = False,
        tags: Optional[dict[str, str]] = None,
        namespace: Optional[str] = None,
        collection: Optional[str] = None,
        asset_type: Optional[str] = None,
        format: Optional[str] = None,
    ) -> List[SavedDataset]:
        """
        Retrieves the list of saved datasets from the registry.

        Args:
            allow_cache: Whether to allow returning saved datasets from a cached registry.
            tags: Filter by tags.
            namespace: Filter by logical namespace grouping.
            collection: Filter by collection sub-grouping within namespace.
            asset_type: Filter by catalog asset type (e.g. table, volume).
            format: Filter by storage/table format (e.g. iceberg, parquet).

        Returns:
            A list of saved datasets.
        """
        return self.registry.list_saved_datasets(
            self.project,
            allow_cache=allow_cache,
            tags=tags,
            namespace=namespace,
            collection=collection,
            asset_type=asset_type,
            format=format,
        )

    async def initialize(self) -> None:
        """Initialize long-lived clients and/or resources needed for accessing datastores"""
        await self._get_provider().initialize(self.config)

    async def close(self) -> None:
        """Cleanup any long-lived clients and/or resources"""
        await self._get_provider().close()


def _print_materialization_log(
    start_date, end_date, num_feature_views: int, online_store: str
):
    if start_date:
        print(
            f"Materializing {Style.BRIGHT + Fore.GREEN}{num_feature_views}{Style.RESET_ALL} feature views"
            f" from {Style.BRIGHT + Fore.GREEN}{utils.make_tzaware(start_date.replace(microsecond=0))}{Style.RESET_ALL}"
            f" to {Style.BRIGHT + Fore.GREEN}{utils.make_tzaware(end_date.replace(microsecond=0))}{Style.RESET_ALL}"
            f" into the {Style.BRIGHT + Fore.GREEN}{online_store}{Style.RESET_ALL} online store.\n"
        )
    else:
        print(
            f"Materializing {Style.BRIGHT + Fore.GREEN}{num_feature_views}{Style.RESET_ALL} feature views"
            f" to {Style.BRIGHT + Fore.GREEN}{utils.make_tzaware(end_date.replace(microsecond=0))}{Style.RESET_ALL}"
            f" into the {Style.BRIGHT + Fore.GREEN}{online_store}{Style.RESET_ALL} online store.\n"
        )


def _validate_feature_views(feature_views: List[BaseFeatureView]):
    """Verify feature views have case-insensitively unique names across all types.

    This validates that no two feature views (of any type: FeatureView,
    StreamFeatureView, OnDemandFeatureView) share the same case-insensitive name.
    This is critical because get_online_features uses get_any_feature_view which
    resolves names in a fixed order, potentially returning the wrong feature view.
    """
    fv_by_name: Dict[str, BaseFeatureView] = {}
    for fv in feature_views:
        case_insensitive_fv_name = fv.name.lower()
        if case_insensitive_fv_name in fv_by_name:
            existing_fv = fv_by_name[case_insensitive_fv_name]
            raise ConflictingFeatureViewNames(
                fv.name,
                existing_type=type(existing_fv).__name__,
                new_type=type(fv).__name__,
            )
        else:
            fv_by_name[case_insensitive_fv_name] = fv


def _validate_data_sources(
    data_sources: List[DataSource],
    all_feature_views: Optional[
        Sequence[
            Union[
                BaseFeatureView,
                FeatureView,
                StreamFeatureView,
                OnDemandFeatureView,
                LabelView,
            ]
        ]
    ] = None,
):
    """Verify data sources have case-insensitively unique names and validate PushSource upstream references."""
    ds_names = set()
    for ds in data_sources:
        case_insensitive_ds_name = ds.name.lower()
        if case_insensitive_ds_name in ds_names:
            raise DataSourceRepeatNamesException(case_insensitive_ds_name)
        else:
            ds_names.add(case_insensitive_ds_name)

    if all_feature_views is not None:
        known_fv_names = {fv.name for fv in all_feature_views if hasattr(fv, "name")}
        for ds in data_sources:
            if isinstance(ds, PushSource) and ds.upstream_feature_view_names:
                for upstream_name in ds.upstream_feature_view_names:
                    if upstream_name not in known_fv_names:
                        warnings.warn(
                            f"PushSource '{ds.name}' references upstream feature view '{upstream_name}' "
                            "which was not found in the current feature repository.",
                            UserWarning,
                            stacklevel=2,
                        )


# Pandas nullable dtypes for integer features, so that a null in a batch does not
# make pandas infer float64 and round large values.
_NULLABLE_INTEGER_DTYPES: Dict[FeastType, str] = {Int32: "Int32", Int64: "Int64"}


def _expand_singleton_output(output: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Turn one singleton UDF output into rows: lists fan out, scalars repeat."""
    list_lengths = {len(v) for v in output.values() if isinstance(v, list)}
    if not list_lengths:
        return [output]
    if len(list_lengths) > 1:
        raise ValueError(
            "A singleton on demand feature view returned lists of different "
            f"lengths: {sorted(list_lengths)}"
        )
    num_rows = list_lengths.pop()
    return [
        {k: v[i] if isinstance(v, list) else v for k, v in output.items()}
        for i in range(num_rows)
    ]


def _feature_columns_in_df(feature_view: Any, df: pd.DataFrame) -> List[str]:
    """Columns of ``df`` that hold ``feature_view``'s features.

    Ingestion renames ``df`` with ``batch_source.field_mapping``, so a feature
    may arrive under its source column name instead of the feature name.
    """
    field_mapping = getattr(
        getattr(feature_view, "batch_source", None), "field_mapping", None
    )
    if not isinstance(field_mapping, dict):
        field_mapping = {}
    column_for_name = {field_mapping.get(c, c): c for c in df.columns}
    return [column_for_name.get(f.name, f.name) for f in feature_view.features]


def _entity_keys_from_dataframe(feature_view: Any, df: pd.DataFrame) -> List[EntityKey]:
    """Distinct entity keys present in ``df`` for ``feature_view``'s join keys."""
    from feast.type_map import python_values_to_proto_values

    join_keys = list(getattr(feature_view, "join_keys", []) or [])
    if not join_keys:
        return []

    # Ingestion renames the pushed columns with batch_source.field_mapping
    # before it builds entity keys, so a pushed frame may name a join key by
    # its source column. Map the frame the same way before looking for them.
    field_mapping = getattr(
        getattr(feature_view, "batch_source", None), "field_mapping", None
    )
    if isinstance(field_mapping, dict) and field_mapping:
        df = df.rename(columns=field_mapping)

    if any(k not in df.columns for k in join_keys):
        return []
    value_types = {
        field.name: field.dtype.to_value_type()
        for field in getattr(feature_view, "entity_columns", [])
    }
    unique = df[join_keys].drop_duplicates()
    columns = {
        k: python_values_to_proto_values(
            unique[k].tolist(), value_types.get(k, ValueType.UNKNOWN)
        )
        for k in join_keys
    }
    return [
        EntityKey(join_keys=join_keys, entity_values=[columns[k][i] for k in join_keys])
        for i in range(len(unique))
    ]
