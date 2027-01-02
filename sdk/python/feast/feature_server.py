# Copyright 2025 The Feast Authors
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
import functools
import gc
import os
import sys
import threading
import time
import traceback
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from importlib import resources as importlib_resources
from types import SimpleNamespace
from typing import (
    Any,
    Callable,
    DefaultDict,
    Dict,
    List,
    Literal,
    NamedTuple,
    Optional,
    Set,
    Union,
    cast,
)

import pandas as pd
from dateutil import parser
from fastapi import (
    Depends,
    FastAPI,
    HTTPException,
    Query,
    Request,
    Response,
    WebSocket,
    WebSocketDisconnect,
    status,
)
from fastapi.concurrency import run_in_threadpool
from fastapi.logger import logger
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from google.protobuf.message import DecodeError
from pydantic import BaseModel, Field, field_validator
from typeguard import TypeCheckError

import feast
from feast import metrics as feast_metrics
from feast import proto_json, utils
from feast.base_feature_view import BaseFeatureView
from feast.constants import DEFAULT_FEATURE_SERVER_REGISTRY_TTL, PROTECTED_PROJECT_TAG
from feast.data_source import PushMode
from feast.errors import (
    FeastError,
    FeastObjectNotFoundException,
    FeatureViewNotFoundException,
    ModelVersionNotFoundException,
    ProjectNotFoundException,
)
from feast.feast_object import ALL_FEATURE_VIEW_TYPES, FeastObject
from feast.feature_server_utils import convert_response_to_dict
from feast.feature_view import FeatureViewState
from feast.feature_view_utils import get_feature_view_from_feature_store
from feast.filter_models import ComparisonFilter, CompoundFilter
from feast.infra.feature_servers.base_config import MetricsConfig
from feast.permissions.action import WRITE, AuthzedAction
from feast.permissions.security_manager import (
    assert_all_permissions,
    assert_permissions,
    assert_permissions_to_update,
    authorization_blocks,
    get_security_manager,
    is_auth_necessary,
)
from feast.permissions.server.rest import inject_user_details
from feast.permissions.server.utils import (
    ServerType,
    init_auth_manager,
    init_security_manager,
    str_to_auth_manager_type,
)
from feast.tracing import TracingMiddleware, setup_tracing, tracing_requested
from feast.vector_store_utils import VectorStoreRegistry, build_vector_store_object


# TODO: deprecate this in favor of push features
class WriteToFeatureStoreRequest(BaseModel):
    feature_view_name: str
    df: dict
    allow_registry_cache: bool = True
    transform_on_write: bool = True
    version: Optional[str] = Field(
        None,
        description=(
            "Optional version to write to (e.g. 'v2'). Defaults to the active "
            "version. Requires "
            "registry.enable_online_feature_view_versioning."
        ),
    )


class UpdateInfraRequest(BaseModel):
    """Base64 protos carried before the client's registry commit."""

    tables_to_delete: List[Dict[str, str]] = []
    tables_to_keep: List[Dict[str, str]] = []
    entities_to_delete: List[Dict[str, str]] = []
    entities_to_keep: List[Dict[str, str]] = []
    partial: bool = False


class TeardownInfraRequest(BaseModel):
    """Objects to tear down, sent by RemoteOnlineStore.teardown()."""

    tables: List[Dict[str, str]] = []
    entities: List[Dict[str, str]] = []


class PushFeaturesRequest(BaseModel):
    push_source_name: str
    df: dict
    allow_registry_cache: bool = True
    to: str = "online"
    transform_on_write: bool = True


class MaterializeRequest(BaseModel):
    start_ts: Optional[str] = None
    end_ts: Optional[str] = None
    feature_views: Optional[List[str]] = None
    disable_event_timestamp: bool = False
    full_feature_names: bool = False
    version: Optional[str] = Field(
        None,
        description=(
            "Optional version to materialize (e.g. 'v2'). Requires feature_views "
            "with exactly one entry and registry.enable_online_feature_view_versioning."
        ),
    )


class MaterializeIncrementalRequest(BaseModel):
    end_ts: str
    feature_views: Optional[List[str]] = None
    full_feature_names: bool = False
    version: Optional[str] = Field(
        None,
        description=(
            "Optional version to materialize (e.g. 'v2'). Requires feature_views "
            "with exactly one entry and registry.enable_online_feature_view_versioning."
        ),
    )


class GetOnlineFeaturesRequest(BaseModel):
    entities: Dict[str, List[Any]]
    feature_service: Optional[str] = None
    model_version: Optional[str] = Field(
        None,
        description=(
            "For a feature service backed by a model: the model version whose "
            "features to return. Defaults to the version synced last."
        ),
    )
    features: List[str] = []
    full_feature_names: bool = False
    include_feature_view_version_metadata: bool = False
    sequence_length: int = Field(
        1,
        ge=0,
        description=(
            "Events to return per entity for feature views with online_config "
            "mode='sequence'. 0 or 1 returns one value per feature. Above 1, each "
            "value is a list, with a '<feature>__timestamps' list next to it."
        ),
    )
    sequence_offset: int = Field(
        0, ge=0, description="Events to skip per entity, for paging."
    )
    sequence_order: Literal["desc", "asc"] = Field(
        "desc", description="'desc' for newest first, 'asc' for oldest first."
    )


class GetOnlineDocumentsRequest(BaseModel):
    feature_service: Optional[str] = None
    features: List[str] = []
    full_feature_names: bool = False
    include_feature_view_version_metadata: bool = False
    top_k: Optional[int] = None
    query: Optional[List[float]] = None
    query_string: Optional[str] = None
    distance_metric: Optional[str] = None
    api_version: Optional[int] = 1
    filters: Optional[Union[ComparisonFilter, CompoundFilter]] = None


class OpenAISearchMetadata(BaseModel):
    features_to_retrieve: Optional[List[str]] = None
    content_field: Optional[str] = None


class OpenAIRankingOptions(BaseModel):
    ranker: Optional[str] = None
    score_threshold: Optional[float] = None


class OpenAISearchRequest(BaseModel):
    query: Union[str, List[str]]
    filters: Optional[Union[ComparisonFilter, CompoundFilter]] = None
    max_num_results: Optional[int] = 10
    ranking_options: Optional[OpenAIRankingOptions] = None
    rewrite_query: Optional[bool] = None
    metadata: Optional[OpenAISearchMetadata] = None


class OpenAIVectorStoreObject(BaseModel):
    id: str
    object: str = "vector_store"
    name: str
    status: str = "completed"
    created_at: int = 0


class FeatureVectorResponse(BaseModel):
    values: List[Any] = []
    statuses: List[str] = []
    event_timestamps: List[str] = []


class FeatureViewMetadataResponse(BaseModel):
    name: str = ""
    version: int = 0


class OnlineFeaturesMetadataResponse(BaseModel):
    feature_names: List[str] = []
    feature_view_metadata: List[FeatureViewMetadataResponse] = []

    @field_validator("feature_names", mode="before")
    @classmethod
    def _unwrap_feature_list(cls, v: Any) -> Any:
        """Accept both the proto_json-patched flat list and the raw
        protobuf ``{"val": [...]}`` dict produced by ``MessageToDict``
        when the monkey-patch is absent or ineffective."""
        if isinstance(v, dict) and "val" in v:
            return v["val"]
        return v


class OnlineFeaturesResponse(BaseModel):
    metadata: Optional[OnlineFeaturesMetadataResponse] = None
    results: List[FeatureVectorResponse] = []
    status: Optional[bool] = None


class ChatMessage(BaseModel):
    role: str
    content: str


class ChatRequest(BaseModel):
    messages: List[ChatMessage]


def _parse_feature_info(
    features: Union[List[str], "feast.FeatureService"],
) -> tuple:
    """Return ``(feature_view_names, feature_count)`` from resolved features.

    ``features`` is either a list of ``"feature_view:feature"`` strings or
    a ``FeatureService`` with ``feature_view_projections``.

    Returns:
        (fv_names, feat_count) where fv_names is a list of unique feature
        view name strings and feat_count is the total number of features.
    """
    from feast.feature_service import FeatureService
    from feast.utils import _parse_feature_ref

    if isinstance(features, FeatureService):
        projections = features.feature_view_projections
        fv_names = [p.name for p in projections]
        feat_count = sum(len(p.features) for p in projections)
    elif isinstance(features, list):
        feat_count = len(features)
        fv_names = list({_parse_feature_ref(ref)[0] for ref in features if ":" in ref})
    else:
        fv_names = []
        feat_count = 0
    return fv_names, feat_count


def _resolve_feature_counts(
    features: Union[List[str], "feast.FeatureService"],
) -> tuple:
    """Return ``(feature_count_str, feature_view_count_str)`` for Prometheus labels."""
    fv_names, feat_count = _parse_feature_info(features)
    return str(feat_count), str(len(fv_names))


def bin_feature_count(count: int, bins: List[int]) -> str:
    """Map a raw feature count to an inclusive range label."""
    if count == 0:
        return "0"

    lower = 1

    for upper in bins:
        if count <= upper:
            return f"{lower}-{upper}"
        lower = upper + 1

    return f"{lower}+"


def _emit_online_audit(
    request: GetOnlineFeaturesRequest,
    features: Union[List[str], "feast.FeatureService"],
    entity_count: int,
    status: str,
    latency_ms: float,
):
    """Best-effort audit log emission for online feature requests."""
    if not feast_metrics._config.audit_logging:
        return
    try:
        from feast.permissions.security_manager import get_security_manager

        requestor_id = "anonymous"
        sm = get_security_manager()
        if sm and sm.current_user:
            requestor_id = sm.current_user.username or "anonymous"

        fv_names, feat_count = _parse_feature_info(features)

        feast_metrics.emit_online_audit_log(
            requestor_id=requestor_id,
            entity_keys=list(request.entities.keys()),
            entity_count=entity_count,
            feature_views=fv_names,
            feature_count=feat_count,
            status=status,
            latency_ms=latency_ms,
        )
    except Exception:
        logger.warning("Failed to emit online audit log", exc_info=True)


async def _authorize(check: Callable, *args: Any, **kwargs: Any) -> Any:
    """Run a permission check without blocking the event loop.

    Feast's own checks only take CPU time, so they skip the thread pool.
    """
    if authorization_blocks():
        return await run_in_threadpool(check, *args, **kwargs)
    return check(*args, **kwargs)


async def _get_features(
    request: Union[GetOnlineFeaturesRequest, GetOnlineDocumentsRequest],
    store: "feast.FeatureStore",
):
    model_version = getattr(request, "model_version", None)
    if model_version is not None and not request.feature_service:
        raise HTTPException(
            status_code=422, detail="model_version requires feature_service"
        )
    if request.feature_service:
        feature_service = await run_in_threadpool(
            store.get_feature_service, request.feature_service, allow_cache=True
        )
        await _authorize(
            assert_permissions,
            resource=feature_service,
            actions=[AuthzedAction.READ_ONLINE],
        )
        if model_version is not None:
            feature_service = feature_service.for_model_version(model_version)
        elif feature_service.model and not feature_service.current_model_version:
            raise ModelVersionNotFoundException(request.feature_service, None, [])
        features = feature_service  # type: ignore
    elif is_auth_necessary(get_security_manager()):
        all_feature_views, all_on_demand_feature_views = await run_in_threadpool(
            utils._get_feature_views_to_use,
            store.registry,
            store.project,
            request.features,
            allow_cache=True,
            hide_dummy_entity=False,
        )
        await _authorize(
            assert_all_permissions,
            resources=[*all_feature_views, *all_on_demand_feature_views],
            actions=[AuthzedAction.READ_ONLINE],
        )
        features = request.features  # type: ignore
    else:
        features = request.features  # type: ignore
    return features


async def load_static_artifacts(app: FastAPI, store):
    """
    Load static artifacts (models, lookup tables, etc.) into app.state.

    This function can be extended to load various types of static artifacts:
    - Small ML models (scikit-learn, small neural networks)
    - Lookup tables and reference data
    - Configuration parameters
    - Pre-computed embeddings

    Note: Not recommended for large language models - use dedicated
    model serving solutions (vLLM, TGI, etc.) for those.
    """
    try:
        # Import here to avoid loading heavy dependencies unless needed
        import importlib.util
        import inspect
        from pathlib import Path

        # Look for static artifacts loading in the feature repository
        # This allows templates and users to define their own artifact loading
        repo_path = Path(store.repo_path) if store.repo_path else Path.cwd()
        artifacts_file = repo_path / "static_artifacts.py"

        if artifacts_file.exists():
            # Load and execute custom static artifacts loading
            spec = importlib.util.spec_from_file_location(
                "static_artifacts", artifacts_file
            )
            if spec and spec.loader:
                artifacts_module = importlib.util.module_from_spec(spec)
                spec.loader.exec_module(artifacts_module)

                # Look for load_artifacts function
                if hasattr(artifacts_module, "load_artifacts"):
                    load_func = artifacts_module.load_artifacts
                    if inspect.iscoroutinefunction(load_func):
                        await load_func(app)
                    else:
                        load_func(app)
                    logger.info("Loaded static artifacts from static_artifacts.py")
    except Exception as e:
        # Non-fatal error - feature server should still start
        logger.warning(f"Failed to load static artifacts: {e}")


def _authorize_materialize_views(
    store: "feast.FeatureStore",
    feature_view_names: Optional[List[str]],
    version: Optional[str] = None,
) -> List[str]:
    """Resolve + authorize feature views for materialization.

    Returns the resolved list of FV names (all eligible FVs when
    feature_view_names is None).
    """
    parsed_version = store._validate_materialize_version(version, feature_view_names)
    feature_views_to_materialize = store._get_feature_views_to_materialize(
        feature_view_names, version=parsed_version
    )
    for fv in feature_views_to_materialize:
        assert_permissions(
            resource=fv,
            actions=[AuthzedAction.WRITE_ONLINE],
        )
    return [fv.name for fv in feature_views_to_materialize]


def _check_already_materializing(
    store: "feast.FeatureStore",
    fv_names: List[str],
) -> Optional[JSONResponse]:
    """Return a 409 JSONResponse if any requested FV is already MATERIALIZING."""
    conflicting: List[str] = []
    for fv_name in fv_names:
        try:
            fv = store.registry.get_feature_view(
                fv_name, store.project, allow_cache=False
            )
            if getattr(fv, "state", None) == FeatureViewState.MATERIALIZING:
                conflicting.append(fv_name)
        except (FeatureViewNotFoundException, KeyError):
            pass
        except Exception as e:
            logger.warning(
                f"Unexpected error checking MATERIALIZING state for {fv_name}: {e}"
            )
    if conflicting:
        return JSONResponse(
            status_code=409,
            content={
                "error": (
                    f"Cannot start async materialization — the following feature "
                    f"views are already in MATERIALIZING state: {conflicting}. "
                    f"Use ?force=true to override."
                ),
                "feature_views": conflicting,
            },
        )
    return None


def _update_fv_state(
    store: "feast.FeatureStore",
    fv_names: List[str],
    state: FeatureViewState,
) -> None:
    """Set FV state in the registry for each named feature view."""
    for fv_name in fv_names:
        try:
            fv = store.registry.get_feature_view(
                fv_name, store.project, allow_cache=False
            )
            fv.state = state
            store.registry.apply_feature_view(fv, store.project)
        except (FeatureViewNotFoundException, KeyError):
            logger.warning(f"Feature view {fv_name} not found; skip state={state}")
        except Exception as e:
            logger.warning(f"Failed to set state={state} for {fv_name}: {e}")


def _reset_stuck_materializing_to_generated(
    store: "feast.FeatureStore",
    fv_names: List[str],
) -> None:
    """Reset FVs currently in MATERIALIZING to GENERATED (force override)."""
    stuck: List[str] = []
    for fv_name in fv_names:
        try:
            fv = store.registry.get_feature_view(
                fv_name, store.project, allow_cache=False
            )
            if getattr(fv, "state", None) == FeatureViewState.MATERIALIZING:
                stuck.append(fv_name)
        except (FeatureViewNotFoundException, KeyError):
            pass
        except Exception as e:
            logger.warning(f"Unexpected error while force-resetting {fv_name}: {e}")
    if stuck:
        _update_fv_state(store, stuck, FeatureViewState.GENERATED)
        logger.info(
            "Force reset MATERIALIZING → GENERATED for feature views: %s", stuck
        )


def _parse_materialize_timestamps(
    request: "MaterializeRequest",
) -> tuple:
    """Parse and validate start/end timestamps from a MaterializeRequest."""
    if request.disable_event_timestamp:
        return datetime(1970, 1, 1, tzinfo=timezone.utc), utils._utc_now()

    if not request.start_ts or not request.end_ts:
        raise ValueError(
            "start_ts and end_ts are required when disable_event_timestamp is False"
        )
    try:
        start_date = utils.make_tzaware(parser.parse(request.start_ts))
        end_date = utils.make_tzaware(parser.parse(request.end_ts))
    except (ValueError, TypeError) as e:
        raise ValueError(f"Invalid timestamp format: {e}") from e

    if start_date >= end_date:
        raise ValueError(f"start_ts ({start_date}) must be before end_ts ({end_date})")
    return start_date, end_date


def get_app(
    store: "feast.FeatureStore",
    registry_ttl_sec: int = DEFAULT_FEATURE_SERVER_REGISTRY_TTL,
):
    """
    Creates a FastAPI app that can be used to start a feature server.

    Args:
        store: The FeatureStore to use for serving features
        registry_ttl_sec: The TTL in seconds for the registry cache

    Returns:
        A FastAPI app

    Example:
        ```python
        from feast import FeatureStore

        store = FeatureStore(repo_path="feature_repo")
        app = get_app(store)
        ```

    The app provides the following endpoints:
    - `/get-online-features`: Get online features
    - `/search`: Vector similarity search (RAG)
    - `/retrieve-online-documents`: Deprecated alias for `/search`
    - `/v1/vector_stores`: List vector stores (GET)
    - `/v1/vector_stores/{vector_store_id}`: Get a vector store (GET)
    - `/v1/vector_stores/{vector_store_id}/search`: OpenAI-compatible vector search
    - `/push`: Push features to the feature store
    - `/write-to-online-store`: Write to the online store
    - `/health`: Liveness check (process up; no registry I/O)
    - `/materialize`: Materialize features
    - `/materialize-incremental`: Materialize features incrementally
    - `/chat`: Chat UI
    - `/ws/chat`: WebSocket endpoint for chat
    MCP Support:
    - If MCP is enabled in feature server configuration, MCP endpoints will be added automatically
    """
    proto_json.patch()
    # Asynchronously refresh registry, notifying shutdown and canceling the active timer if the app is shutting down
    shutting_down = False
    active_timer: Optional[threading.Timer] = None
    # --- Offline write batching config and batcher ---
    fs_cfg = getattr(store.config, "feature_server", None)
    batching_cfg = None
    if fs_cfg is not None:
        enabled = getattr(fs_cfg, "offline_push_batching_enabled", False)
        batch_size = getattr(fs_cfg, "offline_push_batching_batch_size", None)
        batch_interval_seconds = getattr(
            fs_cfg, "offline_push_batching_batch_interval_seconds", None
        )

        if enabled is True:
            size_ok = isinstance(batch_size, int) and not isinstance(batch_size, bool)
            interval_ok = isinstance(batch_interval_seconds, int) and not isinstance(
                batch_interval_seconds, bool
            )
            if size_ok and interval_ok:
                batching_cfg = SimpleNamespace(
                    enabled=True,
                    batch_size=batch_size,
                    batch_interval_seconds=batch_interval_seconds,
                )
            else:
                logger.warning(
                    "Offline write batching enabled but missing or invalid numeric values; "
                    "disabling batching (batch_size=%r, batch_interval_seconds=%r)",
                    batch_size,
                    batch_interval_seconds,
                )

    offline_batcher: Optional[OfflineWriteBatcher] = None
    if batching_cfg is not None and batching_cfg.enabled is True:
        offline_batcher = OfflineWriteBatcher(store=store, cfg=batching_cfg)
        logger.debug("Offline write batching is ENABLED")
    else:
        logger.debug("Offline write batching is DISABLED")

    # Dedicated pool for async materialize so long Spark/offline waits do not
    # starve the default executor used by online serving and run_in_threadpool.
    _mat_workers_raw = os.environ.get("FEAST_MATERIALIZE_MAX_WORKERS", "2")
    try:
        materialize_max_workers = max(1, int(_mat_workers_raw))
    except ValueError:
        logger.warning(
            "Invalid FEAST_MATERIALIZE_MAX_WORKERS=%r; using default 2",
            _mat_workers_raw,
        )
        materialize_max_workers = 2
    materialize_executor = ThreadPoolExecutor(
        max_workers=materialize_max_workers,
        thread_name_prefix="feast-materialize",
    )

    def stop_refresh():
        nonlocal shutting_down
        shutting_down = True
        if active_timer:
            active_timer.cancel()

    vs_registry = VectorStoreRegistry(store)

    def async_refresh():
        if shutting_down:
            return

        # Soft-fail: a remote registry blip must not prevent the online
        # server from binding (and answering kubelet probes).
        try:
            store.refresh_registry()
        except Exception:
            logger.warning(
                "Failed to refresh feature registry during server startup/TTL cycle",
                exc_info=True,
            )
        # VectorStoreRegistry.refresh() already logs and keeps the previous cache.
        vs_registry.refresh()

        if registry_ttl_sec:
            nonlocal active_timer
            active_timer = threading.Timer(registry_ttl_sec, async_refresh)
            active_timer.start()

    # --- Audit logging setup ---
    audit_logging_cfg = getattr(fs_cfg, "audit_logging", None)
    audit_logger_instance = None
    if audit_logging_cfg is not None and getattr(audit_logging_cfg, "enabled", False):
        from feast.audit.audit_logger import create_audit_logger_from_config

        audit_logger_instance = create_audit_logger_from_config(audit_logging_cfg)
        if audit_logger_instance:
            logger.info(
                "Structured audit logging is ENABLED (sink=%s)",
                getattr(audit_logging_cfg, "sink", "stdout"),
            )

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        # Load static artifacts before initializing store
        await load_static_artifacts(app, store)

        if audit_logger_instance is not None:
            app.state.audit_logger = audit_logger_instance

        app.state.mlflow_tracing = setup_tracing(store)
        await store.initialize()
        async_refresh()
        try:
            yield
        finally:
            stop_refresh()
            if offline_batcher is not None:
                offline_batcher.shutdown()
            # wait=False: do not block process exit on in-flight materialize
            # (same fire-and-forget contract as returning 202 mid-job).
            materialize_executor.shutdown(wait=False)
            if audit_logger_instance is not None:
                audit_logger_instance.close()
            await store.close()

    app = FastAPI(lifespan=lifespan)

    # Add audit logging middleware when enabled (REST only;
    # MCP audit is handled at the protocol layer in mcp_server.py)
    if audit_logger_instance is not None:
        from feast.audit.audit_middleware import AuditLoggingMiddleware

        app.add_middleware(AuditLoggingMiddleware)

    if tracing_requested(store):
        app.add_middleware(TracingMiddleware)

    fs_cfg = getattr(store.config, "feature_server", None)
    metrics_cfg = getattr(fs_cfg, "metrics", None)

    default_feature_count_bins = MetricsConfig().feature_count_bins
    feature_count_bins = (
        getattr(metrics_cfg, "feature_count_bins", default_feature_count_bins)
        if metrics_cfg is not None
        else default_feature_count_bins
    )

    @app.post(
        "/get-online-features",
        dependencies=[Depends(inject_user_details)],
        response_model=OnlineFeaturesResponse,
    )
    async def get_online_features(request: GetOnlineFeaturesRequest) -> Any:
        with feast_metrics.track_request_latency(
            "/get-online-features",
        ) as metrics_ctx:
            features = await _get_features(request, store)
            feat_count, fv_count = _resolve_feature_counts(features)

            metrics_ctx.feature_count = bin_feature_count(
                int(feat_count),
                feature_count_bins,
            )
            metrics_ctx.feature_view_count = fv_count

            entity_count = len(next(iter(request.entities.values()), []))
            feast_metrics.track_online_features_entities(entity_count)

            read_params = dict(
                features=features,
                entity_rows=request.entities,
                full_feature_names=request.full_feature_names,
                include_feature_view_version_metadata=request.include_feature_view_version_metadata,
                sequence_length=request.sequence_length,
                sequence_offset=request.sequence_offset,
                sequence_order=request.sequence_order,
            )

            audit_start_ms = 0.0
            audit_status = "success"
            try:
                if feast_metrics._config.audit_logging:
                    audit_start_ms = time.monotonic() * 1000
                if store._get_provider().async_supported.online.read:
                    response = await store.get_online_features_async(**read_params)  # type: ignore
                else:
                    response = await run_in_threadpool(
                        lambda: store.get_online_features(**read_params)  # type: ignore
                    )
            except Exception:
                audit_status = "error"
                raise
            finally:
                if feast_metrics._config.audit_logging:
                    audit_latency_ms = time.monotonic() * 1000 - audit_start_ms
                    _emit_online_audit(
                        request, features, entity_count, audit_status, audit_latency_ms
                    )

            response_dict = await run_in_threadpool(
                convert_response_to_dict, response.proto
            )
            return JSONResponse(content=response_dict)

    async def _search_online_documents(
        request: GetOnlineDocumentsRequest,
        *,
        metrics_path: str,
    ) -> JSONResponse:
        with feast_metrics.track_request_latency(metrics_path):
            features = await _get_features(request, store)

            read_params = dict(
                features=features,
                query=request.query,
                top_k=request.top_k,
            )
            if request.api_version == 2 and request.query_string is not None:
                read_params["query_string"] = request.query_string
            if request.api_version == 2 and request.distance_metric is not None:
                read_params["distance_metric"] = request.distance_metric
            if request.api_version == 2 and request.filters is not None:
                read_params["filters"] = request.filters

            if request.api_version == 2:
                read_params["include_feature_view_version_metadata"] = (
                    request.include_feature_view_version_metadata
                )
                response = await run_in_threadpool(
                    lambda: store.retrieve_online_documents_v2(**read_params)  # type: ignore
                )
            else:
                response = await run_in_threadpool(
                    lambda: store.retrieve_online_documents(**read_params)  # type: ignore
                )

            response_dict = await run_in_threadpool(
                convert_response_to_dict, response.proto
            )
            return JSONResponse(content=response_dict)

    @app.post(
        "/search",
        dependencies=[Depends(inject_user_details)],
        response_model=OnlineFeaturesResponse,
    )
    async def search(request: GetOnlineDocumentsRequest) -> JSONResponse:
        """Vector similarity search against online document embeddings."""
        return await _search_online_documents(request, metrics_path="/search")

    @app.post(
        "/retrieve-online-documents",
        dependencies=[Depends(inject_user_details)],
        response_model=OnlineFeaturesResponse,
        include_in_schema=False,
    )
    async def retrieve_online_documents(
        request: GetOnlineDocumentsRequest,
    ) -> JSONResponse:
        logger.warning(
            "POST /retrieve-online-documents is deprecated; use POST /search instead."
        )
        return await _search_online_documents(
            request, metrics_path="/retrieve-online-documents"
        )

    @app.get(
        "/v1/vector_stores",
        dependencies=[Depends(inject_user_details)],
    )
    async def list_vector_stores() -> JSONResponse:
        permitted: list = []
        for obj in vs_registry.list_vector_stores():
            fv = vs_registry.resolve(obj["id"])
            try:
                await _authorize(
                    assert_permissions, resource=fv, actions=[AuthzedAction.DESCRIBE]
                )
                permitted.append(obj)
            except Exception:
                pass
        return JSONResponse(content={"object": "list", "data": permitted})

    @app.get(
        "/v1/vector_stores/{vector_store_id}",
        dependencies=[Depends(inject_user_details)],
    )
    async def get_vector_store(vector_store_id: str) -> JSONResponse:
        try:
            fv = vs_registry.resolve(vector_store_id)
            await _authorize(
                assert_permissions, resource=fv, actions=[AuthzedAction.DESCRIBE]
            )
        except FeatureViewNotFoundException:
            return JSONResponse(
                status_code=404,
                content={
                    "error": {
                        "message": f"No vector store found with id '{vector_store_id}'",
                        "type": "not_found_error",
                    }
                },
            )
        return JSONResponse(content=build_vector_store_object(store.project, fv))

    @app.post(
        "/v1/vector_stores/{vector_store_id}/search",
        dependencies=[Depends(inject_user_details)],
    )
    async def vector_store_search(
        vector_store_id: str,
        request: OpenAISearchRequest,
    ) -> JSONResponse:
        with feast_metrics.track_request_latency(
            "/v1/vector_stores/{vector_store_id}/search"
        ) as metrics_ctx:
            try:
                feature_view = vs_registry.resolve(vector_store_id)
                await _authorize(
                    assert_permissions,
                    resource=feature_view,
                    actions=[AuthzedAction.READ_ONLINE],
                )

                result = await store.openai_search(
                    vector_store_id=feature_view.name,
                    query=request.query,
                    vs_id=vector_store_id,
                    max_num_results=request.max_num_results or 10,
                    filters=request.filters,
                    ranking_options=(
                        request.ranking_options.model_dump()
                        if request.ranking_options
                        else None
                    ),
                    rewrite_query=request.rewrite_query,
                    features_to_retrieve=(
                        request.metadata.features_to_retrieve
                        if request.metadata
                        else None
                    ),
                )
            except FeatureViewNotFoundException:
                metrics_ctx.status_code = 404
                return JSONResponse(
                    status_code=404,
                    content={
                        "error": {
                            "message": f"No vector store found with id '{vector_store_id}'",
                            "type": "not_found_error",
                        }
                    },
                )
            except ValueError as e:
                metrics_ctx.status_code = 422
                return JSONResponse(
                    status_code=422,
                    content={
                        "error": {
                            "message": str(e),
                            "type": "invalid_request_error",
                        }
                    },
                )
            return JSONResponse(content=result)

    @app.post("/push", dependencies=[Depends(inject_user_details)])
    async def push(request: PushFeaturesRequest) -> Response:
        with feast_metrics.track_request_latency("/push"):
            df = pd.DataFrame(request.df)
            actions = []
            if request.to == "offline":
                to = PushMode.OFFLINE
                actions = [AuthzedAction.WRITE_OFFLINE]
            elif request.to == "online":
                to = PushMode.ONLINE
                actions = [AuthzedAction.WRITE_ONLINE]
            elif request.to == "online_and_offline":
                to = PushMode.ONLINE_AND_OFFLINE
                actions = WRITE
            else:
                raise ValueError(
                    f"{request.to} is not a supported push format. Please specify one of these ['online', 'offline', 'online_and_offline']."
                )

            from feast.data_source import PushSource

            all_fvs = store.list_feature_views(
                allow_cache=request.allow_registry_cache
            ) + store.list_stream_feature_views(
                allow_cache=request.allow_registry_cache
            )
            fvs_with_push_sources = {
                fv
                for fv in all_fvs
                if (
                    fv.stream_source is not None
                    and isinstance(fv.stream_source, PushSource)
                    and fv.stream_source.name == request.push_source_name
                )
            }

            await _authorize(
                assert_all_permissions,
                resources=list(fvs_with_push_sources),
                actions=actions,
            )

            async def _push_with_to(push_to: PushMode) -> None:
                """
                Helper for performing a single push operation.

                NOTE:
                - Feast providers **do not currently support async offline writes**.
                - Therefore:
                    * ONLINE and ONLINE_AND_OFFLINE → may be async, depending on provider.async_supported.online.write
                    * OFFLINE → always synchronous, but executed via run_in_threadpool when called from HTTP handlers.
                - The OfflineWriteBatcher handles offline writes directly in its own background thread, but the offline store writes are currently synchronous only.
                """
                push_source_name = request.push_source_name
                allow_registry_cache = request.allow_registry_cache
                transform_on_write = request.transform_on_write

                # Async currently only applies to online store writes (ONLINE / ONLINE_AND_OFFLINE paths) as theres no async for offline store
                if push_to in (PushMode.ONLINE, PushMode.ONLINE_AND_OFFLINE) and (
                    store._get_provider().async_supported.online.write
                ):
                    await store.push_async(
                        push_source_name=push_source_name,
                        df=df,
                        allow_registry_cache=allow_registry_cache,
                        to=push_to,
                        transform_on_write=transform_on_write,
                    )
                else:
                    await run_in_threadpool(
                        lambda: store.push(
                            push_source_name=push_source_name,
                            df=df,
                            allow_registry_cache=allow_registry_cache,
                            to=push_to,
                            transform_on_write=transform_on_write,
                        )
                    )

            needs_online = to in (PushMode.ONLINE, PushMode.ONLINE_AND_OFFLINE)
            needs_offline = to in (PushMode.OFFLINE, PushMode.ONLINE_AND_OFFLINE)

            status_code = status.HTTP_200_OK

            if offline_batcher is None or not needs_offline:
                await _push_with_to(to)
            else:
                if needs_online:
                    await _push_with_to(PushMode.ONLINE)

                offline_batcher.enqueue(
                    push_source_name=request.push_source_name,
                    df=df,
                    allow_registry_cache=request.allow_registry_cache,
                    transform_on_write=request.transform_on_write,
                )
                status_code = status.HTTP_202_ACCEPTED

            feast_metrics.track_push(request.push_source_name, request.to)
            return Response(status_code=status_code)

    async def _get_feast_object(
        feature_view_name: str, allow_registry_cache: bool
    ) -> FeastObject:
        return await run_in_threadpool(
            get_feature_view_from_feature_store,
            store,
            feature_view_name,
            allow_registry_cache,
        )

    @app.post("/write-to-online-store", dependencies=[Depends(inject_user_details)])
    async def write_to_online_store(request: WriteToFeatureStoreRequest) -> None:
        df = pd.DataFrame(request.df)
        feature_view_name = request.feature_view_name
        allow_registry_cache = request.allow_registry_cache
        resource = await _get_feast_object(feature_view_name, allow_registry_cache)
        await _authorize(
            assert_permissions, resource=resource, actions=[AuthzedAction.WRITE_ONLINE]
        )
        if request.version is not None:
            # A snapshot can carry different tags or owner than the active version.
            versioned_resource = await run_in_threadpool(
                store._get_feature_view_version_for_online_write,
                cast(BaseFeatureView, resource),
                request.version,
            )
            await _authorize(
                assert_permissions,
                resource=cast(FeastObject, versioned_resource),
                actions=[AuthzedAction.WRITE_ONLINE],
            )
        await run_in_threadpool(
            store.write_to_online_store,
            feature_view_name=feature_view_name,
            df=df,
            allow_registry_cache=allow_registry_cache,
            transform_on_write=request.transform_on_write,
            version=request.version,
        )

    @app.post("/update-infra", dependencies=[Depends(inject_user_details)])
    async def update_infra(
        request: UpdateInfraRequest, project: Optional[str] = Query(None)
    ) -> None:
        if project is not None and project != store.project:
            raise HTTPException(400, "Infrastructure belongs to the server project")
        tables_to_keep = await _authorize(
            _decode_authorized, request.tables_to_keep, AuthzedAction.UPDATE
        )
        tables_to_delete = await _authorize(
            _decode_authorized, request.tables_to_delete, AuthzedAction.DELETE
        )
        entities_to_keep = await _authorize(
            _decode_authorized,
            request.entities_to_keep,
            AuthzedAction.UPDATE,
            entities=True,
        )
        entities_to_delete = await _authorize(
            _decode_authorized,
            request.entities_to_delete,
            AuthzedAction.DELETE,
            entities=True,
        )
        if not any(
            (tables_to_keep, tables_to_delete, entities_to_keep, entities_to_delete)
        ):
            return
        await run_in_threadpool(
            store._get_provider().online_store.update,
            config=store.config,
            tables_to_delete=tables_to_delete,
            tables_to_keep=tables_to_keep,
            entities_to_delete=entities_to_delete,
            entities_to_keep=entities_to_keep,
            partial=request.partial,
        )

    @app.post("/teardown-infra", dependencies=[Depends(inject_user_details)])
    async def teardown_infra(
        request: TeardownInfraRequest, project: Optional[str] = Query(None)
    ) -> None:
        if project is not None and project != store.project:
            raise HTTPException(400, "Infrastructure belongs to the server project")
        server_project = _server_project()
        # Some backends remove shared infrastructure even when the lists are empty.
        await _authorize(
            assert_permissions, resource=server_project, actions=[AuthzedAction.DELETE]
        )
        if server_project.tags.get(PROTECTED_PROJECT_TAG) == "true":
            raise HTTPException(403, "Cannot tear down a protected project")
        tables = await _authorize(
            _decode_authorized, request.tables, AuthzedAction.DELETE
        )
        entities = await _authorize(
            _decode_authorized, request.entities, AuthzedAction.DELETE, entities=True
        )
        await run_in_threadpool(
            store._get_provider().online_store.teardown,
            config=store.config,
            tables=tables,
            entities=entities,
        )

    def _server_project() -> feast.Project:
        # Use the stored project so tag-scoped permissions match.
        try:
            return store.registry.get_project(store.project, allow_cache=False)
        except ProjectNotFoundException:
            return feast.Project(name=store.project)

    def _decode_authorized(
        payloads: List[Dict[str, str]], action: AuthzedAction, *, entities: bool = False
    ) -> List[Any]:
        from feast.infra.online_stores.remote import decode_infra_object

        def authorize(obj: Any) -> Optional[Any]:
            if not isinstance(
                obj, feast.Entity if entities else tuple(ALL_FEATURE_VIEW_TYPES)
            ):
                raise HTTPException(400, "Unexpected infrastructure resource type")
            getter = (
                store.registry.get_entity
                if entities
                else store.registry.get_any_feature_view
            )
            if action != AuthzedAction.DELETE:
                # Existing objects need DESCRIBE + UPDATE, new ones CREATE.
                assert_permissions_to_update(
                    resource=obj,
                    getter=cast(Callable, getter),
                    project=store.project,
                    allow_cache=False,
                )
                return None
            if not is_auth_necessary(get_security_manager()):
                return None
            try:
                existing = cast(
                    FeastObject, getter(obj.name, store.project, allow_cache=False)
                )
            except FeastObjectNotFoundException:
                # A remote registry may already have committed the deletion.
                assert_permissions(resource=_server_project(), actions=[action])
                return None
            assert_permissions(resource=existing, actions=[action])
            return existing

        objects = []
        for payload in payloads:
            try:
                objects.append(decode_infra_object(payload, authorize=authorize))
            except (
                ValueError,
                KeyError,
                TypeError,
                DecodeError,
                TypeCheckError,
            ) as exc:
                raise HTTPException(400, str(exc)) from exc
        return objects

    @app.get("/health")
    async def health():
        # Keep kubelet probes cheap: do not call the registry here.
        # Remote-registry FeatureStores otherwise fail readiness while
        # list_projects() is slow or blocked (e.g. registry handler errors).
        if store is not None:
            return Response(status_code=status.HTTP_200_OK)
        return Response(status_code=status.HTTP_503_SERVICE_UNAVAILABLE)

    @app.post("/chat")
    async def chat(request: ChatRequest):
        # Process the chat request
        # For now, just return dummy text
        return {"response": "This is a dummy response from the Feast feature server."}

    @app.get("/chat")
    async def chat_ui():
        # Serve the chat UI
        static_dir_ref = importlib_resources.files(__spec__.parent) / "static/chat"  # type: ignore[name-defined, arg-type]
        with importlib_resources.as_file(static_dir_ref) as static_dir:
            with open(os.path.join(static_dir, "index.html")) as f:
                content = f.read()
        return Response(content=content, media_type="text/html")

    @app.post("/materialize", dependencies=[Depends(inject_user_details)])
    async def materialize(
        request: MaterializeRequest,
        async_mode: bool = Query(False, alias="async"),
        force: bool = Query(False),
    ):
        with feast_metrics.track_request_latency("/materialize") as metrics_ctx:
            fv_names = await _authorize(
                _authorize_materialize_views,
                store,
                request.feature_views,
                version=request.version,
            )
            start_date, end_date = _parse_materialize_timestamps(request)

            if async_mode:
                if force:
                    _reset_stuck_materializing_to_generated(store, fv_names)
                else:
                    conflict = _check_already_materializing(store, fv_names)
                    if conflict:
                        metrics_ctx.status_code = conflict.status_code
                        return conflict

                # Reserve MATERIALIZING before 202 so concurrent requests hit 409.
                # store.materialize() treats already-MATERIALIZING as a no-op.
                _update_fv_state(store, fv_names, FeatureViewState.MATERIALIZING)

                def _run_materialize():
                    try:
                        store.materialize(
                            start_date,
                            end_date,
                            fv_names,
                            disable_event_timestamp=request.disable_event_timestamp,
                            full_feature_names=request.full_feature_names,
                            version=request.version,
                        )
                    except Exception as e:
                        logger.error(
                            f"Async materialization failed for {fv_names}: {e}",
                            exc_info=True,
                        )
                        _reset_stuck_materializing_to_generated(store, fv_names)

                loop = asyncio.get_running_loop()
                loop.run_in_executor(materialize_executor, _run_materialize)

                return JSONResponse(
                    status_code=202,
                    content={"status": "accepted", "feature_views": fv_names},
                )

            await run_in_threadpool(
                store.materialize,
                start_date,
                end_date,
                fv_names,
                disable_event_timestamp=request.disable_event_timestamp,
                full_feature_names=request.full_feature_names,
                version=request.version,
            )

    @app.post("/materialize-incremental", dependencies=[Depends(inject_user_details)])
    async def materialize_incremental(
        request: MaterializeIncrementalRequest,
        async_mode: bool = Query(False, alias="async"),
        force: bool = Query(False),
    ):
        with feast_metrics.track_request_latency(
            "/materialize-incremental"
        ) as metrics_ctx:
            fv_names = await _authorize(
                _authorize_materialize_views,
                store,
                request.feature_views,
                version=request.version,
            )
            end_date = utils.make_tzaware(parser.parse(request.end_ts))

            if async_mode:
                if force:
                    _reset_stuck_materializing_to_generated(store, fv_names)
                else:
                    conflict = _check_already_materializing(store, fv_names)
                    if conflict:
                        metrics_ctx.status_code = conflict.status_code
                        return conflict

                _update_fv_state(store, fv_names, FeatureViewState.MATERIALIZING)

                def _run_materialize_incremental():
                    try:
                        store.materialize_incremental(
                            end_date,
                            fv_names,
                            full_feature_names=request.full_feature_names,
                            version=request.version,
                        )
                    except Exception as e:
                        logger.error(
                            f"Async materialize-incremental failed for {fv_names}: {e}",
                            exc_info=True,
                        )
                        _reset_stuck_materializing_to_generated(store, fv_names)

                loop = asyncio.get_running_loop()
                loop.run_in_executor(materialize_executor, _run_materialize_incremental)

                return JSONResponse(
                    status_code=202,
                    content={"status": "accepted", "feature_views": fv_names},
                )

            await run_in_threadpool(
                store.materialize_incremental,
                end_date,
                fv_names,
                full_feature_names=request.full_feature_names,
                version=request.version,
            )

    @app.exception_handler(Exception)
    async def rest_exception_handler(request: Request, exc: Exception):
        # Print the original exception on the server side
        logger.exception(traceback.format_exc())

        if isinstance(exc, FeastError):
            return JSONResponse(
                status_code=exc.http_status_code(),
                content=exc.to_error_detail(),
            )
        else:
            return JSONResponse(
                status_code=500,
                content=str(exc),
            )

    # Chat WebSocket connection manager
    class ConnectionManager:
        def __init__(self):
            self.active_connections: List[WebSocket] = []

        async def connect(self, websocket: WebSocket):
            await websocket.accept()
            self.active_connections.append(websocket)

        def disconnect(self, websocket: WebSocket):
            self.active_connections.remove(websocket)

        async def send_message(self, message: str, websocket: WebSocket):
            await websocket.send_text(message)

    manager = ConnectionManager()

    MAX_WS_CONNECTIONS = 5
    MAX_MESSAGE_SIZE = 4096
    MAX_MESSAGES_PER_MINUTE = 60
    WS_READ_TIMEOUT_SEC = 60

    @app.websocket("/ws/chat")
    async def websocket_endpoint(websocket: WebSocket):
        if len(manager.active_connections) >= MAX_WS_CONNECTIONS:
            await websocket.close(code=status.WS_1008_POLICY_VIOLATION)
            return

        await manager.connect(websocket)
        message_timestamps: List[float] = []
        try:
            while True:
                try:
                    message = await asyncio.wait_for(
                        websocket.receive_text(), timeout=WS_READ_TIMEOUT_SEC
                    )
                except asyncio.TimeoutError:
                    await websocket.close(code=status.WS_1001_GOING_AWAY)
                    return

                if len(message) > MAX_MESSAGE_SIZE:
                    await websocket.close(code=status.WS_1009_MESSAGE_TOO_BIG)
                    return

                now = time.time()
                cutoff = now - 60
                message_timestamps = [ts for ts in message_timestamps if ts >= cutoff]
                if len(message_timestamps) >= MAX_MESSAGES_PER_MINUTE:
                    await websocket.close(code=status.WS_1008_POLICY_VIOLATION)
                    return
                message_timestamps.append(now)

                # Process the received message (currently unused but kept for future implementation)
                # For now, just return dummy text
                response = f"You sent: '{message}'. This is a dummy response from the Feast feature server."

                # Stream the response word by word
                words = response.split()
                for word in words:
                    await manager.send_message(word + " ", websocket)
                    await asyncio.sleep(0.1)  # Add a small delay between words
        except WebSocketDisconnect:
            manager.disconnect(websocket)

    # Mount static files
    static_dir_ref = importlib_resources.files(__spec__.parent) / "static"  # type: ignore[name-defined, arg-type]
    with importlib_resources.as_file(static_dir_ref) as static_dir:
        app.mount("/static", StaticFiles(directory=static_dir), name="static")

    # Add MCP support if enabled in feature server configuration
    _add_mcp_support_if_enabled(app, store, audit_logger_instance)

    return app


def _add_mcp_support_if_enabled(app, store: "feast.FeatureStore", audit_logger=None):
    """Add MCP support to the FastAPI app if enabled in configuration."""
    mcp_transport_not_supported_error = None
    try:
        # Check if MCP is enabled in feature server config
        if (
            store.config.feature_server
            and hasattr(store.config.feature_server, "type")
            and store.config.feature_server.type == "mcp"
            and getattr(store.config.feature_server, "mcp_enabled", False)
        ):
            try:
                from feast.infra.mcp_servers.mcp_server import (
                    McpTransportNotSupportedError,
                    add_mcp_support_to_app,
                )

                mcp_transport_not_supported_error = McpTransportNotSupportedError
            except ImportError as e:
                logger.error(f"Error checking/adding MCP support: {e}")
                return

            mcp_server = add_mcp_support_to_app(
                app,
                store,
                store.config.feature_server,
                audit_logger=audit_logger,
                mlflow_tracing=tracing_requested(store),
            )

            if mcp_server:
                logger.info("MCP support has been enabled for the Feast feature server")
            else:
                logger.warning("MCP support was requested but could not be enabled")
        else:
            logger.debug("MCP support is not enabled in feature server configuration")
    except Exception as e:
        if mcp_transport_not_supported_error and isinstance(
            e, mcp_transport_not_supported_error
        ):
            raise
        logger.error(f"Error checking/adding MCP support: {e}")
        # Don't fail the entire server if MCP fails to initialize


if sys.platform != "win32":
    import gunicorn.app.base

    class FeastServeApplication(gunicorn.app.base.BaseApplication):
        def __init__(
            self, store: "feast.FeatureStore", metrics_enabled: bool = False, **options
        ):
            self._app = get_app(
                store=store,
                registry_ttl_sec=options["registry_ttl_sec"],
            )
            self._store = store
            self._options = options
            self._metrics_enabled = metrics_enabled
            super().__init__()

        def load_config(self):
            for key, value in self._options.items():
                if key.lower() in self.cfg.settings and value is not None:
                    self.cfg.set(key.lower(), value)

            self.cfg.set("worker_class", "uvicorn_worker.UvicornWorker")
            if self._metrics_enabled:
                self.cfg.set(
                    "post_worker_init",
                    functools.partial(_gunicorn_post_worker_init, self._store),
                )
                self.cfg.set("child_exit", _gunicorn_child_exit)

        def load(self):
            return self._app

    def _gunicorn_post_worker_init(store: "feast.FeatureStore", worker):
        """Start per-worker resource and freshness monitoring after Gunicorn forks."""
        feast_metrics.init_worker_monitoring()
        feast_metrics.init_worker_freshness_monitoring(store)

    def _gunicorn_child_exit(server, worker):
        """Clean up Prometheus metric files for a dead worker."""
        feast_metrics.mark_process_dead(worker.pid)


def _freeze_gc() -> None:
    """Move the objects that exist now out of the cyclic garbage collector.

    The registry, feature definitions and protobuf classes are built once and
    live until the process exits, yet every full collection walks all of them.
    In a worker that walk blocks the event loop, so the requests waiting on it
    look like slow online store reads. gc.collect() runs first so no garbage is
    frozen. Called in the gunicorn master before the workers are forked, so
    every worker starts frozen, including one restarted by --max-requests.
    """
    gc.collect()
    gc.freeze()
    logger.info(f"gc.freeze(): {gc.get_freeze_count()} objects frozen")


def start_server(
    store: "feast.FeatureStore",
    host: str,
    port: int,
    no_access_log: bool,
    workers: int,
    worker_connections: int,
    max_requests: int,
    max_requests_jitter: int,
    keep_alive_timeout: int,
    registry_ttl_sec: int,
    tls_key_path: str,
    tls_cert_path: str,
    metrics: bool,
    gc_freeze: bool = False,
):
    if (tls_key_path and not tls_cert_path) or (not tls_key_path and tls_cert_path):
        raise ValueError(
            "Both key and cert file paths are required to start server in TLS mode."
        )

    fs_cfg = getattr(store.config, "feature_server", None)
    metrics_cfg = getattr(fs_cfg, "metrics", None)

    metrics_from_config = getattr(metrics_cfg, "enabled", False)
    metrics_active = metrics or metrics_from_config
    gc_freeze_active = gc_freeze or getattr(fs_cfg, "gc_freeze", False)
    uses_gunicorn = sys.platform != "win32"
    if metrics_active:
        flags = feast_metrics.build_metrics_flags(metrics_cfg)
        feast_metrics.start_metrics_server(
            store,
            metrics_config=flags,
            start_resource_monitoring=not uses_gunicorn,
            start_freshness_monitoring=not uses_gunicorn,
        )

    logger.debug("start_server called")
    auth_type = str_to_auth_manager_type(store.config.auth_config.type)
    logger.info(f"Auth type: {auth_type}")
    init_security_manager(auth_type=auth_type, fs=store)
    logger.debug("Security manager initialized successfully")
    init_auth_manager(
        auth_type=auth_type,
        server_type=ServerType.REST,
        auth_config=store.config.auth_config,
    )
    logger.debug("Auth manager initialized successfully")

    if uses_gunicorn:
        options = {
            "bind": f"{host}:{port}",
            "accesslog": None if no_access_log else "-",
            "workers": workers,
            "worker_connections": worker_connections,
            "max_requests": max_requests,
            "max_requests_jitter": max_requests_jitter,
            "keepalive": keep_alive_timeout,
            "registry_ttl_sec": registry_ttl_sec,
        }

        # Add SSL options if the paths exist
        if tls_key_path and tls_cert_path:
            options["keyfile"] = tls_key_path
            options["certfile"] = tls_cert_path
        application = FeastServeApplication(
            store=store, metrics_enabled=metrics_active, **options
        )
        if gc_freeze_active:
            _freeze_gc()
        application.run()
    else:
        import uvicorn

        app = get_app(store, registry_ttl_sec)
        if gc_freeze_active:
            _freeze_gc()
        if tls_key_path and tls_cert_path:
            uvicorn.run(
                app,
                host=host,
                port=port,
                access_log=(not no_access_log),
                ssl_keyfile=tls_key_path,
                ssl_certfile=tls_cert_path,
            )
        else:
            uvicorn.run(app, host=host, port=port, access_log=(not no_access_log))


class _OfflineBatchKey(NamedTuple):
    push_source_name: str
    allow_registry_cache: bool
    transform_on_write: bool


class OfflineWriteBatcher:
    """
    In-process offline write batcher for /push requests.

    - Buffers DataFrames per (push_source_name, allow_registry_cache, transform_on_write)
    - Flushes when either:
        * total rows in a buffer >= batch_size, or
        * time since last flush >= batch_interval_seconds
    - Flush runs in a dedicated background thread so the HTTP event loop stays unblocked.
    """

    def __init__(self, store: "feast.FeatureStore", cfg: Any):
        self._store = store
        self._cfg = cfg

        # Buffers and timestamps keyed by batch key
        self._buffers: DefaultDict[_OfflineBatchKey, List[pd.DataFrame]] = defaultdict(
            list
        )
        self._last_flush: DefaultDict[_OfflineBatchKey, float] = defaultdict(time.time)
        self._inflight: Set[_OfflineBatchKey] = set()

        self._lock = threading.Lock()
        self._stop_event = threading.Event()

        # Start background flusher thread
        self._thread = threading.Thread(
            target=self._run, name="offline_write_batcher", daemon=True
        )
        self._thread.start()

        logger.debug(
            "OfflineWriteBatcher initialized: batch_size=%s, batch_interval_seconds=%s",
            getattr(cfg, "batch_size", None),
            getattr(cfg, "batch_interval_seconds", None),
        )

    # ---------- Public API ----------

    def enqueue(
        self,
        push_source_name: str,
        df: pd.DataFrame,
        allow_registry_cache: bool,
        transform_on_write: bool,
    ) -> None:
        """
        Enqueue a dataframe for offline write, grouped by push source + flags.
        Cheap and non-blocking; heavy I/O happens in background thread.
        """
        key = _OfflineBatchKey(
            push_source_name=push_source_name,
            allow_registry_cache=allow_registry_cache,
            transform_on_write=transform_on_write,
        )

        with self._lock:
            self._buffers[key].append(df)
            total_rows = sum(len(d) for d in self._buffers[key])
            should_flush = total_rows >= self._cfg.batch_size

        if should_flush:
            # Size-based flush
            logger.debug(
                "OfflineWriteBatcher size threshold reached for %s: %s rows",
                key,
                total_rows,
            )
            self._flush(key)

    def flush_all(self) -> None:
        """
        Flush all buffers synchronously. Intended for graceful shutdown.
        """
        with self._lock:
            keys = list(self._buffers.keys())
        for key in keys:
            self._flush(key)

    def shutdown(self, timeout: float = 5.0) -> None:
        """
        Stop the background thread and perform a best-effort flush.
        """
        logger.debug("Shutting down OfflineWriteBatcher")
        self._stop_event.set()
        try:
            self._thread.join(timeout=timeout)
        except Exception:
            logger.exception("Error joining OfflineWriteBatcher thread")

        # Best-effort final flush
        try:
            self.flush_all()
        except Exception:
            logger.exception("Error during final OfflineWriteBatcher flush")

    # ---------- Internal helpers ----------

    def _run(self) -> None:
        """
        Background loop: periodically checks for buffers that should be flushed
        based on time since last flush.
        """
        interval = max(1, int(getattr(self._cfg, "batch_interval_seconds", 30)))
        logger.debug(
            "OfflineWriteBatcher background loop started with check interval=%s",
            interval,
        )

        while not self._stop_event.wait(timeout=interval):
            now = time.time()
            try:
                with self._lock:
                    keys_to_flush: List[_OfflineBatchKey] = []
                    for key, dfs in list(self._buffers.items()):
                        if not dfs:
                            continue
                        last = self._last_flush[
                            key
                        ]  # this will also init the default timestamp
                        age = now - last
                        if age >= self._cfg.batch_interval_seconds:
                            logger.debug(
                                "OfflineWriteBatcher time threshold reached for %s: age=%s",
                                key,
                                age,
                            )
                            keys_to_flush.append(key)
                for key in keys_to_flush:
                    self._flush(key)
            except Exception:
                logger.exception("Error in OfflineWriteBatcher background loop")

        logger.debug("OfflineWriteBatcher background loop exiting")

    def _drain_locked(self, key: _OfflineBatchKey) -> Optional[List[pd.DataFrame]]:
        """
        Drain a single buffer; caller must hold self._lock.
        """
        if key in self._inflight:
            return None

        dfs = self._buffers.get(key)
        if not dfs:
            return None

        self._buffers[key] = []
        self._inflight.add(key)
        return dfs

    def _flush(self, key: _OfflineBatchKey) -> None:
        """
        Flush a single buffer. Extracts data under lock, then does I/O without lock.
        """
        while True:
            with self._lock:
                dfs = self._drain_locked(key)

            if not dfs:
                return

            batch_df = pd.concat(dfs, ignore_index=True)

            # NOTE: offline writes are currently synchronous only, so we call directly
            try:
                self._store.push(
                    push_source_name=key.push_source_name,
                    df=batch_df,
                    allow_registry_cache=key.allow_registry_cache,
                    to=PushMode.OFFLINE,
                    transform_on_write=key.transform_on_write,
                )
            except Exception:
                logger.exception("Error flushing offline batch for %s", key)
                with self._lock:
                    self._buffers[key] = dfs + self._buffers[key]
                    self._inflight.discard(key)
                return

            logger.debug(
                "Flushing offline batch for push_source=%s with %s rows",
                key.push_source_name,
                len(batch_df),
            )

            with self._lock:
                self._last_flush[key] = time.time()
                self._inflight.discard(key)
                pending_rows = sum(len(d) for d in self._buffers.get(key, []))
                should_flush = pending_rows >= self._cfg.batch_size

            if not should_flush:
                return

            logger.debug(
                "OfflineWriteBatcher size threshold reached for %s: %s rows",
                key,
                pending_rows,
            )
