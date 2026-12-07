"""MLflow tracing for the feature server and the MCP servers.

When ``mlflow.enable_distributed_tracing`` is on, the feature server records an
MLflow span for each call to its feature read and write endpoints, and for each
MCP tool call. A request that carries a W3C ``traceparent`` header joins the
caller's trace, so an agent sees its Feast calls inside its own trace.
"""

import logging
import os
import sys
from contextlib import contextmanager, nullcontext
from typing import TYPE_CHECKING, Any, Dict, Iterator, Mapping, Optional

from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request

if TYPE_CHECKING:
    from feast.feature_store import FeatureStore

logger = logging.getLogger(__name__)

# Endpoints whose JSON body names the features being read.
_FEATURE_PATHS = ("/get-online-features", "/search", "/retrieve-online-documents")
# Endpoints that get a span.
_TRACED_PATHS = _FEATURE_PATHS + ("/write-to-online-store",)


def tracing_requested(store: "FeatureStore") -> bool:
    """True when feature_store.yaml turns on MLflow tracing."""
    cfg = getattr(store.config, "mlflow", None)
    return bool(cfg and cfg.enabled and cfg.enable_distributed_tracing)


def setup_tracing(store: "FeatureStore") -> bool:
    """Point MLflow at the project's experiment. Returns True if tracing is on."""
    cfg = getattr(store.config, "mlflow", None)
    if cfg and cfg.enable_distributed_tracing and not cfg.enabled:
        logger.warning(
            "MLflow tracing is off: enable_distributed_tracing also needs "
            "mlflow.enabled: true"
        )
    if not tracing_requested(store):
        return False
    return start_mlflow_tracing(
        store.config.mlflow.get_tracking_uri(), store.config.project
    )


def start_mlflow_tracing(
    tracking_uri: Optional[str] = None, experiment: Optional[str] = None
) -> bool:
    """Get MLflow ready to record spans. Returns True if it is.

    Without a tracking URI or experiment, MLflow reads ``MLFLOW_TRACKING_URI``
    and ``MLFLOW_EXPERIMENT_NAME``.
    """
    # The batch span processor exports on a background thread. By then MLflow
    # has dropped the trace of a request that came with ``traceparent``, so that
    # span is lost. Export each span when it ends instead.
    os.environ.setdefault("MLFLOW_USE_BATCH_SPAN_PROCESSOR", "false")
    try:
        import mlflow
        from mlflow.tracing import (  # noqa: F401  (MLflow 3.9+)
            set_tracing_context_from_http_request_headers,
        )
    except ImportError as e:
        logger.warning(
            "MLflow tracing is off: it needs MLflow 3.9 or later, from the "
            "mlflow extra (feast[mlflow]). Import failed: %s",
            e,
        )
        return False
    try:
        if tracking_uri:
            mlflow.set_tracking_uri(tracking_uri)
        if experiment:
            mlflow.set_experiment(experiment)
    except Exception:
        logger.warning(
            "MLflow tracing is off: could not set the MLflow tracking URI "
            "or experiment",
            exc_info=True,
        )
        return False
    logger.info("MLflow tracing is on: spans go to %s", mlflow.get_tracking_uri())
    return True


@contextmanager
def request_span(
    name: str,
    span_type: str,
    headers: Mapping[str, str],
    attributes: Optional[Dict[str, str]] = None,
) -> Iterator[Any]:
    """Record an MLflow span, in the caller's trace if it sent ``traceparent``."""
    import mlflow
    from mlflow.tracing import set_tracing_context_from_http_request_headers

    attributes = dict(attributes or {})
    if "mcp-session-id" in headers:
        attributes["feast.mcp_session_id"] = headers["mcp-session-id"]
    parent = (
        set_tracing_context_from_http_request_headers(dict(headers))
        if "traceparent" in headers
        else nullcontext()
    )
    with parent, mlflow.start_span(name, span_type=span_type) as span:
        span.set_attributes(attributes)
        yield span


def trace_headers() -> Dict[str, str]:
    """``traceparent`` of the active MLflow span, so the next service joins it.

    Empty if MLflow is not loaded or is too old to have these APIs (MLflow 2).
    """
    active_span = getattr(sys.modules.get("mlflow"), "get_current_active_span", None)
    if active_span is None or active_span() is None:
        return {}
    try:
        from mlflow.tracing import get_tracing_context_headers_for_http_request
    except ImportError:
        return {}
    return get_tracing_context_headers_for_http_request()


class TracingMiddleware(BaseHTTPMiddleware):
    """Record one MLflow span per call to a feature read or write endpoint."""

    async def dispatch(self, request: Request, call_next):  # type: ignore[override]
        path = request.url.path
        if not getattr(request.app.state, "mlflow_tracing", False) or (
            path not in _TRACED_PATHS
        ):
            return await call_next(request)

        attributes = {}
        features = await _requested_features(request)
        if features:
            attributes["feast.features"] = features
        span_type = "RETRIEVER" if path in _FEATURE_PATHS else "TOOL"
        with request_span(
            f"{request.method} {path}", span_type, request.headers, attributes
        ) as span:
            response = await call_next(request)
            span.set_attribute("http.status_code", response.status_code)
            if response.status_code >= 500:
                span.set_status("ERROR")
            return response


async def _requested_features(request: Request) -> Optional[str]:
    if request.url.path not in _FEATURE_PATHS:
        return None
    try:
        body = await request.json()
        return body.get("feature_service") or ",".join(body.get("features") or [])
    except Exception:
        return None
