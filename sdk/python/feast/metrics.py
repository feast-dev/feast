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

"""
Centralized Prometheus metrics for the Feast feature server.

All metrics are defined here to provide a single source of truth.
Instrumentation is **opt-in**: metric recording is gated behind a
``_config`` object whose flags are only set when
``start_metrics_server()`` is called (i.e. when the feature server is
started with ``--metrics`` or ``metrics.enabled: true`` in the YAML).

Each metric category can be individually toggled via the ``metrics``
sub-block in ``feature_store.yaml``.  When disabled, helpers
short-circuit with a fast attribute check and do zero work.

Multiprocess support
--------------------
Gunicorn pre-forks worker processes, so every worker gets its own copy
of the in-process metric state.  To aggregate across workers we use
``prometheus_client``'s multiprocess mode:

1. ``PROMETHEUS_MULTIPROCESS_DIR`` is set (to a temp dir if the user
   has not already set it) **before** any metric objects are created.
2. Gauges specify ``multiprocess_mode`` so they aggregate correctly.
3. The metrics HTTP server runs in a **dedicated child process**
   (not a thread) so that scrape aggregation never contends for the
   GIL with request-serving workers.  It uses ``MultiProcessCollector``
   to read all workers' metric files.
4. Gunicorn hooks (``post_worker_init``, ``child_exit``) are wired up
   in ``feature_server.py`` to start per-worker monitoring and to
   clean up dead-worker files.
"""

import atexit
import json
import logging
import multiprocessing
import os
import shutil
import socket
import tempfile
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Callable, Iterable, List, Optional
from wsgiref.simple_server import WSGIRequestHandler, WSGIServer, make_server

import psutil

if TYPE_CHECKING:
    from feast.feature_store import FeatureStore

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Multiprocess directory setup — MUST happen before prometheus_client import
# so that metric values are stored in shared files rather than in-process
# memory (required for Gunicorn pre-fork workers).
# ---------------------------------------------------------------------------
_prometheus_mp_dir: Optional[str] = None
_owns_mp_dir: bool = False
_owner_pid: Optional[int] = None

if "PROMETHEUS_MULTIPROCESS_DIR" not in os.environ:
    _prometheus_mp_dir = tempfile.mkdtemp(prefix="feast_metrics_")
    os.environ["PROMETHEUS_MULTIPROCESS_DIR"] = _prometheus_mp_dir
    _owns_mp_dir = True
    _owner_pid = os.getpid()
else:
    _prometheus_mp_dir = os.environ["PROMETHEUS_MULTIPROCESS_DIR"]

# prometheus_client uses two different env var names:
#   - PROMETHEUS_MULTIPROCESS_DIR  (for value storage in prometheus_client.values)
#   - PROMETHEUS_MULTIPROC_DIR     (for MultiProcessCollector)
# Both must point to the same directory.
if "PROMETHEUS_MULTIPROC_DIR" not in os.environ:
    os.environ["PROMETHEUS_MULTIPROC_DIR"] = _prometheus_mp_dir


def _cleanup_multiprocess_dir():
    # Only the process that created the directory may remove it.
    # Forked Gunicorn workers inherit _owns_mp_dir=True but have a
    # different PID; letting them delete the shared directory would
    # break metrics for sibling workers and the metrics HTTP server.
    if (
        _owns_mp_dir
        and _owner_pid == os.getpid()
        and _prometheus_mp_dir
        and os.path.isdir(_prometheus_mp_dir)
    ):
        shutil.rmtree(_prometheus_mp_dir, ignore_errors=True)


atexit.register(_cleanup_multiprocess_dir)

# Now safe to import prometheus_client — it will detect the env var.
from prometheus_client import Counter, Gauge, Histogram  # noqa: E402


# ---------------------------------------------------------------------------
# Per-category runtime flags
# ---------------------------------------------------------------------------
@dataclass
class _MetricsFlags:
    """Runtime toggle for each metric category.

    All flags default to ``False`` (disabled).  ``start_metrics_server``
    flips them on according to the user's ``MetricsConfig``.
    """

    enabled: bool = False
    resource: bool = False
    request: bool = False
    online_features: bool = False
    push: bool = False
    materialization: bool = False
    freshness: bool = False
    offline_features: bool = False
    audit_logging: bool = False
    feature_count_bins: Optional[List[int]] = None
    feature_view_count_bins: Optional[List[int]] = None


_config = _MetricsFlags()


def build_metrics_flags(metrics_config: Optional[object] = None) -> _MetricsFlags:
    """Build ``_MetricsFlags`` from a ``MetricsConfig`` object.

    If *metrics_config* is ``None`` (e.g. metrics activated purely via
    ``--metrics`` CLI with no YAML block), every category defaults to
    enabled.  Otherwise the per-category booleans are respected.
    """
    if metrics_config is None:
        return _MetricsFlags(
            enabled=True,
            resource=True,
            request=True,
            online_features=True,
            push=True,
            materialization=True,
            freshness=True,
            offline_features=True,
            audit_logging=False,
        )
    return _MetricsFlags(
        enabled=True,
        resource=getattr(metrics_config, "resource", True),
        request=getattr(metrics_config, "request", True),
        online_features=getattr(metrics_config, "online_features", True),
        push=getattr(metrics_config, "push", True),
        materialization=getattr(metrics_config, "materialization", True),
        freshness=getattr(metrics_config, "freshness", True),
        offline_features=getattr(metrics_config, "offline_features", True),
        audit_logging=getattr(metrics_config, "audit_logging", False),
        feature_count_bins=getattr(metrics_config, "feature_count_bins", None),
        feature_view_count_bins=getattr(metrics_config, "feature_view_count_bins", None),
    )


# ---------------------------------------------------------------------------
# Resource metrics — multiprocess_mode="liveall" so each live worker
# reports its own CPU/memory with a ``pid`` label.
# ---------------------------------------------------------------------------
cpu_usage_gauge = Gauge(
    "feast_feature_server_cpu_usage",
    "CPU usage percentage of the Feast feature server process",
    multiprocess_mode="liveall",
)
memory_usage_gauge = Gauge(
    "feast_feature_server_memory_usage",
    "Memory usage percentage of the Feast feature server process",
    multiprocess_mode="liveall",
)

# ---------------------------------------------------------------------------
# HTTP request metrics (Counters & Histograms aggregate automatically)
# ---------------------------------------------------------------------------
request_count = Counter(
    "feast_feature_server_request_total",
    "Total number of requests to the Feast feature server",
    ["endpoint", "status", "status_class"],
)
request_latency = Histogram(
    "feast_feature_server_request_latency_seconds",
    "Latency of requests to the Feast feature server in seconds",
    ["endpoint", "feature_count", "feature_view_count"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0),
)

# ---------------------------------------------------------------------------
# Online feature retrieval metrics
# ---------------------------------------------------------------------------
online_features_request_count = Counter(
    "feast_online_features_request_total",
    "Total online feature retrieval requests",
)
online_features_entity_count = Histogram(
    "feast_online_features_entity_count",
    "Number of entity rows per online feature request",
    buckets=(1, 5, 10, 25, 50, 100, 250, 500, 1000),
)
online_features_status_total = Counter(
    "feast_online_features_status_total",
    "Count of individual feature values by retrieval status per feature view",
    ["feature_view", "status"],
)

# ---------------------------------------------------------------------------
# Push / write metrics
# ---------------------------------------------------------------------------
push_request_count = Counter(
    "feast_push_request_total",
    "Total push requests to the feature store",
    ["push_source", "mode"],
)

# ---------------------------------------------------------------------------
# Materialization metrics
# ---------------------------------------------------------------------------
materialization_result_total = Counter(
    "feast_materialization_result_total",
    "Total materialization runs per feature view",
    ["feature_view", "status"],
)
materialization_duration_seconds = Histogram(
    "feast_materialization_duration_seconds",
    "Duration of materialization per feature view in seconds",
    ["feature_view"],
    buckets=(1.0, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0, 600.0, 1800.0, 3600.0),
)

# ---------------------------------------------------------------------------
# Sub-request timing — online store reads and ODFV transformations
# ---------------------------------------------------------------------------
online_store_read_duration_seconds = Histogram(
    "feast_feature_server_online_store_read_duration_seconds",
    "Duration of the online store read phase in seconds (covers all table reads including parallel async)",
    buckets=(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0),
)
transformation_duration_seconds = Histogram(
    "feast_feature_server_transformation_duration_seconds",
    "Duration of on-demand feature view transformations on read in seconds",
    ["odfv_name", "mode"],
    buckets=(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0),
)
write_transformation_duration_seconds = Histogram(
    "feast_feature_server_write_transformation_duration_seconds",
    "Duration of on-demand feature view transformations on write in seconds",
    ["odfv_name", "mode"],
    buckets=(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0),
)

# ---------------------------------------------------------------------------
# Feature freshness metrics — "livemax" shows the worst-case staleness across
# the workers that are running. A plain "max" also reads the files of workers
# that exited, and mark_process_dead does not delete those, so one leftover
# file pins the gauge for the life of the process group.
# ---------------------------------------------------------------------------
feature_freshness_seconds = Gauge(
    "feast_feature_freshness_seconds",
    "Seconds since the most recent materialization end time per feature view",
    ["feature_view", "project"],
    multiprocess_mode="livemax",
)

# ---------------------------------------------------------------------------
# Offline store retrieval metrics
# ---------------------------------------------------------------------------
offline_store_request_total = Counter(
    "feast_offline_store_request_total",
    "Total offline store retrieval requests",
    ["method", "status"],
)
offline_store_request_latency_seconds = Histogram(
    "feast_offline_store_request_latency_seconds",
    "Latency of offline store retrieval operations in seconds",
    ["method"],
    buckets=(0.1, 0.5, 1.0, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0, 600.0),
)
offline_store_row_count = Histogram(
    "feast_offline_store_row_count",
    "Number of rows returned by offline store retrieval",
    ["method"],
    buckets=(100, 1000, 10000, 100000, 500000, 1000000, 5000000),
)

# ---------------------------------------------------------------------------
# Audit logger — separate from the main feast logger so operators can
# route SOX-style audit entries to a dedicated sink.
# ---------------------------------------------------------------------------
audit_logger = logging.getLogger("feast.audit")

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def bin_feature_count(count: int, bins: List[int]) -> str:
    """Map a raw integer count to a bounded bin label.

    Returns ``'0'`` when *count* is 0.  For positive counts, walks *bins*
    (sorted ascending) and returns a half-open interval label such as
    ``'1-10'``, ``'11-50'``, ``'51-200'``, or ``'201+'`` (open upper
    bound for the last bin).

    This is used to convert raw ``feature_count`` / ``feature_view_count``
    values into bounded Prometheus label values, preventing unbounded
    time-series cardinality in high-throughput deployments.

    Example::

        bin_feature_count(0,   [10, 50, 200]) == '0'
        bin_feature_count(5,   [10, 50, 200]) == '1-10'
        bin_feature_count(10,  [10, 50, 200]) == '1-10'   # inclusive upper
        bin_feature_count(11,  [10, 50, 200]) == '11-50'
        bin_feature_count(201, [10, 50, 200]) == '201+'
    """
    if count == 0:
        return "0"
    prev = 0
    for b in sorted(bins):
        if count <= b:
            return f"1-{b}" if prev == 0 else f"{prev + 1}-{b}"
        prev = b
    return f"{prev + 1}+"


class RequestMetricsContext:
    """Mutable label holder yielded by :func:`track_request_latency`.

    Callers that need to resolve labels *inside* the ``with`` block
    (e.g. ``/get-online-features`` where the feature count is only
    known after ``_get_features`` succeeds) can set the attributes
    on the yielded object and they will be picked up in ``finally``.

    ``status_code`` is the HTTP status code of the response.  It defaults
    to ``200`` and is derived from the exception when the block raises,
    so handlers only need to set it when they *return* a non-2xx
    response (e.g. a 404 or 409 ``JSONResponse``).
    """

    __slots__ = ("feature_count", "feature_view_count", "status_code")

    def __init__(
        self,
        feature_count: str = "",
        feature_view_count: str = "",
        status_code: int = 200,
    ):
        self.feature_count = feature_count
        self.feature_view_count = feature_view_count
        self.status_code = status_code


def _status_code_for_exception(exc: Exception) -> int:
    """Return the HTTP status code the feature server responds with for *exc*.

    Mirrors the REST exception handling: ``FeastError`` subclasses carry
    their own status code, ``HTTPException`` is answered with its status
    code, and anything else becomes a 500.
    """
    from starlette.exceptions import HTTPException

    from feast.errors import FeastError

    if isinstance(exc, FeastError):
        return exc.http_status_code()
    if isinstance(exc, HTTPException):
        return exc.status_code
    return 500


def _status_class(status_code: int) -> str:
    """Map an HTTP status code to its class label, e.g. ``404`` -> ``"4xx"``."""
    return f"{status_code // 100}xx"


@contextmanager
def track_request_latency(
    endpoint: str, feature_count: str = "", feature_view_count: str = ""
):
    """Context manager that records endpoint latency and increments request count.

    Yields a :class:`RequestMetricsContext` whose ``feature_count``,
    ``feature_view_count`` and ``status_code`` attributes can be updated
    inside the block.  The final values are used when recording the
    histogram and counter in ``finally``, so labels are accurate even
    when they depend on work done inside the block.

    The request counter is labelled with ``status`` (``success`` for
    status codes below 400, ``error`` otherwise) and ``status_class``
    (``2xx``, ``4xx``, ``5xx``, ...), so client errors can be told
    apart from server errors.

    Gated by the ``request`` category flag.
    """
    ctx = RequestMetricsContext(feature_count, feature_view_count)
    if not _config.request:
        yield ctx
        return

    start = time.monotonic()
    try:
        yield ctx
    except Exception as exc:
        ctx.status_code = _status_code_for_exception(exc)
        raise
    finally:
        elapsed = time.monotonic() - start
        request_latency.labels(
            endpoint=endpoint,
            feature_count=ctx.feature_count,
            feature_view_count=ctx.feature_view_count,
        ).observe(elapsed)
        request_count.labels(
            endpoint=endpoint,
            status="success" if ctx.status_code < 400 else "error",
            status_class=_status_class(ctx.status_code),
        ).inc()


def track_online_features_entities(entity_count: int):
    """Record the number of entity rows in an online feature request."""
    if not _config.online_features:
        return
    online_features_request_count.inc()
    online_features_entity_count.observe(entity_count)


def track_push(push_source: str, mode: str):
    """Increment the push request counter."""
    if not _config.push:
        return
    push_request_count.labels(push_source=push_source, mode=mode).inc()


def track_online_store_read(duration_seconds: float):
    """Record the duration of the online store read phase."""
    if not _config.online_features:
        return
    online_store_read_duration_seconds.observe(duration_seconds)


def track_feature_statuses(
    feature_view_name: str,
    present_count: int,
    not_found_count: int,
    outside_max_age_count: int = 0,
):
    """Record the number of PRESENT, NOT_FOUND and OUTSIDE_MAX_AGE feature values for a feature view."""
    if not _config.online_features:
        return
    if present_count > 0:
        online_features_status_total.labels(
            feature_view=feature_view_name, status="present"
        ).inc(present_count)
    if not_found_count > 0:
        online_features_status_total.labels(
            feature_view=feature_view_name, status="not_found"
        ).inc(not_found_count)
    if outside_max_age_count > 0:
        online_features_status_total.labels(
            feature_view=feature_view_name, status="outside_max_age"
        ).inc(outside_max_age_count)


def track_transformation(odfv_name: str, mode: str, duration_seconds: float):
    """Record the duration of an on-demand feature view read-path transformation."""
    if not _config.online_features:
        return
    transformation_duration_seconds.labels(odfv_name=odfv_name, mode=mode).observe(
        duration_seconds
    )


def track_write_transformation(odfv_name: str, mode: str, duration_seconds: float):
    """Record the duration of an on-demand feature view write-path transformation."""
    if not _config.online_features:
        return
    write_transformation_duration_seconds.labels(
        odfv_name=odfv_name, mode=mode
    ).observe(duration_seconds)


def track_materialization(
    feature_view_name: str, success: bool, duration_seconds: float
):
    """Record materialization outcome and duration for a single feature view."""
    if not _config.materialization:
        return
    status = "success" if success else "failure"
    materialization_result_total.labels(
        feature_view=feature_view_name, status=status
    ).inc()
    materialization_duration_seconds.labels(feature_view=feature_view_name).observe(
        duration_seconds
    )


def emit_online_audit_log(
    *,
    requestor_id: str,
    entity_keys: List[str],
    entity_count: int,
    feature_views: List[str],
    feature_count: int,
    status: str,
    latency_ms: float,
):
    """Emit a structured JSON audit log entry for an online feature request."""
    if not _config.audit_logging:
        return
    audit_logger.info(
        _json_dumps(
            {
                "event": "online_feature_request",
                "timestamp": datetime.now(tz=timezone.utc).isoformat(),
                "requestor_id": requestor_id,
                "entity_keys": entity_keys,
                "entity_count": entity_count,
                "feature_views": feature_views,
                "feature_count": feature_count,
                "status": status,
                "latency_ms": round(latency_ms, 2),
            }
        )
    )


def emit_offline_audit_log(
    *,
    method: str,
    feature_views: List[str],
    feature_count: int,
    row_count: int,
    status: str,
    start_time: str,
    end_time: str,
    duration_ms: float,
):
    """Emit a structured JSON audit log entry for an offline feature retrieval."""
    if not _config.audit_logging:
        return
    audit_logger.info(
        _json_dumps(
            {
                "event": "offline_feature_retrieval",
                "timestamp": datetime.now(tz=timezone.utc).isoformat(),
                "method": method,
                "start_time": start_time,
                "end_time": end_time,
                "feature_views": feature_views,
                "feature_count": feature_count,
                "row_count": row_count,
                "status": status,
                "duration_ms": round(duration_ms, 2),
            }
        )
    )


def _json_dumps(obj: dict) -> str:
    return json.dumps(obj, separators=(",", ":"))


def update_feature_freshness(
    store: "FeatureStore",
) -> None:
    """
    Compute and set the freshness gauge for every feature view in the registry.

    Freshness = now - most_recent_end_time (from materialization_intervals).
    A higher value means the feature data is more stale.
    """
    try:
        feature_views = store.list_feature_views(allow_cache=True)
        stream_feature_views = store.list_stream_feature_views(allow_cache=True)
        all_views = feature_views + stream_feature_views
        now = datetime.now(tz=timezone.utc)
        for fv in all_views:
            end_time = fv.most_recent_end_time
            if end_time is not None:
                if end_time.tzinfo is None:
                    end_time = end_time.replace(tzinfo=timezone.utc)
                staleness = (now - end_time).total_seconds()
                feature_freshness_seconds.labels(
                    feature_view=fv.name, project=store.project
                ).set(staleness)
    except Exception:
        logger.debug("Failed to update feature freshness metrics", exc_info=True)


def monitor_resources(interval: int = 5):
    """Background thread target that updates CPU and memory usage gauges."""
    logger.debug("Starting resource monitoring with interval %d seconds", interval)
    p = psutil.Process()
    logger.debug("PID is %d", p.pid)
    while True:
        with p.oneshot():
            cpu_usage = p.cpu_percent()
            memory_usage = p.memory_percent()
            logger.debug("CPU usage: %s%%, Memory usage: %s%%", cpu_usage, memory_usage)
            cpu_usage_gauge.set(cpu_usage)
            memory_usage_gauge.set(memory_usage)
        time.sleep(interval)


def monitor_freshness(store: "FeatureStore", interval: int = 30):
    """Background thread target that periodically updates feature freshness gauges."""
    logger.debug(
        "Starting feature freshness monitoring with interval %d seconds", interval
    )
    while True:
        update_feature_freshness(store)
        time.sleep(interval)


# ---------------------------------------------------------------------------
# Gunicorn multiprocess helpers
# ---------------------------------------------------------------------------


def mark_process_dead(pid: int):
    """Clean up metric files for a dead Gunicorn worker.

    Called from the Gunicorn ``child_exit`` hook so that stale worker
    data no longer appears in scraped output.
    """
    if not _config.enabled:
        return
    try:
        from prometheus_client import multiprocess

        multiprocess.mark_process_dead(pid)
    except Exception:
        logger.debug("Failed to mark process %d as dead", pid, exc_info=True)


def init_worker_monitoring():
    """Start resource monitoring inside a Gunicorn worker process.

    Called from the ``post_worker_init`` hook so that each worker
    tracks its own CPU/memory independently of the master.
    """
    if _config.resource:
        t = threading.Thread(target=monitor_resources, args=(5,), daemon=True)
        t.start()


def init_worker_freshness_monitoring(store: "FeatureStore"):
    """Start feature-freshness monitoring inside a Gunicorn worker process.

    Called from the ``post_worker_init`` hook so that each worker starts
    its own freshness monitoring after the fork, not before.
    """
    if _config.freshness:
        t = threading.Thread(target=monitor_freshness, args=(store, 30), daemon=True)
        t.start()


class _QuietWSGIRequestHandler(WSGIRequestHandler):
    """Request handler that does not log each scrape to stderr.

    Avoids per-request access-log writes. The metrics server previously ran
    as a thread in the Gunicorn master; a fork while that thread held the
    stderr buffer lock left workers hung on their first log line. Same class
    of problem as #6647. prometheus_client's own server uses a silent
    handler for the same reason. Kept for the dedicated metrics process so
    scrapes stay quiet.
    """

    def log_message(self, format, *args):  # noqa: A002 - signature of the base class
        pass


def _make_metrics_httpd(port: int, app: Callable[..., Iterable[bytes]]) -> WSGIServer:
    """Build the metrics HTTP server, dual-stack ("::") when the host
    supports IPv6, or IPv4-only (falls back to `make_server`'s default
    behavior) otherwise.
    """
    from feast import utils

    if not utils._ipv6_available():
        return make_server("", port, app, handler_class=_QuietWSGIRequestHandler)

    class DualStackWSGIServer(WSGIServer):
        address_family = socket.AF_INET6

        def server_bind(self) -> None:
            self.socket.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 0)
            super().server_bind()

    return make_server(
        "::",
        port,
        app,
        server_class=DualStackWSGIServer,
        handler_class=_QuietWSGIRequestHandler,
    )


def _run_metrics_server(port: int, mp_dir: str, ready_event=None):
    """Entry point for the dedicated metrics-server child process.

    Runs in its own process so that Prometheus scrape aggregation
    (``MultiProcessCollector`` file reads + text serialization) never
    contends for the GIL with request-serving workers or the Gunicorn
    master.

    The function re-imports ``prometheus_client`` so it works correctly
    on platforms that use the ``spawn`` multiprocessing start method
    (e.g. macOS with Python 3.8+).

    Args:
        port: TCP port for the Prometheus HTTP endpoint.
        mp_dir: Path to the ``PROMETHEUS_MULTIPROCESS_DIR``.
        ready_event: Optional ``multiprocessing.Event`` that is set once
            the server has successfully bound to *port*.  The parent
            process can wait on this to confirm startup succeeded.
    """
    import signal

    os.environ.setdefault("PROMETHEUS_MULTIPROCESS_DIR", mp_dir)
    os.environ.setdefault("PROMETHEUS_MULTIPROC_DIR", mp_dir)

    from prometheus_client import CollectorRegistry, make_wsgi_app
    from prometheus_client.multiprocess import MultiProcessCollector

    try:
        registry = CollectorRegistry()
        MultiProcessCollector(registry)
        httpd = _make_metrics_httpd(port, make_wsgi_app(registry))
    except Exception:
        logger.exception(
            "Failed to initialize Prometheus metrics server on port %d "
            "(multiprocess dir: %s)",
            port,
            mp_dir,
        )
        return

    if ready_event is not None:
        ready_event.set()

    def _shutdown(signum, frame):
        threading.Thread(target=httpd.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)

    httpd.serve_forever()


# The metrics-server process started by start_metrics_server() in this process
# (the Gunicorn master), and whether the at-fork hook below is registered.
_metrics_process: Optional[multiprocessing.Process] = None
_metrics_at_fork_registered: bool = False


def _forget_metrics_process_in_child() -> None:
    """Drop the inherited metrics-server process from multiprocessing's registry.

    Runs in every child forked from the process that started the metrics
    server (for example each Gunicorn worker). A forked child inherits
    multiprocessing's registry of child processes, and at interpreter exit
    ``multiprocessing.util._exit_function`` terminates every daemon process in
    it. Without this, the first worker exit would SIGTERM the master's metrics
    server and ``/metrics`` would stop responding. The child does not own the
    process; the parent still terminates it on its own exit.
    """
    if _metrics_process is not None:
        multiprocessing.process._children.discard(_metrics_process)  # type: ignore[attr-defined]


def start_metrics_server(
    store: "FeatureStore",
    port: int = 8000,
    metrics_config: Optional["_MetricsFlags"] = None,
    start_resource_monitoring: bool = True,
    start_freshness_monitoring: bool = True,
):
    """
    Start the Prometheus metrics HTTP server and background monitoring threads.

    The HTTP endpoint runs in a **dedicated child process** so that
    scrape-time aggregation (reading mmap files from every Gunicorn
    worker, merging, and serializing to Prometheus text format) is
    fully isolated from the request-serving GIL.

    Background monitoring threads (resource, freshness) remain in-process
    because they only *write* to mmap-backed Gauges — an operation that
    is fast and does not benefit from process isolation.

    Args:
        store: The FeatureStore instance (used for freshness checks).
        port: TCP port for the Prometheus HTTP endpoint.
        metrics_config: Optional pre-built ``_MetricsFlags``.  When
            ``None`` every category defaults to **enabled**.
        start_resource_monitoring: Whether to start the CPU/memory
            monitoring thread.  Set to ``False`` when Gunicorn will
            fork workers — the ``post_worker_init`` hook starts
            per-worker monitoring instead.
        start_freshness_monitoring: Whether to start the feature-freshness
            thread here.  Set to ``False`` when Gunicorn will fork
            workers — the ``post_worker_init`` hook starts per-worker
            freshness monitoring instead.
    """
    global _config, _metrics_process, _metrics_at_fork_registered

    if metrics_config is not None:
        _config = metrics_config
    else:
        _config = _MetricsFlags(
            enabled=True,
            resource=True,
            request=True,
            online_features=True,
            push=True,
            materialization=True,
            freshness=True,
            offline_features=True,
            audit_logging=False,
        )

    ready_event = multiprocessing.Event()
    metrics_proc = multiprocessing.Process(
        target=_run_metrics_server,
        args=(port, _prometheus_mp_dir, ready_event),
        daemon=True,
        name="feast-metrics-server",
    )
    metrics_proc.start()
    _metrics_process = metrics_proc
    if not _metrics_at_fork_registered and hasattr(os, "register_at_fork"):
        os.register_at_fork(after_in_child=_forget_metrics_process_in_child)
        _metrics_at_fork_registered = True

    if ready_event.wait(timeout=5):
        logger.info(
            "Prometheus metrics server started on port %d in dedicated process (pid=%d)",
            port,
            metrics_proc.pid,
        )
    else:
        if not metrics_proc.is_alive():
            logger.error(
                "Prometheus metrics server process exited before becoming ready "
                "(port=%d). Check logs for initialization errors.",
                port,
            )
        else:
            logger.warning(
                "Prometheus metrics server process (pid=%d) did not signal readiness "
                "within 5 s — it may still be starting (port=%d).",
                metrics_proc.pid,
                port,
            )

    if _config.resource and start_resource_monitoring:
        resource_thread = threading.Thread(
            target=monitor_resources, args=(5,), daemon=True
        )
        resource_thread.start()

    if _config.freshness and start_freshness_monitoring:
        freshness_thread = threading.Thread(
            target=monitor_freshness, args=(store, 30), daemon=True
        )
        freshness_thread.start()
