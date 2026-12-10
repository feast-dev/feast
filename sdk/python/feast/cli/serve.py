import logging
import multiprocessing
import os

import click

from feast.constants import (
    DEFAULT_FEATURE_TRANSFORMATION_SERVER_PORT,
    DEFAULT_LINEAGE_SERVER_PORT,
    DEFAULT_OFFLINE_SERVER_PORT,
    DEFAULT_REGISTRY_REST_SERVER_PORT,
    DEFAULT_REGISTRY_SERVER_PORT,
)
from feast.repo_operations import create_feature_store

logging.basicConfig(level=logging.INFO)


@click.command("serve")
@click.option(
    "--host",
    "-h",
    type=click.STRING,
    default="127.0.0.1",
    show_default=True,
    help="Specify a host for the server",
)
@click.option(
    "--port",
    "-p",
    type=click.INT,
    default=6566,
    show_default=True,
    help="Specify a port for the server",
)
@click.option(
    "--type",
    "-t",
    "type_",
    type=click.STRING,
    default="http",
    show_default=True,
    help="Specify a server type: 'http' or 'grpc'",
)
@click.option(
    "--no-access-log",
    is_flag=True,
    show_default=True,
    help="Disable the Uvicorn access log",
)
@click.option(
    "--workers",
    "-w",
    type=click.INT,
    default=1,
    show_default=True,
    help="Number of worker processes. Use -1 to auto-calculate based on CPU cores",
)
@click.option(
    "--worker-connections",
    type=click.INT,
    default=1000,
    show_default=True,
    help="Maximum number of simultaneous clients per worker process",
)
@click.option(
    "--max-requests",
    type=click.INT,
    default=1000,
    show_default=True,
    help="Maximum number of requests a worker will process before restarting (prevents memory leaks)",
)
@click.option(
    "--max-requests-jitter",
    type=click.INT,
    default=50,
    show_default=True,
    help="Maximum jitter to add to max-requests to prevent thundering herd on worker restart",
)
@click.option(
    "--keep-alive-timeout",
    type=click.INT,
    default=30,
    show_default=True,
    help="Timeout for keep alive connections (seconds)",
)
@click.option(
    "--registry_ttl_sec",
    "-r",
    help="Number of seconds after which the registry is refreshed. Higher values reduce refresh overhead but increase staleness",
    type=click.INT,
    default=60,
    show_default=True,
)
@click.option(
    "--key",
    "-k",
    "tls_key_path",
    type=click.STRING,
    default="",
    show_default=False,
    help="path to TLS certificate private key. You need to pass --cert as well to start server in TLS mode",
)
@click.option(
    "--cert",
    "-c",
    "tls_cert_path",
    type=click.STRING,
    default="",
    show_default=False,
    help="path to TLS certificate public key. You need to pass --key as well to start server in TLS mode",
)
@click.option(
    "--metrics",
    "-m",
    is_flag=True,
    show_default=True,
    help="Enable the Metrics Server",
)
@click.option(
    "--gc-freeze",
    is_flag=True,
    show_default=True,
    help="Run gc.freeze() after startup so full garbage collections skip the registry and other startup objects",
)
@click.pass_context
def serve_command(
    ctx: click.Context,
    host: str,
    port: int,
    type_: str,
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
    gc_freeze: bool,
):
    """Start a feature server locally on a given port."""
    if (tls_key_path and not tls_cert_path) or (not tls_key_path and tls_cert_path):
        raise click.BadParameter(
            "Please pass --cert and --key args to start the feature server in TLS mode."
        )
    store = create_feature_store(ctx)

    # Auto-calculate workers if -1 is specified
    if workers == -1:
        workers = max(1, (multiprocessing.cpu_count() * 2) + 1)

    store.serve(
        host=host,
        port=port,
        type_=type_,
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


@click.command("serve_transformations")
@click.option(
    "--port",
    "-p",
    type=click.INT,
    default=DEFAULT_FEATURE_TRANSFORMATION_SERVER_PORT,
    help="Specify a port for the server",
)
@click.pass_context
def serve_transformations_command(ctx: click.Context, port: int):
    """[Experimental] Start a feature consumption server locally on a given port."""
    store = create_feature_store(ctx)

    store.serve_transformations(port)


@click.command("serve_registry")
@click.option(
    "--port",
    "-p",
    type=click.INT,
    default=DEFAULT_REGISTRY_SERVER_PORT,
    help="Specify a port for the server",
)
@click.option(
    "--rest-port",
    type=click.INT,
    default=DEFAULT_REGISTRY_REST_SERVER_PORT,
    show_default=True,
    help="Specify a port for the REST API server (if enabled).",
)
@click.option(
    "--key",
    "-k",
    "tls_key_path",
    type=click.STRING,
    default="",
    show_default=False,
    help="path to TLS certificate private key. You need to pass --cert as well to start server in TLS mode",
)
@click.option(
    "--cert",
    "-c",
    "tls_cert_path",
    type=click.STRING,
    default="",
    show_default=False,
    help="path to TLS certificate public key. You need to pass --key as well to start server in TLS mode",
)
@click.option(
    "--grpc/--no-grpc",
    is_flag=True,
    default=True,
    show_default=True,
    help="Start a gRPC Registry Server. Enabled by default.",
)
@click.option(
    "--rest-api",
    "-r",
    is_flag=True,
    default=False,
    show_default=True,
    help="Start a REST API Registry Server",
)
@click.option(
    "--host",
    "-h",
    type=click.STRING,
    default="::",
    show_default=True,
    help="Bind address for the REST API Registry Server (ignored for gRPC).",
)
@click.option(
    "--metrics",
    "-m",
    is_flag=True,
    show_default=True,
    help="Enable the Metrics Server",
)
@click.pass_context
def serve_registry_command(
    ctx: click.Context,
    port: int,
    tls_key_path: str,
    tls_cert_path: str,
    grpc: bool,
    rest_api: bool,
    rest_port: int,
    host: str,
    metrics: bool = False,
):
    """Start Feast Registry server (gRPC by default, REST opt-in)."""
    if (tls_key_path and not tls_cert_path) or (not tls_key_path and tls_cert_path):
        raise click.BadParameter(
            "Please pass --cert and --key args to start the registry server in TLS mode."
        )
    store = create_feature_store(ctx)

    if grpc and rest_api:
        from feast.feature_store import _maybe_start_metrics_server

        repo_path = store.repo_path
        multiprocessing.set_start_method("spawn", force=True)
        metrics_started = _maybe_start_metrics_server(
            store,
            metrics=metrics,
            start_monitors=False,
        )
        servers = [
            multiprocessing.Process(
                target=_serve_grpc_registry,
                args=(repo_path, port, tls_key_path, tls_cert_path),
                name="grpc_registry_server",
            ),
            multiprocessing.Process(
                target=_serve_rest_registry,
                args=(repo_path, rest_port, tls_key_path, tls_cert_path, host),
                name="rest_registry_server",
            ),
        ]
        logging.info("Starting Feast Registry servers (gRPC + REST)...")
        prev_parent_metrics = os.environ.get("_FEAST_PARENT_METRICS_SERVER")
        if metrics_started:
            os.environ["_FEAST_PARENT_METRICS_SERVER"] = "1"
        try:
            for p in servers:
                logging.info(f"Starting {p.name}")
                p.start()
        finally:
            if prev_parent_metrics is None:
                os.environ.pop("_FEAST_PARENT_METRICS_SERVER", None)
            else:
                os.environ["_FEAST_PARENT_METRICS_SERVER"] = prev_parent_metrics
        for p in servers:
            p.join()
    else:
        if grpc:
            store.serve_registry(
                port,
                tls_key_path,
                tls_cert_path,
                metrics=metrics,
            )
        else:
            store.serve_registry(
                port=rest_port,
                tls_key_path=tls_key_path,
                tls_cert_path=tls_cert_path,
                rest_api=rest_api,
                host=host,
                metrics=metrics,
            )


def _serve_grpc_registry(
    repo_path: str, port: int, tls_key_path: str, tls_cert_path: str
):
    from feast import FeatureStore

    store = FeatureStore(repo_path=repo_path)
    store.serve_registry(
        port=port,
        tls_key_path=tls_key_path,
        tls_cert_path=tls_cert_path,
    )


def _serve_rest_registry(
    repo_path: str,
    port: int,
    tls_key_path: str,
    tls_cert_path: str,
    host: str,
):
    from feast import FeatureStore

    store = FeatureStore(repo_path=repo_path)
    store.serve_registry(
        port=port,
        tls_key_path=tls_key_path,
        tls_cert_path=tls_cert_path,
        rest_api=True,
        host=host,
    )


@click.command("serve_offline")
@click.option(
    "--host",
    "-h",
    type=click.STRING,
    default="127.0.0.1",
    show_default=True,
    help="Specify a host for the server",
)
@click.option(
    "--port",
    "-p",
    type=click.INT,
    default=DEFAULT_OFFLINE_SERVER_PORT,
    help="Specify a port for the server",
)
@click.option(
    "--key",
    "-k",
    "tls_key_path",
    type=click.STRING,
    default="",
    show_default=False,
    help="path to TLS certificate private key. You need to pass --cert as well to start server in TLS mode",
)
@click.option(
    "--cert",
    "-c",
    "tls_cert_path",
    type=click.STRING,
    default="",
    show_default=False,
    help="path to TLS certificate public key. You need to pass --key as well to start server in TLS mode",
)
@click.pass_context
def serve_offline_command(
    ctx: click.Context,
    host: str,
    port: int,
    tls_key_path: str,
    tls_cert_path: str,
):
    """Start a remote server locally on a given host, port."""
    if (tls_key_path and not tls_cert_path) or (not tls_key_path and tls_cert_path):
        raise click.BadParameter(
            "Please pass --cert and --key args to start the offline server in TLS mode."
        )
    store = create_feature_store(ctx)

    store.serve_offline(host, port, tls_key_path, tls_cert_path)


@click.command("serve_lineage")
@click.option(
    "--host",
    "-h",
    type=click.STRING,
    default="0.0.0.0",
    show_default=True,
    help="Specify a host for the lineage server",
)
@click.option(
    "--port",
    "-p",
    type=click.INT,
    default=DEFAULT_LINEAGE_SERVER_PORT,
    show_default=True,
    help="Specify a port for the lineage server",
)
@click.option(
    "--key",
    "-k",
    "tls_key_path",
    type=click.STRING,
    default="",
    show_default=False,
    help="path to TLS certificate private key",
)
@click.option(
    "--cert",
    "-c",
    "tls_cert_path",
    type=click.STRING,
    default="",
    show_default=False,
    help="path to TLS certificate public key",
)
@click.pass_context
def serve_lineage_command(
    ctx: click.Context,
    host: str,
    port: int,
    tls_key_path: str,
    tls_cert_path: str,
):
    """Start a standalone OpenLineage lineage server."""
    if (tls_key_path and not tls_cert_path) or (not tls_key_path and tls_cert_path):
        raise click.BadParameter(
            "Please pass --cert and --key args to start the lineage server in TLS mode."
        )
    store = create_feature_store(ctx)

    try:
        from feast.lineage_server import start_lineage_server
    except ImportError as e:
        raise click.ClickException(f"OpenLineage dependencies are not installed: {e}")

    try:
        start_lineage_server(store, host, port, tls_key_path, tls_cert_path)
    except ValueError as e:
        raise click.ClickException(str(e))
