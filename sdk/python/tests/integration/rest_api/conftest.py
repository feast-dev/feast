import os
import subprocess
import sys
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator, List

import pytest
import requests
import yaml
from testcontainers.postgres import PostgresContainer

from tests.utils.http_server import free_port

CREDIT_SCORING_REPO = (
    "https://github.com/feast-dev/feast-credit-score-local-tutorial.git"
)
# Keep in sync with the ref in resource/feast_config_credit_scoring.yaml.
CREDIT_SCORING_COMMIT = (
    "5dbd21c52dd16b57905a1d8dd1da298c68e987d4"  # pragma: allowlist secret
)


class FeastRestClient:
    def __init__(self, base_url):
        self.base_url = base_url.rstrip("/")
        self.api_prefix = "/api/v1"

    def _build_url(self, endpoint):
        if not endpoint.startswith("/"):
            endpoint = "/" + endpoint
        return f"{self.base_url}{self.api_prefix}{endpoint}"

    def get(self, endpoint, params=None):
        params = params or {}
        params.setdefault("allow_cache", "false")
        url = self._build_url(endpoint)
        return requests.get(url, params=params, verify=False)


def _wait_for_http_ready(
    route_url: str,
    timeout: int = 300,
    interval: int = 5,
    initial_delay: int = 30,
) -> None:
    """
    Poll the HTTP endpoint until it returns a non-502 response.

    After Pod/CR readiness is confirmed, the backend behind the route may
    still be initializing.  This helper avoids the race condition where tests
    start before the Feast server is ready, causing all requests to return 502.
    """
    health_url = f"{route_url}/api/v1/projects"
    last_status = None

    if initial_delay > 0:
        print(
            f"\n Waiting {initial_delay}s for backend to start after apply/dataset creation..."
        )
        time.sleep(initial_delay)

    deadline = time.time() + timeout
    print(
        f"\n Waiting for HTTP endpoint to become ready (timeout={timeout}s): {health_url}"
    )

    while time.time() < deadline:
        try:
            resp = requests.get(health_url, timeout=10, verify=False)
            last_status = resp.status_code
            if resp.status_code != 502:
                print(f" HTTP endpoint is ready (status={resp.status_code})")
                return
            print(
                f" HTTP endpoint returned {resp.status_code}, retrying in {interval}s..."
            )
        except requests.exceptions.RequestException as exc:
            last_status = str(exc)
            print(f" HTTP request failed ({exc}), retrying in {interval}s...")

        time.sleep(interval)

    raise RuntimeError(
        f"HTTP endpoint {health_url} did not become ready within {timeout}s "
        f"(last status: {last_status})"
    )


def _run(command: List[str], cwd: Path) -> None:
    result = subprocess.run(command, cwd=cwd, capture_output=True, text=True)
    print(result.stdout)
    if result.returncode != 0:
        raise RuntimeError(f"{command} failed:\n{result.stdout}\n{result.stderr}")


def _feast(*args: str) -> List[str]:
    return [sys.executable, "-m", "feast.cli.cli", *args]


def _use_sql_registry(repo_path: Path, registry_url: str) -> None:
    config_path = repo_path / "feature_store.yaml"
    repo_config = yaml.safe_load(config_path.read_text())
    repo_config["registry"] = {
        "registry_type": "sql",
        "path": registry_url,
        "cache_ttl_seconds": 60,
        "sqlalchemy_config_kwargs": {"echo": False, "pool_pre_ping": True},
    }
    config_path.write_text(yaml.safe_dump(repo_config))


@contextmanager
def _serve_registry(repo_path: Path, log_path: Path) -> Iterator[str]:
    """Run the registry REST server until the context exits."""
    port = free_port()
    url = f"http://127.0.0.1:{port}"
    command = _feast(
        "serve_registry",
        "--no-grpc",
        "--rest-api",
        "--rest-port",
        str(port),
        "--host",
        "127.0.0.1",
    )
    with open(log_path, "w") as log:
        server = subprocess.Popen(
            command, cwd=repo_path, stdout=log, stderr=subprocess.STDOUT
        )
    try:
        deadline = time.monotonic() + 60
        while True:
            try:
                requests.get(f"{url}/api/v1/projects", timeout=10).raise_for_status()
                break
            except requests.exceptions.RequestException as exc:
                if server.poll() is not None or time.monotonic() > deadline:
                    raise RuntimeError(
                        f"The registry server did not start:\n{log_path.read_text()}"
                    ) from exc
                time.sleep(0.5)
        yield url
    finally:
        server.terminate()
        try:
            server.wait(timeout=10)
        except subprocess.TimeoutExpired:
            server.kill()
            server.wait()


@contextmanager
def _local_registry(postgres: PostgresContainer, work_dir: Path) -> Iterator[str]:
    """Apply both projects to one SQL registry and serve it from this machine."""
    registry_url = postgres.get_connection_url(driver="psycopg")

    credit_scoring = work_dir / "credit_scoring"
    credit_scoring.mkdir()
    _run(["git", "init", "--quiet"], credit_scoring)
    _run(
        ["git", "fetch", "--depth=1", CREDIT_SCORING_REPO, CREDIT_SCORING_COMMIT],
        credit_scoring,
    )
    _run(["git", "checkout", "--quiet", "FETCH_HEAD"], credit_scoring)
    credit_scoring_repo = credit_scoring / "feature_repo"

    _run(_feast("init", "driver_ranking"), work_dir)
    driver_ranking_repo = work_dir / "driver_ranking" / "feature_repo"

    for repo_path in (credit_scoring_repo, driver_ranking_repo):
        _use_sql_registry(repo_path, registry_url)
        _run(_feast("apply"), repo_path)
    _run([sys.executable, "create_ui_visible_datasets.py"], credit_scoring_repo)

    with _serve_registry(credit_scoring_repo, work_dir / "server.log") as url:
        yield url


@contextmanager
def _openshift_registry() -> Iterator[str]:
    """Deploy both projects with the Feast operator and expose the registry."""
    # Only this mode needs the kubernetes package.
    from kubernetes import client, config

    from tests.integration.rest_api.support import (
        applyFeastProject,
        create_feast_project,
        create_namespace,
        create_route,
        delete_namespace,
        deploy_and_validate_pod,
        execPodCommand,
        get_pod_name_by_prefix,
        validate_feature_store_cr_status,
    )

    # Load kubeconfig and initialize Kubernetes client
    config.load_kube_config()
    api_instance = client.CoreV1Api()

    resource_dir = Path(__file__).parent / "resource"
    namespace = "test-ns-feast-rest"
    credit_scoring = "credit-scoring"
    driver_ranking = "driver-ranking"
    # Registry REST service name created by the operator for credit-scoring
    registry_rest_service = "feast-credit-scoring-registry-rest"

    # Create test namespace
    create_namespace(api_instance, namespace)

    try:
        # Deploy dependencies
        deploy_and_validate_pod(
            namespace, str(resource_dir / "redis.yaml"), "app=redis"
        )
        deploy_and_validate_pod(
            namespace, str(resource_dir / "postgres.yaml"), "app=postgres"
        )

        # Create and validate FeatureStore CRs
        create_feast_project(
            str(resource_dir / "feast_config_credit_scoring.yaml"),
            namespace,
            credit_scoring,
        )
        validate_feature_store_cr_status(namespace, credit_scoring)

        create_feast_project(
            str(resource_dir / "feast_config_driver_ranking.yaml"),
            namespace,
            driver_ranking,
        )
        validate_feature_store_cr_status(namespace, driver_ranking)

        route_url = create_route(namespace, credit_scoring, registry_rest_service)

        # Apply feast projects
        applyFeastProject(namespace, credit_scoring)
        applyFeastProject(namespace, driver_ranking)

        # Create Saved Datasets and Permissions
        pod_name = get_pod_name_by_prefix(namespace, credit_scoring)
        execPodCommand(namespace, pod_name, ["python", "create_ui_visible_datasets.py"])
        execPodCommand(namespace, pod_name, ["python", "permissions_apply.py"])
        if not route_url:
            raise RuntimeError("Route URL could not be fetched.")

        # Wait for the HTTP endpoint to become ready before running tests.
        # Pod/CR readiness does not guarantee the backend is serving traffic;
        # the route may return 502 while the Feast server is still starting.
        _wait_for_http_ready(route_url)

        yield route_url

    finally:
        print(f"\n Deleting namespace: {namespace}")
        delete_namespace(api_instance, namespace)


@pytest.fixture(scope="session")
def feast_rest_client(request, tmp_path_factory):
    if os.getenv("RUN_ON_OPENSHIFT_CI", "false").lower() == "true":
        registry = _openshift_registry()
    else:
        registry = _local_registry(
            request.getfixturevalue("postgres_server"),
            tmp_path_factory.mktemp("registry_rest_api"),
        )
    with registry as url:
        print(f"\n Connected to Feast REST at: {url}")
        yield FeastRestClient(url)
