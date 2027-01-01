"""Follows one model from training to rollback. Run with: python demo.py"""

import logging
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import warnings
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

os.environ.setdefault("MLFLOW_DISABLE_AGENT_HINT", "1")
warnings.filterwarnings("ignore")

import mlflow  # noqa: E402, F401  (configures its loggers before they are silenced)
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
import requests  # noqa: E402
from identity_provider import IdentityProvider  # noqa: E402
from sklearn.linear_model import LogisticRegression  # noqa: E402

from feast import FeatureService, FeatureStore  # noqa: E402

for noisy in ("mlflow", "alembic", "feast"):
    logging.getLogger(noisy).setLevel(logging.ERROR)

HERE = Path(__file__).parent


def step(title: str) -> None:
    print(f"\n\033[1m== {title}\033[0m", flush=True)


def feast(*args: str) -> None:
    print(f"$ feast {' '.join(args)}", flush=True)
    result = subprocess.run(
        [sys.executable, "-W", "ignore::DeprecationWarning", "-m", "feast.cli.cli"]
        + list(args),
        capture_output=True,
        text=True,
    )
    output = result.stdout + result.stderr
    if result.returncode:
        sys.exit(output)
    for line in output.splitlines():
        if "feature_services" in args or "feature-services" in args:
            print(f"  {line}")
        elif "Could not read the features" in line:
            print(f"  warning: {line.split('UserWarning: ')[-1]}")


def write_data(now: datetime) -> pd.DataFrame:
    """Write the source tables and return labelled training rows."""
    rng = np.random.default_rng(0)
    cards = np.arange(1, 201)
    spend = rng.gamma(2, 150, len(cards)).round(2)
    chargebacks = rng.poisson(0.7, len(cards))
    Path("data").mkdir()
    common = {"card_id": cards, "event_timestamp": now - timedelta(days=2)}
    pd.DataFrame(
        {
            **common,
            "spend_7d": spend,
            "transactions_7d": rng.poisson(8, len(cards)),
        }
    ).to_parquet("data/card_activity.parquet")
    pd.DataFrame({**common, "chargebacks_90d": chargebacks}).to_parquet(
        "data/card_risk.parquet"
    )
    is_fraud = (spend / 300 + chargebacks + rng.normal(0, 0.5, len(cards))) > 2
    return pd.DataFrame(
        {
            "card_id": cards,
            "event_timestamp": now - timedelta(days=1),
            "is_fraud": is_fraud.astype(int),
        }
    )


def push_model(store: FeatureStore, labels: pd.DataFrame, features: List[Any]) -> str:
    """What a data scientist does: train, log, register and promote."""
    # Never applied to Feast. It is saved inside the model instead.
    inputs = FeatureService(name="fraud", features=features)
    df = store.get_historical_features(entity_df=labels, features=inputs).to_df()
    columns = [f.name for p in inputs.feature_view_projections for f in p.features]
    model = LogisticRegression(max_iter=1000).fit(df[columns], df["is_fraud"])

    with store.mlflow.start_run() as run:
        store.mlflow.log_model(model, "model", features=inputs)
    model_uri = f"runs:/{run.info.run_id}/model"
    version = store.mlflow.register_model(model_uri, "fraud").version
    store.mlflow.client.set_registered_model_alias("fraud", "production", version)
    print(f"pushed fraud v{version}, trained on {', '.join(columns)}")
    return str(version)


class Client:
    """Calls the feature server as one user or application."""

    def __init__(self, url: str, name: str, token: str):
        self.url, self.name = url, name
        self.headers = {"Authorization": f"Bearer {token}"}

    def fetch(self, **request: Any) -> requests.Response:
        return requests.post(
            f"{self.url}/get-online-features",
            json={"entities": {"card_id": [7]}, **request},
            headers=self.headers,
            timeout=30,
        )

    def features(self, **request: Any) -> Dict[str, Any]:
        response = self.fetch(**request)
        response.raise_for_status()
        body = response.json()
        values = [result["values"][0] for result in body["results"]]
        row = dict(zip(body["metadata"]["feature_names"], values))
        row.pop("card_id")
        return row

    def show(self, expected_status: int, **request: Any) -> None:
        response = self.fetch(**request)
        what = ", ".join(f"{key}={value}" for key, value in request.items())
        result = "allowed" if response.status_code == 200 else "denied"
        print(f"{self.name:15} {what:43} {response.status_code} {result}")
        assert response.status_code == expected_status, response.text


def predict(store: FeatureStore, app: Client, version: str) -> Dict[str, Any]:
    """An application server that has one model version loaded."""
    row = app.features(feature_service="fraud", model_version=version)
    model = store.mlflow.mlflow.sklearn.load_model(f"models:/fraud/{version}")
    score = model.predict_proba(pd.DataFrame([row])[model.feature_names_in_])[0, 1]
    print(f"server running v{version}: {row} -> fraud score {score:.2f}")
    return row


def wait_for_default(app: Client, expected: set) -> None:
    """Wait until the server has picked the synced registry up."""
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        response = app.fetch(feature_service="fraud")
        if response.ok:
            names = set(response.json()["metadata"]["feature_names"]) - {"card_id"}
            if names == expected:
                print(f"default version now returns {', '.join(sorted(names))}")
                return
        time.sleep(0.5)
    sys.exit(f"The server never returned {expected}")


def start_server() -> tuple:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    log = open("server.log", "w")
    process = subprocess.Popen(
        [sys.executable, "-m", "feast.cli.cli", "serve", "-p", str(port)],
        stdout=log,
        stderr=log,
    )
    url = f"http://127.0.0.1:{port}"
    for _ in range(120):
        try:
            if requests.get(f"{url}/health", timeout=2).ok:
                print(f"$ feast serve -p {port}")
                return process, url
        except requests.ConnectionError:
            pass
        if process.poll() is not None:
            break
        time.sleep(0.5)
    process.kill()
    sys.exit("Feature server did not start:\n" + Path("server.log").read_text())


def main() -> None:
    workdir = Path(tempfile.mkdtemp(prefix="feast-model-demo-"))
    shutil.copytree(HERE / "feature_repo", workdir, dirs_exist_ok=True)
    os.chdir(workdir)
    idp = IdentityProvider()
    os.environ["DEMO_IDP_URL"] = idp.url
    os.environ["DEMO_MLFLOW_URI"] = f"sqlite:///{workdir}/mlflow.db"
    server: Optional[subprocess.Popen] = None

    try:
        now = datetime.now(tz=timezone.utc)
        labels = write_data(now)

        step("1. Platform team applies a pointer to a model that does not exist yet")
        feast("apply")
        feast("materialize-incremental", now.strftime("%Y-%m-%dT%H:%M:%S"))
        store = FeatureStore(".")
        activity = store.get_feature_view("card_activity")
        risk = store.get_feature_view("card_risk")

        step("2. Data scientist pushes v1, with no Feast registration")
        v1 = push_model(store, labels, [activity[["spend_7d", "transactions_7d"]]])
        feast("feature-services", "sync")

        step("3. The application serves v1")
        server, url = start_server()
        app = Client(url, "fraud-app", idp.token("fraud-app", "fraud-app"))
        predict(store, app, v1)

        step("4. Data scientist pushes v2, which reads a view v1 did not use")
        v2 = push_model(store, labels, [activity[["spend_7d"]], risk])
        feast("feature-services", "sync")
        wait_for_default(app, {"spend_7d", "chargebacks_90d"})

        step("5. During the rollout both versions get their own features")
        assert set(predict(store, app, v1)) == {"spend_7d", "transactions_7d"}
        assert set(predict(store, app, v2)) == {"spend_7d", "chargebacks_90d"}

        step("6. Who can read what (no permission changed since step 1)")
        scientist = Client(url, "data-scientist", idp.token("dana", "data-scientist"))
        intern = Client(url, "intern", idp.token("ira"))
        direct = ["card_risk:chargebacks_90d"]
        app.show(200, feature_service="fraud")
        app.show(403, features=direct)
        scientist.show(403, feature_service="fraud")
        scientist.show(200, features=direct)
        intern.show(403, feature_service="fraud")

        step("7. MLflow goes down; serving and `feast apply` keep working")
        os.rename("mlflow.db", "mlflow.db.offline")
        app.show(200, feature_service="fraud", model_version=v1)
        feast("apply")
        for leftover in Path(".").glob("mlflow.db"):
            leftover.unlink()  # SQLite creates an empty file when it is missing.
        os.rename("mlflow.db.offline", "mlflow.db")
        app.show(200, feature_service="fraud", model_version=v2)

        step("8. Rolling the model back rolls its features back")
        store.mlflow.client.set_registered_model_alias("fraud", "production", v1)
        feast("feature-services", "sync")
        wait_for_default(app, {"spend_7d", "transactions_7d"})
        print("\nDone.")
    finally:
        if server:
            server.terminate()
            server.wait(timeout=30)
        idp.close()
        os.chdir(HERE)
        shutil.rmtree(workdir)


if __name__ == "__main__":
    main()
