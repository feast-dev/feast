"""Delta tables on S3 when no ``s3_endpoint_override`` is configured.

That is the normal setup on AWS. An empty or ``None`` endpoint must not reach
``deltalake``, which would use it as the S3 URL instead of the default one.
"""

import socket
import subprocess
import sys
import time
from datetime import datetime, timezone

import ibis
import pandas as pd
import pyarrow as pa
import pytest

from feast import Entity, FeatureView, Field
from feast.data_format import DeltaFormat
from feast.infra.offline_stores.duckdb import (
    DuckDBOfflineStore,
    DuckDBOfflineStoreConfig,
    _write_data_source,
)
from feast.infra.offline_stores.file_source import FileSource, SavedDatasetFileStorage
from feast.infra.offline_stores.ibis import IbisRetrievalJob
from feast.repo_config import RepoConfig
from feast.types import Float64

deltalake = pytest.importorskip("deltalake")
pytest.importorskip("moto.server")

EVENT_TS = datetime(2026, 1, 1, tzinfo=timezone.utc)
BUCKET = "feast-delta"


@pytest.fixture(scope="module")
def s3_url():
    # A separate process, because delta-rs can hold the GIL while it waits for S3.
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    server = subprocess.Popen(
        [sys.executable, "-m", "moto.server", "-H", "127.0.0.1", "-p", str(port)],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        for _ in range(300):
            assert server.poll() is None, "the moto server exited"
            with socket.socket() as sock:
                if sock.connect_ex(("127.0.0.1", port)) == 0:
                    break
            time.sleep(0.1)
        else:
            pytest.fail("the moto server did not start")
        yield f"http://127.0.0.1:{port}"
    finally:
        server.terminate()
        server.wait()


@pytest.fixture
def bucket(s3_url, monkeypatch):
    """An S3 bucket that clients find through the environment, as on AWS."""
    import boto3

    for name, value in {
        "AWS_ACCESS_KEY_ID": "test",
        "AWS_SECRET_ACCESS_KEY": "test",  # pragma: allowlist secret
        "AWS_REGION": "us-east-1",
        "AWS_DEFAULT_REGION": "us-east-1",
        "AWS_ENDPOINT_URL": s3_url,
        "AWS_ALLOW_HTTP": "true",
        "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
    }.items():
        monkeypatch.setenv(name, value)
    s3 = boto3.resource("s3", endpoint_url=s3_url)
    s3.create_bucket(Bucket=BUCKET)
    yield f"s3://{BUCKET}"
    s3.Bucket(BUCKET).objects.delete()


def _stats(driver_id: int, conv_rate: float) -> pa.Table:
    return pa.table(
        {
            "driver_id": [driver_id],
            "conv_rate": [conv_rate],
            "event_timestamp": pa.array([EVENT_TS], pa.timestamp("us", "UTC")),
        }
    )


def _config(tmp_path) -> RepoConfig:
    return RepoConfig(
        project="delta_s3",
        registry=str(tmp_path / "registry.db"),
        provider="local",
        offline_store=DuckDBOfflineStoreConfig(),
        entity_key_serialization_version=3,
        repo_path=tmp_path,
    )


def _source(path: str) -> FileSource:
    return FileSource(
        path=path, file_format=DeltaFormat(), timestamp_field="event_timestamp"
    )


def _retrieval_job(tmp_path, conv_rate: float, staging_location=None):
    return IbisRetrievalJob(
        table=ibis.memtable(pd.DataFrame({"conv_rate": [conv_rate]})),
        on_demand_feature_views=[],
        full_feature_names=False,
        metadata=None,
        data_source_writer=_write_data_source,
        staging_location=staging_location,
        staging_location_endpoint_override=None,
        repo_path=str(tmp_path),
    )


def test_infer_schema(bucket, tmp_path):
    path = f"{bucket}/stats"
    deltalake.write_deltalake(path, _stats(1, 0.5))

    columns = _source(path).get_table_column_names_and_types(_config(tmp_path))

    assert [name for name, _ in columns] == [
        "driver_id",
        "conv_rate",
        "event_timestamp",
    ]


def test_offline_write_batch_appends(bucket, tmp_path):
    path = f"{bucket}/stats"
    deltalake.write_deltalake(path, _stats(1, 0.5))
    feature_view = FeatureView(
        name="stats",
        entities=[Entity(name="driver", join_keys=["driver_id"])],
        schema=[Field(name="conv_rate", dtype=Float64)],
        source=_source(path),
    )

    DuckDBOfflineStore.offline_write_batch(
        _config(tmp_path), feature_view, _stats(2, 0.9), None
    )

    df = deltalake.DeltaTable(path).to_pandas().sort_values("driver_id")
    assert df["conv_rate"].tolist() == [0.5, 0.9]


def test_persist_and_overwrite(bucket, tmp_path):
    path = f"{bucket}/saved"
    storage = SavedDatasetFileStorage(path=path, file_format=DeltaFormat())

    _retrieval_job(tmp_path, 0.5).persist(storage)
    assert deltalake.DeltaTable(path).to_pandas()["conv_rate"].tolist() == [0.5]

    with pytest.raises(deltalake.exceptions.DeltaError, match="already exists"):
        _retrieval_job(tmp_path, 0.9).persist(storage)

    _retrieval_job(tmp_path, 0.9).persist(storage, allow_overwrite=True)
    assert deltalake.DeltaTable(path).to_pandas()["conv_rate"].tolist() == [0.9]


def test_to_remote_storage(bucket, tmp_path):
    job = _retrieval_job(tmp_path, 0.5, staging_location=f"{bucket}/staging")

    files = job.to_remote_storage()

    assert len(files) == 1
    assert files[0].startswith(f"{bucket}/staging/")
