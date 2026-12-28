"""The overwrite guard of DaskRetrievalJob.persist must check the destination it writes."""

from pathlib import Path

import dask.dataframe as dd
import pandas as pd
import pyarrow.parquet as pq
import pytest
from pyarrow.fs import LocalFileSystem, SubTreeFileSystem

from feast.errors import SavedDatasetLocationAlreadyExists
from feast.infra.offline_stores.dask import DaskRetrievalJob
from feast.infra.offline_stores.file_source import FileSource, SavedDatasetFileStorage


def _retrieval_job(repo_path: Path, value: int) -> DaskRetrievalJob:
    return DaskRetrievalJob(
        evaluation_function=lambda: dd.from_pandas(
            pd.DataFrame({"value": [value]}), npartitions=1
        ),
        full_feature_names=False,
        repo_path=str(repo_path),
    )


@pytest.fixture
def repo_path(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A feature repo that is not the current working directory."""
    repo = tmp_path / "repo"
    elsewhere = tmp_path / "elsewhere"
    (repo / "data").mkdir(parents=True)
    elsewhere.mkdir()
    monkeypatch.chdir(elsewhere)
    return repo


def test_persist_does_not_overwrite_relative_path_from_another_directory(
    repo_path: Path,
) -> None:
    storage = SavedDatasetFileStorage(path="data/saved.parquet")
    _retrieval_job(repo_path, 1).persist(storage)

    with pytest.raises(SavedDatasetLocationAlreadyExists):
        _retrieval_job(repo_path, 2).persist(storage)

    saved = pq.read_table(repo_path / "data" / "saved.parquet")
    assert saved["value"].to_pylist() == [1]


def test_persist_overwrites_when_allowed(repo_path: Path) -> None:
    storage = SavedDatasetFileStorage(path="data/saved.parquet")
    _retrieval_job(repo_path, 1).persist(storage)

    _retrieval_job(repo_path, 2).persist(storage, allow_overwrite=True)

    saved = pq.read_table(repo_path / "data" / "saved.parquet")
    assert saved["value"].to_pylist() == [2]


def test_persist_does_not_overwrite_existing_remote_destination(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Stand in for S3 with a local directory behind a PyArrow filesystem.
    bucket = SubTreeFileSystem(str(tmp_path), LocalFileSystem())
    monkeypatch.setattr(
        FileSource,
        "create_filesystem_and_path",
        staticmethod(lambda path, s3_endpoint_override: (bucket, "saved.parquet")),
    )
    storage = SavedDatasetFileStorage(path="s3://bucket/saved.parquet")
    _retrieval_job(tmp_path, 1).persist(storage)

    with pytest.raises(SavedDatasetLocationAlreadyExists):
        _retrieval_job(tmp_path, 2).persist(storage)

    saved = pq.read_table(tmp_path / "saved.parquet")
    assert saved["value"].to_pylist() == [1]
