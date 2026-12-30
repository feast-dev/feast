"""An append to a Parquet file source must not lose rows or damage the file."""

import os
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyarrow.fs import FileSystem, LocalFileSystem

from feast import Entity, FeatureView, Field, FileSource, RepoConfig, ValueType
from feast.infra.offline_stores.dask import (
    DaskOfflineStore,
    DaskOfflineStoreConfig,
    _append_locks,
    _write_parquet,
)
from feast.types import Int64


def _table(driver_id: int) -> pa.Table:
    event_timestamp = datetime(2026, 1, 1, tzinfo=timezone.utc)
    return pa.table({"driver_id": [driver_id], "event_timestamp": [event_timestamp]})


def _append(path: Path, driver_id: int) -> None:
    config = RepoConfig(
        project="test_project",
        registry="test_registry",
        provider="local",
        offline_store=DaskOfflineStoreConfig(type="dask"),
    )
    feature_view = FeatureView(
        name="driver_stats",
        entities=[Entity(name="driver_id", value_type=ValueType.INT64)],
        schema=[Field(name="driver_id", dtype=Int64)],
        source=FileSource(path=str(path), timestamp_field="event_timestamp"),
    )
    DaskOfflineStore.offline_write_batch(config, feature_view, _table(driver_id), None)


def _driver_ids(path: Path) -> list[int]:
    return sorted(pq.read_table(path)["driver_id"].to_pylist())


@pytest.fixture
def path(tmp_path: Path) -> Path:
    path = tmp_path / "data.parquet"
    pq.write_table(_table(0), path)
    return path


def test_concurrent_appends_keep_every_row(path: Path) -> None:
    link = path.with_name("link.parquet")
    link.symlink_to(path)

    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(_append, [path, link] * 50, range(1, 101)))

    assert _driver_ids(path) == list(range(101))


def test_append_does_not_wait_for_another_file(path: Path) -> None:
    other = path.with_name("other.parquet")
    pq.write_table(_table(0), other)
    _append(other, 1)

    with _append_locks[str(other.resolve())], ThreadPoolExecutor(max_workers=1) as pool:
        pool.submit(_append, path, 1).result(timeout=30)

    assert _driver_ids(path) == [0, 1]


def test_failed_append_keeps_the_file(
    path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def write_half(table: pa.Table, where: str, **kwargs) -> None:
        Path(where).write_bytes(b"PAR1")
        raise OSError("No space left on device")

    monkeypatch.setattr(pq, "write_table", write_half)
    with pytest.raises(OSError, match="No space left"):
        _append(path, 1)

    assert _driver_ids(path) == [0]
    assert list(path.parent.iterdir()) == [path]


def test_append_keeps_symlink_and_permissions(path: Path) -> None:
    target = path.rename(path.with_name("target.parquet"))
    target.chmod(0o640)
    path.symlink_to(target)

    _append(path, 1)

    assert path.is_symlink()
    assert target.stat().st_mode & 0o777 == 0o640
    assert _driver_ids(target) == [0, 1]


@pytest.mark.skipif(os.name != "posix", reason="needs POSIX groups")
def test_append_keeps_the_group(path: Path) -> None:
    other_groups = set(os.getgroups()) - {path.stat().st_gid}
    if not other_groups:
        pytest.skip("needs a user in two groups")
    group = min(other_groups)
    os.chown(path, -1, group)

    _append(path, 1)

    assert path.stat().st_gid == group
    assert _driver_ids(path) == [0, 1]


@pytest.mark.skipif(os.name != "posix", reason="needs POSIX groups")
def test_append_works_when_the_group_cannot_be_kept(
    path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    chown = MagicMock(side_effect=PermissionError("Operation not permitted"))
    monkeypatch.setattr(os, "chown", chown)

    _append(path, 1)

    assert chown.called
    assert _driver_ids(path) == [0, 1]


@pytest.mark.parametrize(
    "path, filesystem",
    [("gs://bucket/data.parquet", None), ("bucket/data.parquet", LocalFileSystem())],
)
def test_remote_file_is_written_directly(
    path: str, filesystem: FileSystem | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    write_table = MagicMock()
    monkeypatch.setattr(pq, "write_table", write_table)
    table = _table(1)

    _write_parquet(table, path, filesystem)

    write_table.assert_called_once_with(table, path, filesystem=filesystem)
