from concurrent.futures import ThreadPoolExecutor, TimeoutError
from multiprocessing import get_context
from multiprocessing.synchronize import Event as ProcessEvent
from pathlib import Path
from threading import Event

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from feast.infra.offline_stores.contrib.chronon_offline_store import chronon
from feast.repo_config import RepoConfig


def _upsert(path: Path, key: int) -> None:
    chronon._chronon_parquet_upsert(str(path), ["id"], ["id"], [{"id": key}])


def test_interrupted_write_preserves_metrics_for_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "metrics.parquet"
    _upsert(path, 1)
    original = path.read_bytes()

    def fail_during_write(table: pa.Table, where: str) -> None:
        Path(where).write_bytes(b"partial parquet")
        raise OSError("interrupted write")

    with monkeypatch.context() as patch:
        patch.setattr(pq, "write_table", fail_during_write)
        with pytest.raises(OSError, match="interrupted write"):
            _upsert(path, 2)

    assert path.read_bytes() == original
    _upsert(path, 2)
    _upsert(path, 2)
    assert pq.read_table(path)["id"].to_pylist() == [1, 2]


def test_initialization_cannot_overwrite_first_metric_write(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = RepoConfig(
        project="test", registry="registry.db", offline_store={"type": "chronon"}
    )
    config.repo_path = tmp_path
    store = chronon.ChrononOfflineStore
    path = Path(
        chronon._chronon_monitoring_path(
            config, chronon.MONITORING_PARQUET_FILES["feature"]
        )
    )
    initializing, release_init, writer_started = Event(), Event(), Event()
    write_table = pq.write_table

    def pause_initialization(table: pa.Table, where: str, **kwargs) -> None:
        if table.num_rows == 0 and Path(where).name == path.name:
            initializing.set()
            assert release_init.wait(timeout=10)
        write_table(table, where, **kwargs)

    def save() -> None:
        writer_started.set()
        store.save_monitoring_metrics(
            config, "feature", [{"project_id": "test", "feature_name": "value"}]
        )

    monkeypatch.setattr(pq, "write_table", pause_initialization)
    with ThreadPoolExecutor(max_workers=2) as pool:
        init = pool.submit(store.ensure_monitoring_tables, config)
        try:
            assert initializing.wait(timeout=10)
            writer = pool.submit(save)
            assert writer_started.wait(timeout=10)
            with pytest.raises(TimeoutError):
                writer.result(timeout=0.5)
        finally:
            release_init.set()
        init.result(timeout=10)
        writer.result(timeout=10)

    assert pq.read_table(path)["feature_name"].to_pylist() == ["value"]


def test_upsert_does_not_overwrite_unreadable_metrics(tmp_path: Path) -> None:
    path = tmp_path / "metrics.parquet"
    original = b"invalid parquet"
    path.write_bytes(original)

    with pytest.raises(pa.ArrowInvalid):
        _upsert(path, 2)

    assert path.read_bytes() == original


def test_baseline_clear_waits_for_overlapping_upsert(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = RepoConfig(
        project="test", registry="registry.db", offline_store={"type": "chronon"}
    )
    config.repo_path = tmp_path
    path = Path(
        chronon._chronon_monitoring_path(
            config, chronon.MONITORING_PARQUET_FILES["feature"]
        )
    )
    columns = ["project_id", "id", "is_baseline"]

    def upsert(key: int, is_baseline: bool) -> None:
        chronon._chronon_parquet_upsert(
            str(path),
            columns,
            ["id"],
            [{"id": key, "project_id": "test", "is_baseline": is_baseline}],
        )

    upsert(1, True)
    first_write = Event()
    release_first = Event()
    second_started = Event()
    write_table = pq.write_table

    def pause_first_write(table: pa.Table, where: str) -> None:
        if not first_write.is_set():
            first_write.set()
            assert release_first.wait(timeout=10)
        write_table(table, where)

    def second_update() -> None:
        second_started.set()
        chronon.ChrononOfflineStore.clear_monitoring_baseline(config, "test")

    monkeypatch.setattr(pq, "write_table", pause_first_write)
    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(upsert, 2, True)
        try:
            assert first_write.wait(timeout=10)
            second = pool.submit(second_update)
            assert second_started.wait(timeout=10)
            with pytest.raises(TimeoutError):
                second.result(timeout=0.5)
        finally:
            release_first.set()
        first.result(timeout=10)
        second.result(timeout=10)

    rows = pq.read_table(path).to_pylist()
    assert {row["id"]: row["is_baseline"] for row in rows} == {1: False, 2: False}


def _upsert_from_process(path: Path, started: ProcessEvent) -> None:
    started.set()
    _upsert(path, 3)


def test_overlapping_processes_preserve_metrics(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "metrics.parquet"
    _upsert(path, 1)
    first_write, release_first = Event(), Event()
    write_table = pq.write_table

    def pause_write(table: pa.Table, where: str) -> None:
        first_write.set()
        assert release_first.wait(timeout=30)
        write_table(table, where)

    monkeypatch.setattr(pq, "write_table", pause_write)
    ctx = get_context("spawn")
    second_started = ctx.Event()
    second = ctx.Process(target=_upsert_from_process, args=(path, second_started))
    with ThreadPoolExecutor(max_workers=1) as pool:
        first = pool.submit(_upsert, path, 2)
        try:
            assert first_write.wait(timeout=10)
            second.start()
            assert second_started.wait(timeout=15)
            second.join(timeout=0.5)
            assert second.is_alive(), "the second writer did not wait for the first"
            assert pq.read_table(path)["id"].to_pylist() == [1]
            release_first.set()
            first.result(timeout=10)
            second.join(timeout=10)
            assert second.exitcode == 0
        finally:
            release_first.set()
            if second.pid is not None and second.is_alive():
                second.terminate()
                second.join(timeout=5)
            second.close()

    assert pq.read_table(path)["id"].to_pylist() == [1, 2, 3]
