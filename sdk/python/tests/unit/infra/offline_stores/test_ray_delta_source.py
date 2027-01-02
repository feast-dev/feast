"""Delta Lake reads in the Ray offline store.

A ``FileSource`` that declares ``file_format=DeltaFormat()`` is read through the
table's current snapshot (``ray.data.read_delta``). Reading the table directory
as Parquet returned the data files that an overwrite removed from the
transaction log but left on disk, so historical retrieval and materialization
pulls returned stale rows next to the current ones.
"""

from __future__ import annotations

import os
import runpy
import sys
from datetime import timedelta
from pathlib import Path
from typing import Any, Callable, Iterator
from unittest.mock import MagicMock, patch

import pytest

from feast import FileSource
from feast.data_format import DeltaFormat, FileFormat, ParquetFormat
from feast.infra.offline_stores.file_source import SavedDatasetFileStorage
from tests.utils.ray_delta import (
    BASE_TS,
    delta_repo_config,
    delta_source,
    ray_store,
    stats_table,
)

ray = pytest.importorskip("ray", minversion="2.58.0")
pytest.importorskip("deltalake")

from deltalake import DeltaTable, write_deltalake  # noqa: E402
from deltalake.exceptions import TableNotFoundError  # noqa: E402


@pytest.fixture
def mock_wrapper() -> Iterator[MagicMock]:
    """Replaces the Ray wrapper so routing can be checked without a cluster."""
    from feast.infra.offline_stores.contrib.ray_offline_store import (
        ray as ray_store_module,
    )

    wrapper = MagicMock(name="ray_wrapper")
    with patch.object(ray_store_module, "get_ray_wrapper", return_value=wrapper):
        yield wrapper


# ---------------------------------------------------------------------------
# Routing (no Ray cluster needed)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("ray_version", "delta_installed", "reader_exists", "delta_enabled"),
    [
        ("2.58.0", True, True, True),
        ("2.47.1", True, True, False),
        ("2.58.0", False, True, False),
        ("2.58.0", True, False, False),
    ],
)
def test_ray_universal_config_preserves_parquet_without_delta_support(
    monkeypatch: pytest.MonkeyPatch,
    ray_version: str,
    delta_installed: bool,
    reader_exists: bool,
    delta_enabled: bool,
) -> None:
    monkeypatch.setattr(ray, "__version__", ray_version)
    if not reader_exists:
        monkeypatch.delattr(ray.data, "read_delta")
    if not delta_installed:
        monkeypatch.setitem(sys.modules, "deltalake", None)
    configuration = (
        Path(__file__).resolve().parents[3]
        / "universal/feature_repos/ray_repo_configuration.py"
    )
    creators = runpy.run_path(str(configuration))["AVAILABLE_OFFLINE_STORES"]
    expected = ["RayDataSourceCreator"]
    if delta_enabled:
        expected.append("RayDeltaDataSourceCreator")
    assert [creator.__name__ for _, creator in creators] == expected


def test_delta_source_is_read_through_the_snapshot_reader(
    mock_wrapper: MagicMock, tmp_path: Path
) -> None:
    config = delta_repo_config(tmp_path)
    source = delta_source(tmp_path / "stats")

    ray_store()._resolve_source_dataset(source, config, columns=["driver_id", "value"])

    mock_wrapper.read_delta.assert_called_once_with(
        str(tmp_path / "stats"),
        storage_options=None,
        columns=["driver_id", "value"],
    )
    mock_wrapper.read_parquet.assert_not_called()


@pytest.mark.parametrize("file_format", [None, ParquetFormat()])
def test_parquet_source_keeps_the_parquet_reader(
    mock_wrapper: MagicMock, tmp_path: Path, file_format: FileFormat | None
) -> None:
    config = delta_repo_config(tmp_path)
    source = FileSource(
        name="driver_parquet",
        path="stats.parquet",
        file_format=file_format,
        timestamp_field="event_timestamp",
    )

    ray_store()._resolve_source_dataset(source, config, columns=["driver_id"])

    mock_wrapper.read_parquet.assert_called_once_with(
        str(tmp_path / "stats.parquet"), columns=["driver_id"]
    )
    mock_wrapper.read_delta.assert_not_called()


def test_delta_source_without_a_transaction_log_explains_the_directory(
    tmp_path: Path,
) -> None:
    config = delta_repo_config(tmp_path)
    source = delta_source(tmp_path / "not_a_delta_table")

    with pytest.raises(
        TableNotFoundError, match="no Delta transaction log.*ParquetFormat"
    ):
        ray_store()._resolve_source_dataset(source, config)


@pytest.mark.parametrize("scheme", ["http", "https"])
def test_delta_source_passes_the_s3_endpoint_to_the_snapshot_reader(
    mock_wrapper: MagicMock,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    scheme: str,
) -> None:
    config = delta_repo_config(tmp_path)
    endpoint = f"{scheme}://localhost:9000"
    source = FileSource(
        name="driver_delta",
        path="s3://bucket/stats",
        timestamp_field="event_timestamp",
        file_format=DeltaFormat(),
        s3_endpoint_override=endpoint,
    )
    credentials = {
        "AWS_ACCESS_KEY_ID": "test-key",
        "AWS_SECRET_ACCESS_KEY": "test-secret",  # pragma: allowlist secret
        "AWS_SESSION_TOKEN": "",
        "AWS_DEFAULT_REGION": "us-east-1",
    }
    monkeypatch.setattr(source, "resolve_credentials", lambda: credentials)

    ray_store()._resolve_source_dataset(source, config)

    expected_options = {key: value for key, value in credentials.items() if value}
    expected_options["AWS_ENDPOINT_URL"] = endpoint
    if scheme == "http":
        expected_options["AWS_ALLOW_HTTP"] = "true"
    mock_wrapper.read_delta.assert_called_once_with(
        "s3://bucket/stats", storage_options=expected_options, columns=None
    )
    mock_wrapper.read_parquet.assert_not_called()


@pytest.mark.parametrize("reader_exists", [False, True])
def test_unsupported_ray_delta_reader_names_the_required_version(
    mock_wrapper: MagicMock,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    reader_exists: bool,
) -> None:
    config = delta_repo_config(tmp_path)
    source = delta_source(tmp_path / "stats")
    if reader_exists:
        monkeypatch.setattr(ray, "__version__", "2.48.0")
    else:
        monkeypatch.delattr(ray.data, "read_delta")

    with pytest.raises(NotImplementedError, match="ray>=2.58.0"):
        ray_store()._resolve_source_dataset(source, config)

    mock_wrapper.read_delta.assert_not_called()
    mock_wrapper.read_parquet.assert_not_called()


def test_filtered_dataset_reads_delta_sources_through_the_snapshot_reader(
    mock_wrapper: MagicMock, tmp_path: Path
) -> None:
    dataset = MagicMock(name="dataset")
    dataset.schema.return_value.names = ["driver_id", "value", "event_timestamp"]
    dataset.filter.return_value = dataset
    mock_wrapper.read_delta.return_value = dataset
    source = delta_source(tmp_path / "stats")

    result = ray_store()._create_filtered_dataset(
        str(tmp_path / "stats"),
        "event_timestamp",
        start_date=BASE_TS,
        end_date=BASE_TS + timedelta(days=1),
        columns=["driver_id", "value", "event_timestamp"],
        file_source=source,
    )

    assert result is dataset
    mock_wrapper.read_delta.assert_called_once_with(
        str(tmp_path / "stats"),
        storage_options=None,
        columns=["driver_id", "value", "event_timestamp"],
    )
    mock_wrapper.read_parquet.assert_not_called()
    predicate = dataset.filter.call_args.args[0]
    assert predicate({"event_timestamp": BASE_TS.replace(tzinfo=None)})
    assert predicate({"event_timestamp": BASE_TS + timedelta(days=1)})
    assert not predicate({"event_timestamp": BASE_TS - timedelta(microseconds=1)})
    assert not predicate(
        {"event_timestamp": BASE_TS + timedelta(days=1, microseconds=1)}
    )
    assert not predicate({"event_timestamp": None})


def test_filtered_dataset_without_a_file_source_keeps_the_parquet_reader(
    mock_wrapper: MagicMock, tmp_path: Path
) -> None:
    dataset = MagicMock(name="dataset")
    dataset.schema.return_value.names = ["event_timestamp"]
    dataset.filter.return_value = dataset
    mock_wrapper.read_parquet.return_value = dataset

    result = ray_store()._create_filtered_dataset(
        str(tmp_path / "stats"), "event_timestamp"
    )

    assert result is dataset
    mock_wrapper.read_parquet.assert_called_once_with(
        str(tmp_path / "stats"), columns=None
    )


def test_writing_a_delta_source_is_rejected_before_touching_ray(tmp_path: Path) -> None:
    from feast.infra.offline_stores.contrib.ray_offline_store import (
        ray as ray_store_module,
    )

    config = delta_repo_config(tmp_path)
    feature_view = MagicMock(name="feature_view")
    feature_view.batch_source = delta_source(tmp_path / "stats")

    with patch.object(
        ray_store_module.RayOfflineStore, "_ensure_ray_initialized"
    ) as init:
        with pytest.raises(NotImplementedError, match="transaction log"):
            ray_store().offline_write_batch(
                config, feature_view, stats_table([1, 2], [0, 1])
            )

    init.assert_not_called()


def test_persisting_a_delta_saved_dataset_is_rejected(
    mock_wrapper: MagicMock, tmp_path: Path
) -> None:
    from feast.infra.offline_stores.contrib.ray_offline_store.ray import (
        RayRetrievalJob,
    )

    storage = SavedDatasetFileStorage(
        path=str(tmp_path / "saved"),
        file_format=DeltaFormat(),
    )
    job = RayRetrievalJob(lambda: MagicMock(name="dataset"))

    with pytest.raises(NotImplementedError, match="DeltaFormat"):
        job.persist(storage)

    assert not (tmp_path / "saved").exists()


def test_standard_wrapper_read_delta_forwards_to_ray_data() -> None:
    from feast.infra.ray_initializer import StandardRayWrapper

    sentinel = object()
    with patch.object(ray.data, "read_delta", return_value=sentinel) as read_delta:
        result = StandardRayWrapper().read_delta(
            "/tmp/stats", storage_options=None, columns=["value"]
        )

    assert result is sentinel
    read_delta.assert_called_once_with(
        "/tmp/stats", storage_options=None, columns=["value"]
    )


@pytest.mark.parametrize("options", [{}, {"num_cpus": 1, "num_gpus": 1}])
def test_codeflare_wrapper_read_delta_reads_on_the_cluster(
    options: dict[str, int],
) -> None:
    from feast.infra import ray_initializer

    submitted_options: dict[str, Any] = {}

    class FakeRemoteFunction:
        def __init__(self, fn: Callable[..., Any]) -> None:
            self.fn = fn

        def options(self, **kwargs: Any) -> FakeRemoteFunction:
            submitted_options.update(kwargs)
            return self

        def remote(self, *args: Any) -> Any:
            return self.fn(*args)

    wrapper = ray_initializer.CodeFlareRayWrapper.__new__(
        ray_initializer.CodeFlareRayWrapper
    )
    wrapper.worker_task_options = options
    wrapper.num_gpus = 1
    sentinel = object()
    with (
        patch.object(
            ray_initializer.ray, "remote", side_effect=lambda fn: FakeRemoteFunction(fn)
        ),
        patch.object(
            ray_initializer.ray.data, "read_delta", return_value=sentinel
        ) as read_delta,
        patch.object(ray_initializer.ray, "get", return_value=None) as await_ready,
        patch("feast.infra.ray_shared_utils.RemoteDatasetProxy") as proxy,
    ):
        result = wrapper.read_delta("/tmp/stats", storage_options=None, columns=["v"])

    assert result is proxy.return_value
    proxy.assert_called_once_with(sentinel)
    await_ready.assert_called_once_with(None)
    assert submitted_options == {
        "num_returns": 2,
        **{k: v for k, v in options.items() if k != "num_gpus"},
    }
    read_delta.assert_called_once_with(
        "/tmp/stats", storage_options=None, columns=["v"]
    )


def test_overwritten_files_stay_on_disk_until_vacuumed(tmp_path: Path) -> None:
    """Precondition for the stale-row tests: Delta keeps removed files on disk."""
    table_path = tmp_path / "stats"
    write_deltalake(table_path, stats_table([10, 20], [0, 1]))
    write_deltalake(table_path, stats_table([11, 22], [10, 11]), mode="overwrite")

    on_disk = [name for name in os.listdir(table_path) if name.endswith(".parquet")]
    assert len(on_disk) == 2
    assert len(DeltaTable(table_path).file_uris()) == 1


def test_no_delta_dependency_is_needed_for_parquet(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setitem(sys.modules, "deltalake.exceptions", None)
    config = delta_repo_config(tmp_path)
    source = FileSource(
        path="data.parquet",
        file_format=ParquetFormat(),
        timestamp_field="event_timestamp",
    )
    store = ray_store()
    with patch.object(ray.data, "read_parquet") as read_parquet:
        assert (
            store._resolve_source_dataset(source, config) is read_parquet.return_value
        )
    with pytest.raises(ImportError, match=r"feast\[delta\]"):
        store._resolve_source_dataset(delta_source(tmp_path / "delta"), config)


def test_unsupported_file_format_does_not_fall_back_to_parquet(
    mock_wrapper: MagicMock,
    tmp_path: Path,
) -> None:
    class UnsupportedFormat(FileFormat):
        def to_proto(self) -> Any:
            raise NotImplementedError

    source = FileSource(
        path="data.parquet",
        file_format=UnsupportedFormat(),
        timestamp_field="event_timestamp",
    )
    with pytest.raises(NotImplementedError, match="only Parquet and Delta"):
        ray_store()._resolve_source_dataset(source, delta_repo_config(tmp_path))
    mock_wrapper.read_parquet.assert_not_called()
    mock_wrapper.read_delta.assert_not_called()
