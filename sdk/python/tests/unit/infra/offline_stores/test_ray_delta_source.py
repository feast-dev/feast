"""Delta Lake reads in the Ray offline store.

A ``FileSource`` that declares ``file_format=DeltaFormat()`` is read through the
table's current snapshot (``ray.data.read_delta``). Reading the table directory
as Parquet returned the data files that an overwrite removed from the
transaction log but left on disk, so historical retrieval and materialization
pulls returned stale rows next to the current ones.
"""

from __future__ import annotations

import json
import os
import platform
import runpy
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any, Callable, Iterator, List
from unittest.mock import MagicMock, patch

import pandas as pd
import pyarrow as pa
import pytest

from feast import Entity, FeatureView, Field, FileSource, ValueType
from feast.data_format import DeltaFormat, FileFormat, ParquetFormat
from feast.infra.offline_stores.file_source import SavedDatasetFileStorage
from feast.repo_config import RepoConfig
from feast.types import Int64, UnixTimestamp

ray = pytest.importorskip("ray", minversion="2.58.0")
pytest.importorskip("deltalake")

from deltalake import DeltaTable, write_deltalake  # noqa: E402
from deltalake.exceptions import TableNotFoundError  # noqa: E402

if TYPE_CHECKING:
    from feast.infra.offline_stores.contrib.ray_offline_store.ray import RayOfflineStore
    from feast.infra.offline_stores.offline_store import RetrievalJob

BASE_TS = datetime(2024, 1, 1, tzinfo=timezone.utc)


def _stats_table(values: List[int], hours: List[int]) -> pa.Table:
    """One row per driver (1, 2) with the given ``value`` and timestamps."""
    return pa.table(
        {
            "driver_id": pa.array([1, 2][: len(values)], type=pa.int64()),
            "value": pa.array(values, type=pa.int64()),
            "event_timestamp": pa.array(
                [BASE_TS + timedelta(hours=hour) for hour in hours],
                type=pa.timestamp("us", tz="UTC"),
            ),
        }
    )


def _delta_source(path: Path, name: str = "driver_delta") -> FileSource:
    return FileSource(
        name=name,
        path=str(path),
        timestamp_field="event_timestamp",
        file_format=DeltaFormat(),
    )


def _repo_config(tmp: Path) -> RepoConfig:
    config = RepoConfig(
        registry=str(tmp / "registry.db"),
        project="ray_delta",
        provider="local",
        offline_store={
            "type": "ray",
            "storage_path": str(tmp / "storage"),
            # Reserve capacity for the proxy, shuffle and scan tasks.
            "ray_conf": {"num_cpus": 3, "num_gpus": 0, "include_dashboard": False},
        },
    )

    config.repo_path = tmp
    return config


def _values(frame: pd.DataFrame) -> List[int]:
    return frame.sort_values("driver_id")["value"].tolist()


def _store() -> RayOfflineStore:
    from feast.infra.offline_stores.contrib.ray_offline_store.ray import (
        RayOfflineStore,
    )

    return RayOfflineStore()


def _pull_method(store: RayOfflineStore, latest: bool) -> Callable[..., RetrievalJob]:
    if latest:
        return store.pull_latest_from_table_or_query
    return store.pull_all_from_table_or_query


@pytest.fixture(scope="module")
def live_store(
    tmp_path_factory: pytest.TempPathFactory,
) -> Iterator[tuple[RayOfflineStore, RepoConfig, Path]]:
    """A Ray offline store initialized through the production local-mode path."""
    # Same gate as the CLI tests: a local Ray node does not come up on the
    # macOS CI runners, which run this suite with eight parallel workers.
    if platform.system() == "Darwin" and os.environ.get("CI") == "true":
        pytest.skip("Skip live Ray tests on macOS CI (Ray node startup times out)")
    from feast.infra.offline_stores.contrib.ray_offline_store.ray import (
        RayOfflineStore,
    )
    from feast.infra.ray_initializer import shutdown_ray

    tmp = tmp_path_factory.mktemp("ray_delta_live")
    config = _repo_config(tmp)
    store = RayOfflineStore()
    store._init_ray(config)
    try:
        yield store, config, tmp
    finally:
        shutdown_ray()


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
    config = _repo_config(tmp_path)
    source = _delta_source(tmp_path / "stats")

    _store()._resolve_source_dataset(source, config, columns=["driver_id", "value"])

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
    config = _repo_config(tmp_path)
    source = FileSource(
        name="driver_parquet",
        path="stats.parquet",
        file_format=file_format,
        timestamp_field="event_timestamp",
    )

    _store()._resolve_source_dataset(source, config, columns=["driver_id"])

    mock_wrapper.read_parquet.assert_called_once_with(
        str(tmp_path / "stats.parquet"), columns=["driver_id"]
    )
    mock_wrapper.read_delta.assert_not_called()


def test_delta_source_without_a_transaction_log_explains_the_directory(
    tmp_path: Path,
) -> None:
    config = _repo_config(tmp_path)
    source = _delta_source(tmp_path / "not_a_delta_table")

    with pytest.raises(
        TableNotFoundError, match="no Delta transaction log.*ParquetFormat"
    ):
        _store()._resolve_source_dataset(source, config)


@pytest.mark.parametrize("scheme", ["http", "https"])
def test_delta_source_passes_the_s3_endpoint_to_the_snapshot_reader(
    mock_wrapper: MagicMock,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    scheme: str,
) -> None:
    config = _repo_config(tmp_path)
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

    _store()._resolve_source_dataset(source, config)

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
    config = _repo_config(tmp_path)
    source = _delta_source(tmp_path / "stats")
    if reader_exists:
        monkeypatch.setattr(ray, "__version__", "2.48.0")
    else:
        monkeypatch.delattr(ray.data, "read_delta")

    with pytest.raises(NotImplementedError, match="ray>=2.58.0"):
        _store()._resolve_source_dataset(source, config)

    mock_wrapper.read_delta.assert_not_called()
    mock_wrapper.read_parquet.assert_not_called()


def test_filtered_dataset_reads_delta_sources_through_the_snapshot_reader(
    mock_wrapper: MagicMock, tmp_path: Path
) -> None:
    dataset = MagicMock(name="dataset")
    dataset.schema.return_value.names = ["driver_id", "value", "event_timestamp"]
    dataset.filter.return_value = dataset
    mock_wrapper.read_delta.return_value = dataset
    source = _delta_source(tmp_path / "stats")

    result = _store()._create_filtered_dataset(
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

    result = _store()._create_filtered_dataset(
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

    config = _repo_config(tmp_path)
    feature_view = MagicMock(name="feature_view")
    feature_view.batch_source = _delta_source(tmp_path / "stats")

    with patch.object(
        ray_store_module.RayOfflineStore, "_ensure_ray_initialized"
    ) as init:
        with pytest.raises(NotImplementedError, match="transaction log"):
            _store().offline_write_batch(
                config, feature_view, _stats_table([1, 2], [0, 1])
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


# ---------------------------------------------------------------------------
# Current-snapshot reads against a live local Ray cluster
# ---------------------------------------------------------------------------


def test_overwritten_files_stay_on_disk_until_vacuumed(tmp_path: Path) -> None:
    """Precondition for the stale-row tests: Delta keeps removed files on disk."""
    table_path = tmp_path / "stats"
    write_deltalake(table_path, _stats_table([10, 20], [0, 1]))
    write_deltalake(table_path, _stats_table([11, 22], [10, 11]), mode="overwrite")

    on_disk = [name for name in os.listdir(table_path) if name.endswith(".parquet")]
    assert len(on_disk) == 2
    assert len(DeltaTable(table_path).file_uris()) == 1


def test_historical_source_read_returns_only_the_current_snapshot(
    live_store: tuple[RayOfflineStore, RepoConfig, Path],
) -> None:
    store, config, tmp = live_store
    table_path = tmp / "overwritten"
    write_deltalake(table_path, _stats_table([10, 20], [0, 1]))
    write_deltalake(table_path, _stats_table([11, 22], [10, 11]), mode="overwrite")
    source = _delta_source(table_path)

    frame = store._resolve_source_dataset(source, config).to_pandas()
    assert _values(frame) == [11, 22]

    projected = store._resolve_source_dataset(
        source, config, columns=["driver_id", "value"]
    ).to_pandas()
    assert list(projected.columns) == ["driver_id", "value"]
    assert _values(projected) == [11, 22]


def test_rows_removed_by_an_overwrite_do_not_come_back(
    live_store: tuple[RayOfflineStore, RepoConfig, Path],
) -> None:
    store, config, tmp = live_store
    table_path = tmp / "shrunk"
    write_deltalake(table_path, _stats_table([10, 20], [0, 1]))
    # The overwrite drops driver 2 entirely.
    write_deltalake(table_path, _stats_table([11], [10]), mode="overwrite")
    source = _delta_source(table_path, name="shrunk")

    frame = store._resolve_source_dataset(source, config).to_pandas()
    assert frame["driver_id"].tolist() == [1]
    assert _values(frame) == [11]

    pulled = (
        _store()
        .pull_latest_from_table_or_query(
            config,
            source,
            ["driver_id"],
            ["value"],
            "event_timestamp",
            None,
            BASE_TS - timedelta(days=1),
            BASE_TS + timedelta(days=1),
        )
        .to_df()
    )
    assert pulled["driver_id"].tolist() == [1]
    assert _values(pulled) == [11]


def test_pull_all_returns_only_the_current_snapshot(
    live_store: tuple[RayOfflineStore, RepoConfig, Path],
) -> None:
    store, config, tmp = live_store
    table_path = tmp / "pulled"
    write_deltalake(table_path, _stats_table([10, 20], [0, 1]))
    write_deltalake(table_path, _stats_table([11, 22], [10, 11]), mode="overwrite")
    source = _delta_source(table_path, name="pulled")

    frame = (
        _store()
        .pull_all_from_table_or_query(
            config,
            source,
            ["driver_id"],
            ["value"],
            "event_timestamp",
            start_date=BASE_TS - timedelta(days=1),
            end_date=BASE_TS + timedelta(days=1),
        )
        .to_df()
    )

    assert len(frame) == 2
    assert _values(frame) == [11, 22]


def test_partitioned_table_reads_keep_the_partition_column(
    live_store: tuple[RayOfflineStore, RepoConfig, Path],
) -> None:
    store, config, tmp = live_store
    table_path = tmp / "partitioned"
    write_deltalake(
        table_path,
        _stats_table([10, 20], [0, 1]).append_column(
            pa.field("region", pa.string()), pa.array(["emea", "emea"])
        ),
        partition_by=["region"],
    )
    write_deltalake(
        table_path,
        _stats_table([11, 22], [10, 11]).append_column(
            pa.field("region", pa.string()), pa.array(["emea", "emea"])
        ),
        partition_by=["region"],
        mode="overwrite",
    )
    source = _delta_source(table_path, name="partitioned")

    frame = store._resolve_source_dataset(source, config).to_pandas()
    frame = frame.sort_values("driver_id")
    assert frame["region"].tolist() == ["emea", "emea"]
    assert frame["value"].tolist() == [11, 22]


def test_empty_snapshot_reads_as_zero_rows(
    live_store: tuple[RayOfflineStore, RepoConfig, Path],
) -> None:
    store, config, tmp = live_store
    table_path = tmp / "emptied"
    write_deltalake(table_path, _stats_table([10, 20], [0, 1]))
    write_deltalake(table_path, _stats_table([], []), mode="overwrite")
    source = _delta_source(table_path, name="emptied")

    frame = store._resolve_source_dataset(source, config).to_pandas()
    assert frame.empty


@pytest.mark.parametrize("latest", [False, True])
@pytest.mark.parametrize("snapshot_empty", [False, True])
def test_delta_pulls_handle_zero_matching_rows(
    live_store: tuple[RayOfflineStore, RepoConfig, Path],
    latest: bool,
    snapshot_empty: bool,
    tmp_path: Path,
) -> None:
    store, config, _ = live_store
    path = tmp_path / "delta"
    write_deltalake(path, _stats_table([10], [0]))
    if snapshot_empty:
        write_deltalake(path, _stats_table([], []), mode="overwrite")
    pull = _pull_method(store, latest)
    job = pull(
        config,
        _delta_source(path),
        ["driver_id"],
        ["value"],
        "event_timestamp",
        None,
        BASE_TS + timedelta(hours=1),
        BASE_TS + timedelta(hours=2),
    )
    assert job.to_df().empty
    assert job.to_arrow().num_rows == 0


@pytest.mark.parametrize("latest", [False, True])
def test_delta_pulls_filter_naive_timestamps_as_utc(
    live_store: tuple[RayOfflineStore, RepoConfig, Path], latest: bool, tmp_path: Path
) -> None:
    store, config, _ = live_store
    path = tmp_path / "delta"
    table = _stats_table([10, 20], [1, 3])
    table = table.set_column(
        2,
        "event_timestamp",
        pa.array(
            [BASE_TS.replace(tzinfo=None) + timedelta(hours=h) for h in [1, 3]],
            type=pa.timestamp("us"),
        ),
    )
    write_deltalake(path, table)
    pull = _pull_method(store, latest)
    job = pull(
        config,
        _delta_source(path),
        ["driver_id"],
        ["value"],
        "event_timestamp",
        None,
        BASE_TS.replace(tzinfo=None),
        BASE_TS + timedelta(hours=2),
    )
    assert _values(job.to_df()) == [10]


@pytest.mark.parametrize("latest", [False, True])
@pytest.mark.parametrize("parquet_only", [False, True])
def test_delta_pull_missing_log_preserves_error_type(
    live_store: tuple[RayOfflineStore, RepoConfig, Path],
    latest: bool,
    parquet_only: bool,
    tmp_path: Path,
) -> None:
    from pyarrow import parquet as pq

    store, config, _ = live_store
    path = tmp_path / "delta"
    if parquet_only:
        path.mkdir()
        pq.write_table(_stats_table([10], [0]), path / "data.parquet")
    pull = _pull_method(store, latest)
    with pytest.raises(
        TableNotFoundError, match="no Delta transaction log.*ParquetFormat"
    ):
        pull(
            config,
            _delta_source(path),
            ["driver_id"],
            ["value"],
            "event_timestamp",
            None,
            BASE_TS,
            BASE_TS + timedelta(hours=2),
        ).to_df()


@pytest.mark.parametrize("empty", [False, True])
def test_public_historical_lookup_after_overwrite(
    live_store: tuple[RayOfflineStore, RepoConfig, Path], empty: bool, tmp_path: Path
) -> None:
    store, config, _ = live_store
    path = tmp_path / "delta"
    # Tombstoned rows are newer and would win an incorrect as-of join.
    write_deltalake(path, _stats_table([90, 99], [10, 11]))
    current = _stats_table([], []) if empty else _stats_table([10, 20], [0, 1])
    write_deltalake(path, current, mode="overwrite")
    driver = Entity(name="driver", join_keys=["driver_id"], value_type=ValueType.INT64)
    fv = FeatureView(
        name="stats",
        entities=[driver],
        schema=[Field(name="value", dtype=Int64), Field(name="driver_id", dtype=Int64)],
        source=_delta_source(path),
    )
    registry = MagicMock()
    registry.get_entity.return_value = driver
    registry.list_on_demand_feature_views.return_value = []
    requests = pd.DataFrame(
        {"driver_id": [1, 2], "event_timestamp": [BASE_TS + timedelta(days=1)] * 2}
    )
    result = (
        store.get_historical_features(
            config,
            [fv],
            ["stats:value"],
            requests,
            registry,
            config.project,
        )
        .to_df()
        .sort_values("driver_id")
    )
    assert result["driver_id"].tolist() == [1, 2]
    if empty:
        assert result["value"].isna().all()
    else:
        assert result["value"].tolist() == [10, 20]


@pytest.mark.parametrize("full_feature_names", [False, True])
@pytest.mark.parametrize("empty", [False, True])
def test_delta_historical_preserves_request_column_with_feature_name(
    live_store: tuple[RayOfflineStore, RepoConfig, Path],
    tmp_path: Path,
    empty: bool,
    full_feature_names: bool,
) -> None:
    store, config, _ = live_store
    path = tmp_path / "delta"
    write_deltalake(path, _stats_table([99], [0]))
    if empty:
        write_deltalake(path, _stats_table([], []), mode="overwrite")
    driver = Entity(name="driver", join_keys=["driver_id"], value_type=ValueType.INT64)
    fv = FeatureView(
        name="stats",
        entities=[driver],
        schema=[Field(name="value", dtype=Int64), Field(name="driver_id", dtype=Int64)],
        source=_delta_source(path),
    )
    registry = MagicMock()
    registry.get_entity.return_value = driver
    registry.list_on_demand_feature_views.return_value = []
    request = pd.DataFrame(
        {"driver_id": [1], "event_timestamp": [BASE_TS], "value": [42]}
    )
    result = store.get_historical_features(
        config,
        [fv],
        ["stats:value"],
        request,
        registry,
        config.project,
        full_feature_names=full_feature_names,
    ).to_df()
    assert result["driver_id"].tolist() == [1]
    assert result["event_timestamp"].tolist() == [BASE_TS]
    assert result["value"].tolist() == [42]
    feature_column = "stats__value" if full_feature_names else "value_right"
    if empty:
        assert result[feature_column].isna().all()
    else:
        assert result[feature_column].tolist() == [99]


@pytest.mark.parametrize(
    ("feature_name", "request_columns", "output_name"),
    [
        ("__ts", {"ts": BASE_TS}, "__ts"),
        ("__ts", {"ts": BASE_TS, "__ts": 4, "__ts_right": 5}, "__ts_right_right"),
        ("ts", {}, "ts"),
    ],
)
@pytest.mark.parametrize("empty", [False, True])
def test_delta_view_reserves_its_feature_names_for_later_views(
    live_store: tuple[RayOfflineStore, RepoConfig, Path],
    tmp_path: Path,
    feature_name: str,
    request_columns: dict[str, Any],
    output_name: str,
    empty: bool,
) -> None:
    store, config, _ = live_store
    empty_path = tmp_path / "empty"
    for rows in ([1], []) if empty else ([1],):
        write_deltalake(
            empty_path,
            pa.table(
                {
                    "driver_id": pa.array(rows, type=pa.int64()),
                    feature_name: pa.array(rows, type=pa.int64()),
                    "event_timestamp": pa.array(
                        [BASE_TS] * len(rows), type=pa.timestamp("us", tz="UTC")
                    ),
                }
            ),
            mode="overwrite",
        )
    other_path = tmp_path / "other"
    write_deltalake(
        other_path,
        pa.table(
            {
                "driver_id": pa.array([1], type=pa.int64()),
                "ts": pa.array([BASE_TS], type=pa.timestamp("us", tz="UTC")),
                "f2": pa.array([7], type=pa.int64()),
            }
        ),
    )
    driver = Entity(name="driver", join_keys=["driver_id"], value_type=ValueType.INT64)
    empty_fv = FeatureView(
        name="a",
        entities=[driver],
        schema=[
            Field(name=feature_name, dtype=Int64),
            Field(name="driver_id", dtype=Int64),
        ],
        source=_delta_source(empty_path, name="empty_delta"),
    )
    other_fv = FeatureView(
        name="b",
        entities=[driver],
        schema=[Field(name="f2", dtype=Int64), Field(name="driver_id", dtype=Int64)],
        source=FileSource(
            name="other_delta",
            path=str(other_path),
            timestamp_field="ts",
            file_format=DeltaFormat(),
        ),
    )
    registry = MagicMock()
    registry.get_entity.return_value = driver
    registry.list_on_demand_feature_views.return_value = []
    request = pd.DataFrame(
        {"driver_id": [1], "event_timestamp": [BASE_TS], **request_columns}
    )
    result = store.get_historical_features(
        config,
        [empty_fv, other_fv],
        [f"a:{feature_name}", "b:f2"],
        request,
        registry,
        config.project,
    ).to_df()
    assert result["driver_id"].tolist() == [1]
    assert result["f2"].tolist() == [7]
    for name, value in request_columns.items():
        assert result[name].tolist() == [value]
    if empty:
        assert result[output_name].isna().all()
    else:
        assert result[output_name].tolist() == [1]


def _created_timestamp_table(rows: List[int]) -> pa.Table:
    return pa.table(
        {
            "driver_id": pa.array(rows, type=pa.int64()),
            "event_timestamp": pa.array(
                [BASE_TS] * len(rows), type=pa.timestamp("us", tz="UTC")
            ),
            "created": pa.array(
                [BASE_TS - timedelta(hours=1)] * len(rows),
                type=pa.timestamp("us", tz="UTC"),
            ),
        }
    )


@pytest.mark.parametrize("empty", [False, True])
@pytest.mark.parametrize("request_has_created", [False, True])
def test_delta_feature_named_like_created_timestamp_keeps_its_name(
    live_store: tuple[RayOfflineStore, RepoConfig, Path],
    tmp_path: Path,
    empty: bool,
    request_has_created: bool,
) -> None:
    store, config, _ = live_store
    path = tmp_path / "delta"
    write_deltalake(path, _created_timestamp_table([1]))
    if empty:
        write_deltalake(path, _created_timestamp_table([]), mode="overwrite")
    driver = Entity(name="driver", join_keys=["driver_id"], value_type=ValueType.INT64)
    fv = FeatureView(
        name="stats",
        entities=[driver],
        schema=[Field(name="created", dtype=UnixTimestamp)],
        source=FileSource(
            name="driver_delta",
            path=str(path),
            timestamp_field="event_timestamp",
            created_timestamp_column="created",
            file_format=DeltaFormat(),
        ),
    )
    registry = MagicMock()
    registry.get_entity.return_value = driver
    registry.list_on_demand_feature_views.return_value = []
    request = pd.DataFrame({"driver_id": [1], "event_timestamp": [BASE_TS]})
    if request_has_created:
        request["created"] = [BASE_TS]
    result = store.get_historical_features(
        config, [fv], ["stats:created"], request, registry, config.project
    ).to_df()
    assert result["driver_id"].tolist() == [1]
    # The created timestamp column is an internal join input, not an output
    # name: the feature keeps the name a Parquet source gives it unless the
    # request itself has a column with that name.
    feature_column = "created_right" if request_has_created else "created"
    assert feature_column in result.columns
    if request_has_created:
        assert result["created"].tolist() == [BASE_TS]
    if empty:
        assert result[feature_column].isna().all()
    else:
        assert result[feature_column].tolist() == [BASE_TS - timedelta(hours=1)]


@pytest.mark.parametrize("empty", [False, True])
@pytest.mark.parametrize("request_has_ts", [False, True])
def test_delta_feature_named_like_its_timestamp_field(
    live_store: tuple[RayOfflineStore, RepoConfig, Path],
    tmp_path: Path,
    empty: bool,
    request_has_ts: bool,
) -> None:
    store, config, _ = live_store
    path = tmp_path / "delta"
    table = pa.table(
        {
            "driver_id": pa.array([1], type=pa.int64()),
            "ts": pa.array([BASE_TS], type=pa.timestamp("us", tz="UTC")),
        }
    )
    write_deltalake(path, table)
    if empty:
        write_deltalake(
            path,
            pa.table(
                {
                    "driver_id": pa.array([], type=pa.int64()),
                    "ts": pa.array([], type=pa.timestamp("us", tz="UTC")),
                }
            ),
            mode="overwrite",
        )
    driver = Entity(name="driver", join_keys=["driver_id"], value_type=ValueType.INT64)
    fv = FeatureView(
        name="stats",
        entities=[driver],
        schema=[Field(name="ts", dtype=UnixTimestamp)],
        source=FileSource(
            name="driver_ts_delta",
            path=str(path),
            timestamp_field="ts",
            file_format=DeltaFormat(),
        ),
    )
    registry = MagicMock()
    registry.get_entity.return_value = driver
    registry.list_on_demand_feature_views.return_value = []
    request = pd.DataFrame({"driver_id": [1], "event_timestamp": [BASE_TS]})
    if request_has_ts:
        request["ts"] = [BASE_TS]
    result = store.get_historical_features(
        config, [fv], ["stats:ts"], request, registry, config.project
    ).to_df()
    assert result["driver_id"].tolist() == [1]
    # The source timestamp column doubles as the join key on time, so the
    # feature is returned under its own suffixed name.
    if request_has_ts:
        assert result["ts"].tolist() == [BASE_TS]
    if empty:
        assert result["ts_right"].isna().all()
    else:
        assert result["ts_right"].tolist() == [BASE_TS]


def test_delta_partition_projection_preserves_log_values(
    live_store: tuple[RayOfflineStore, RepoConfig, Path], tmp_path: Path
) -> None:
    store, config, _ = live_store
    path = tmp_path / "delta"
    segments = ["001", "east/west", None]
    write_deltalake(
        path,
        pa.table({"row_id": [1, 2, 3], "segment": pa.array(segments, pa.string())}),
        partition_by=["segment"],
    )
    rows = (
        store._resolve_source_dataset(
            _delta_source(path), config, columns=["row_id", "segment"]
        )
        .to_pandas()
        .sort_values("row_id")
    )
    assert rows["segment"].tolist() == segments


def test_unsupported_delta_protocol_fails_closed(
    live_store: tuple[RayOfflineStore, RepoConfig, Path], tmp_path: Path
) -> None:
    store, config, _ = live_store
    path = tmp_path / "delta"
    write_deltalake(path, _stats_table([10], [0]))
    protocol = {
        "minReaderVersion": 3,
        "minWriterVersion": 7,
        "readerFeatures": ["deletionVectors"],
        "writerFeatures": ["deletionVectors"],
    }
    (path / "_delta_log" / "00000000000000000001.json").write_text(
        json.dumps({"protocol": protocol}) + "\n", encoding="utf-8"
    )
    with pytest.raises(RuntimeError, match="deletionVectors"):
        store._resolve_source_dataset(_delta_source(path), config).to_pandas()


@pytest.mark.parametrize("latest", [False, True])
def test_codeflare_delta_public_pull_on_local_worker(
    live_store: tuple[RayOfflineStore, RepoConfig, Path], latest: bool, tmp_path: Path
) -> None:
    from feast.infra.offline_stores.contrib.ray_offline_store import ray as store_module
    from feast.infra.ray_initializer import CodeFlareRayWrapper

    store, config, _ = live_store
    wrapper = CodeFlareRayWrapper.__new__(CodeFlareRayWrapper)
    wrapper.worker_task_options = {"num_cpus": 1, "num_gpus": 1}
    wrapper.num_gpus = 1
    path = tmp_path / "delta"
    write_deltalake(path, _stats_table([90], [2]))
    initial = _stats_table([10, 20], [0, 1]).set_column(
        0,
        "driver_id",
        pa.array([1, 1], pa.int64()),
    )
    write_deltalake(path, initial, mode="overwrite")
    pull = _pull_method(store, latest)
    with patch.object(store_module, "get_ray_wrapper", return_value=wrapper):
        args = (
            ["driver_id"],
            ["value"],
            "event_timestamp",
            None,
            BASE_TS,
            BASE_TS + timedelta(hours=3),
        )
        job = pull(config, _delta_source(path), *args)
        assert sorted(job.to_df()["value"]) == ([20] if latest else [10, 20])
        with pytest.raises(
            TableNotFoundError, match="no Delta transaction log.*ParquetFormat"
        ):
            pull(config, _delta_source(tmp_path / "missing"), *args).to_df()


def test_no_delta_dependency_is_needed_for_parquet(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setitem(sys.modules, "deltalake.exceptions", None)
    config = _repo_config(tmp_path)
    source = FileSource(
        path="data.parquet",
        file_format=ParquetFormat(),
        timestamp_field="event_timestamp",
    )
    store = _store()
    with patch.object(ray.data, "read_parquet") as read_parquet:
        assert (
            store._resolve_source_dataset(source, config) is read_parquet.return_value
        )
    with pytest.raises(ImportError, match=r"feast\[delta\]"):
        store._resolve_source_dataset(_delta_source(tmp_path / "delta"), config)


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
        _store()._resolve_source_dataset(source, _repo_config(tmp_path))
    mock_wrapper.read_parquet.assert_not_called()
    mock_wrapper.read_delta.assert_not_called()


def test_parquet_write_and_persist_keep_working(
    live_store: tuple[RayOfflineStore, RepoConfig, Path],
    tmp_path: Path,
) -> None:
    from feast.infra.offline_stores.contrib.ray_offline_store.ray import RayRetrievalJob

    store, config, _ = live_store
    path = tmp_path / "data"
    source = FileSource(
        path=str(path), file_format=ParquetFormat(), timestamp_field="event_timestamp"
    )
    fv = MagicMock(batch_source=source)
    with patch.object(source, "get_table_column_names_and_types") as schema:
        stats = _stats_table([10], [0])
        schema.return_value = [(field.name, str(field.type)) for field in stats.schema]
        store.offline_write_batch(config, fv, stats)
    job = RayRetrievalJob(store._resolve_source_dataset(source, config))
    storage = SavedDatasetFileStorage(
        path=str(tmp_path / "saved"), file_format=ParquetFormat()
    )
    job.persist(storage)
    frame = store._resolve_source_dataset(storage.to_data_source(), config).to_pandas()
    assert _values(frame) == [10]
