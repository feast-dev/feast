"""Relative FileSource paths are relative to the feature repo, not to the
working directory. The Dask store and ``FileSource.validate`` resolve them the
same way."""

from datetime import datetime, timedelta, timezone

import pandas as pd
import pyarrow as pa
import pytest

from feast import (
    Entity,
    FeatureService,
    FeatureStore,
    FeatureView,
    Field,
    FileSource,
    RepoConfig,
)
from feast.data_format import DeltaFormat
from feast.errors import SavedDatasetLocationAlreadyExists
from feast.feature_logging import FeatureServiceLoggingSource, LoggingConfig
from feast.infra.offline_stores.duckdb import _read_data_source
from feast.infra.offline_stores.file_source import (
    FileLoggingDestination,
    SavedDatasetFileStorage,
)
from feast.types import Int64

EVENT_TS = datetime(2026, 1, 1, tzinfo=timezone.utc)
RELATIVE_PATH = "data/stats.parquet"


def _write_stats(directory, trips):
    path = directory / RELATIVE_PATH
    path.parent.mkdir(parents=True)
    pd.DataFrame(
        {"driver_id": [1], "trips": [trips], "event_timestamp": [EVENT_TS]}
    ).to_parquet(path)


def _make_store(tmp_path, offline_store, repo_path=None):
    store = FeatureStore(
        config=RepoConfig(
            project="relative_paths",
            provider="local",
            registry=str(tmp_path / "registry.db"),
            offline_store={"type": offline_store},
            online_store={"type": "sqlite", "path": str(tmp_path / "online.db")},
            entity_key_serialization_version=3,
            repo_path=repo_path,
        )
    )
    driver = Entity(name="driver", join_keys=["driver_id"])
    stats = FeatureView(
        name="stats",
        entities=[driver],
        ttl=timedelta(days=2),
        schema=[Field(name="trips", dtype=Int64)],
        source=FileSource(path=RELATIVE_PATH, timestamp_field="event_timestamp"),
    )
    store.apply([driver, stats])
    return store


def _historical_job(store):
    entity_df = pd.DataFrame(
        {"driver_id": [1], "event_timestamp": [EVENT_TS + timedelta(hours=1)]}
    )
    return store.get_historical_features(entity_df=entity_df, features=["stats:trips"])


@pytest.fixture
def repo(tmp_path, monkeypatch):
    """A feature repo, with the process running in a directory that has a
    different file at the same relative path."""
    repo_path = tmp_path / "repo"
    other_path = tmp_path / "other"
    _write_stats(repo_path, trips=10)
    _write_stats(other_path, trips=999)
    monkeypatch.chdir(other_path)
    return repo_path


@pytest.mark.parametrize("offline_store", ["dask", "duckdb"])
def test_reads_relative_path_from_repo(tmp_path, repo, offline_store):
    store = _make_store(tmp_path, offline_store, repo)

    job = _historical_job(store)
    assert job.to_df()["trips"].tolist() == [10]

    store.create_saved_dataset(
        job, "saved", SavedDatasetFileStorage(path="data/saved.parquet")
    )
    assert store.get_saved_dataset("saved").to_df()["trips"].tolist() == [10]

    store.materialize(EVENT_TS - timedelta(days=1), EVENT_TS + timedelta(days=1))
    online = store.get_online_features(["stats:trips"], [{"driver_id": 1}])
    assert online.to_dict()["trips"] == [10]


def test_offline_write_appends_to_file_in_repo(tmp_path, repo):
    store = _make_store(tmp_path, "duckdb", repo)
    store.write_to_offline_store(
        "stats",
        pd.DataFrame({"driver_id": [2], "trips": [5], "event_timestamp": [EVENT_TS]}),
    )

    assert sorted(pd.read_parquet(repo / RELATIVE_PATH)["trips"]) == [5, 10]
    assert pd.read_parquet(RELATIVE_PATH)["trips"].tolist() == [999]


def test_relative_path_without_repo_path(tmp_path, repo):
    store = _make_store(tmp_path, "duckdb")
    assert _historical_job(store).to_df()["trips"].tolist() == [999]


def test_file_uri_is_read_unchanged(tmp_path, repo):
    source = FileSource(
        path=f"file://{repo / RELATIVE_PATH}", timestamp_field="event_timestamp"
    )
    table = _read_data_source(source, str(tmp_path))
    assert table.to_pandas()["trips"].tolist() == [10]


@pytest.mark.parametrize("offline_store", ["dask", "duckdb"])
def test_feature_logs_are_written_and_read_in_repo(tmp_path, repo, offline_store):
    store = _make_store(tmp_path, offline_store, repo)
    service = FeatureService(
        name="service",
        features=[store.get_feature_view("stats")],
        logging_config=LoggingConfig(destination=FileLoggingDestination(path="logs")),
    )
    store.apply([service])

    schema = FeatureServiceLoggingSource(service, store.project).get_schema(
        store.registry
    )

    def value(field):
        if pa.types.is_timestamp(field.type):
            return EVENT_TS
        if pa.types.is_date(field.type):
            return EVENT_TS.date()
        if pa.types.is_string(field.type):
            return "request"
        return 42 if field.name.endswith("trips") else 1

    logs = pa.table({f.name: pa.array([value(f)], type=f.type) for f in schema})
    store.write_logged_features(logs, service)

    result = (
        store._get_provider()
        .retrieve_feature_service_logs(
            service,
            EVENT_TS - timedelta(days=1),
            EVENT_TS + timedelta(days=1),
            store.config,
            store.registry,
        )
        .to_arrow()
        .to_pandas()
    )
    assert result.filter(regex="trips$").iloc[:, 0].tolist() == [42]
    assert list((repo / "logs").iterdir())


@pytest.mark.parametrize("with_repo_path", [True, False])
def test_saved_dataset_keeps_existing_file_uri(tmp_path, repo, with_repo_path):
    store = _make_store(tmp_path, "duckdb", repo if with_repo_path else None)
    existing = tmp_path / "existing.parquet"
    pd.DataFrame({"keep": [1]}).to_parquet(existing)

    with pytest.raises(SavedDatasetLocationAlreadyExists):
        store.create_saved_dataset(
            _historical_job(store),
            "saved",
            SavedDatasetFileStorage(path=f"file://{existing}"),
        )
    assert pd.read_parquet(existing)["keep"].tolist() == [1]


@pytest.fixture
def delta_repo(repo):
    """Like ``repo``, with Delta tables that differ in their columns."""
    deltalake = pytest.importorskip("deltalake")
    for directory, column in ((repo, "trips"), (repo.parent / "other", "wrong")):
        deltalake.write_deltalake(
            str(directory / "data" / "delta"),
            pd.DataFrame(
                {"driver_id": [1], column: [10], "event_timestamp": [EVENT_TS]}
            ),
        )
    return repo


def _delta_view(path, schema=None):
    return FeatureView(
        name="delta_stats",
        entities=[Entity(name="driver", join_keys=["driver_id"])],
        ttl=timedelta(days=2),
        schema=schema,
        source=FileSource(
            path=path, file_format=DeltaFormat(), timestamp_field="event_timestamp"
        ),
    )


@pytest.mark.parametrize("offline_store", ["dask", "duckdb"])
@pytest.mark.parametrize("as_uri", [False, True])
def test_delta_schema_is_inferred_from_table_in_repo(
    tmp_path, delta_repo, offline_store, as_uri
):
    path = (delta_repo / "data" / "delta").as_uri() if as_uri else "data/delta"
    store = _make_store(tmp_path, offline_store, delta_repo)
    store.apply([_delta_view(path)])

    features = store.get_feature_view("delta_stats").features
    assert [feature.name for feature in features] == ["trips"]


def test_offline_write_appends_to_delta_table_in_repo(tmp_path, delta_repo):
    from deltalake import DeltaTable

    store = _make_store(tmp_path, "duckdb", delta_repo)
    schema = [Field(name="driver_id", dtype=Int64), Field(name="trips", dtype=Int64)]
    store.apply([_delta_view("data/delta", schema)])
    store.write_to_offline_store(
        "delta_stats",
        pd.DataFrame({"driver_id": [2], "trips": [5], "event_timestamp": [EVENT_TS]}),
    )

    written = DeltaTable(str(delta_repo / "data" / "delta")).to_pandas()
    assert sorted(written["trips"]) == [5, 10]
    assert DeltaTable("data/delta").version() == 0
