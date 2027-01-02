from datetime import timedelta, timezone

import pandas as pd
import pytest

from feast import (
    Entity,
    FeatureStore,
    FeatureView,
    Field,
    FileSource,
    RequestSource,
)
from feast.dataset_utils import build_entity_df_from_inline, get_string_columns
from feast.on_demand_feature_view import on_demand_feature_view
from feast.repo_config import RepoConfig
from feast.types import Int64, String
from feast.utils import make_df_tzaware
from feast.value_type import ValueType


@pytest.mark.parametrize("hours", [8, -7])
def test_inline_rows_use_the_current_instant_for_historical_retrieval(
    monkeypatch, hours
):
    utc_now = pd.Timestamp("2026-01-02T01:30:00Z")
    local_now = utc_now.tz_convert(timezone(timedelta(hours=hours)))

    class FixedTimestamp(pd.Timestamp):
        @classmethod
        def now(cls, tz=None):
            if tz is None:
                return local_now.tz_localize(None)
            return local_now.tz_convert(tz)

    with monkeypatch.context() as clock:
        clock.setattr(pd, "Timestamp", FixedTimestamp)
        rows = build_entity_df_from_inline(["driver_id"], "42,43")

    # FeatureStore.get_historical_features coerces timestamp columns to UTC.
    actual = make_df_tzaware(rows)["event_timestamp"]
    assert actual.tolist() == [utc_now, utc_now]


def test_inline_rows_keep_an_explicit_end_date():
    end = "2026-01-02T09:30:00+08:00"
    rows = build_entity_df_from_inline(["driver_id"], "42,43", end_date=end)
    assert rows["event_timestamp"].tolist() == [pd.Timestamp(end)] * 2


def test_inline_string_columns_stay_strings():
    rows = build_entity_df_from_inline(
        ["zipcode", "driver_id"],
        "00123,42\n94107,43",
        extra_columns="promo=0050\nrate=2",
        string_columns={"zipcode", "promo"},
    )
    assert rows["zipcode"].tolist() == ["00123", "94107"]
    assert rows["driver_id"].tolist() == [42, 43]
    assert rows["promo"].tolist() == ["0050", "0050"]
    assert rows["rate"].tolist() == [2, 2]


def test_string_columns_come_from_join_keys_and_request_fields():
    zipcode = Entity(name="zipcode", value_type=ValueType.STRING)
    driver = Entity(name="driver_id", value_type=ValueType.INT64)
    view = FeatureView(
        name="rides",
        entities=[zipcode, driver],
        schema=[
            Field(name="zipcode", dtype=String),
            Field(name="driver_id", dtype=Int64),
            Field(name="city", dtype=String),
        ],
        source=FileSource(path="rides.parquet", timestamp_field="ts"),
    )
    request = RequestSource(
        name="request",
        schema=[Field(name="promo", dtype=String), Field(name="rate", dtype=Int64)],
    )

    @on_demand_feature_view(
        sources=[view, request], schema=[Field(name="label", dtype=String)]
    )
    def labels(inputs: pd.DataFrame) -> pd.DataFrame:
        return pd.DataFrame({"label": inputs["promo"]})

    # Features are not inputs, so the string feature "city" is left out.
    assert get_string_columns([view], [labels]) == {"zipcode", "promo"}

    view.projection.join_key_map = {"zipcode": "pickup_zipcode"}
    assert get_string_columns([view], []) == {"pickup_zipcode"}


def test_dataset_from_retrieval_matches_string_keys(tmp_path, monkeypatch):
    pytest.importorskip("grpc_health")
    pytest.importorskip("grpc_reflection")
    from feast.dataset_job_manager import DatasetJob, DatasetJobManager
    from feast.protos.feast.registry import RegistryServer_pb2
    from feast.registry_server import RegistryServer

    now = pd.Timestamp.now(tz="UTC")
    pd.DataFrame(
        {
            "zipcode": ["00123", "94107"],
            "population": [5, 9],
            "event_timestamp": [now - timedelta(hours=1)] * 2,
        }
    ).to_parquet(tmp_path / "zipcodes.parquet")

    store = FeatureStore(
        config=RepoConfig(
            project="inline",
            registry=str(tmp_path / "registry.db"),
            provider="local",
            repo_path=str(tmp_path),
            entity_key_serialization_version=3,
        )
    )
    zipcode = Entity(name="zipcode", value_type=ValueType.STRING)
    view = FeatureView(
        name="zipcodes",
        entities=[zipcode],
        ttl=timedelta(days=1),
        schema=[Field(name="population", dtype=Int64)],
        source=FileSource(path="zipcodes.parquet", timestamp_field="event_timestamp"),
    )
    store.apply([zipcode, view])

    jobs = []

    def run_now(self, name, project, task_fn, metadata=None):
        job = DatasetJob(job_id="1", name=name, project=project)
        jobs.append(job)
        self._run_job(job, task_fn)
        return job

    monkeypatch.setattr(DatasetJobManager, "submit_job", run_now)
    RegistryServer(store.registry, store).CreateDatasetFromRetrieval(
        RegistryServer_pb2.CreateDatasetFromRetrievalRequest(
            name="towns",
            project="inline",
            features=["zipcodes:population"],
            entity_source_type="inline",
            entity_keys=["zipcode"],
            entity_values="00123,94107",
            storage_type="file",
            storage_path="towns.parquet",
        ),
        context=None,
    )

    assert jobs[0].error is None
    saved = store.get_saved_dataset("towns").to_df().sort_values("zipcode")
    assert saved["zipcode"].tolist() == ["00123", "94107"]
    assert saved["population"].tolist() == [5, 9]
