from __future__ import annotations

from datetime import timedelta
from pathlib import Path

import dask.dataframe as dd
import pandas as pd
import pytest

from feast import Entity, FeatureStore, FeatureView, Field, FileSource, RepoConfig
from feast.infra.offline_stores.dask import _merge
from feast.infra.offline_stores.file_source import SavedDatasetFileStorage
from feast.types import Int64, ValueType


@pytest.mark.parametrize("reverse", [False, True])
def test_historical_integer_precision_with_missing_and_expired_rows(
    tmp_path: Path, reverse: bool
) -> None:
    timestamp = pd.Timestamp("2025-01-03T00:00:00Z")
    large = 9007199254740993
    source_path = tmp_path / "source.parquet"
    pd.DataFrame(
        {
            "driver_id": [1, 2],
            "ts": [timestamp, timestamp - timedelta(days=2)],
            "value": [large, large + 2],
        }
    ).to_parquet(source_path, index=False)
    entity = Entity(name="driver", join_keys=["driver_id"], value_type=ValueType.INT64)
    view = FeatureView(
        name="stats",
        entities=[entity],
        schema=[Field(name="value", dtype=Int64)],
        source=FileSource(path=str(source_path), timestamp_field="ts"),
        ttl=timedelta(days=1),
    )
    store = FeatureStore(
        config=RepoConfig(
            project="integer_precision",
            registry=str(tmp_path / "registry.db"),
            provider="local",
            offline_store={"type": "file"},
            online_store={"type": "sqlite", "path": str(tmp_path / "online.db")},
        )
    )
    store.apply([entity, view])
    requests = pd.DataFrame(
        {"driver_id": [1, 2, 3], "event_timestamp": [timestamp] * 3}
    )
    if reverse:
        requests = requests.iloc[::-1].reset_index(drop=True)
    job = store.get_historical_features(entity_df=requests, features=["stats:value"])
    result = job.to_df().set_index("driver_id")
    assert result.loc[1, "value"] == large
    assert pd.isna(result.loc[2, "value"])
    assert pd.isna(result.loc[3, "value"])
    arrow = job.to_arrow().to_pylist()
    assert {row["driver_id"]: row["value"] for row in arrow} == {
        1: large,
        2: None,
        3: None,
    }

    store.create_saved_dataset(
        from_=job,
        name="saved",
        storage=SavedDatasetFileStorage(path=str(tmp_path / "saved.parquet")),
    )
    saved = store.get_saved_dataset("saved").to_arrow().to_pylist()
    assert {row["driver_id"]: row["value"] for row in saved} == {
        1: large,
        2: None,
        3: None,
    }
    matched = store.get_historical_features(
        entity_df=pd.DataFrame({"driver_id": [1], "event_timestamp": [timestamp]}),
        features=["stats:value"],
    )
    assert matched.to_arrow()["value"].to_pylist() == [large]


def test_merge_preserves_integer_precision_across_partitions() -> None:
    large = 9007199254740993
    requests = dd.from_pandas(pd.DataFrame({"driver_id": [1, 2, 3, 4]}), npartitions=2)
    source = dd.from_pandas(
        pd.DataFrame({"driver_id": [1, 3], "value": [large, large + 2]}),
        npartitions=2,
    )
    result = (
        _merge(requests, source, ["driver_id"], ["driver_id"])
        .compute()
        .set_index("driver_id")
    )
    assert result.loc[1, "value"] == large
    assert result.loc[3, "value"] == large + 2
    assert result.loc[[2, 4], "value"].isna().all()


def test_merge_preserves_integer_widths_and_cross_join_keys() -> None:
    requests = dd.from_pandas(pd.DataFrame({"request": [1]}), npartitions=1)
    source = dd.from_pandas(
        pd.DataFrame(
            {
                "driver_id": pd.Series([1], dtype="int32"),
                "signed": pd.Series([42], dtype="int32"),
                "unsigned": pd.Series([2**64 - 1], dtype="uint64"),
            }
        ),
        npartitions=1,
    )
    result = _merge(requests, source, [], ["driver_id"]).compute()
    assert str(result["driver_id"].dtype) == "int32"
    assert str(result["signed"].dtype) == "Int32"
    assert str(result["unsigned"].dtype) == "UInt64"
    assert result.loc[0, "unsigned"] == 2**64 - 1
