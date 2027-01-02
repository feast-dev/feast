"""Regression tests for large integers in Parquet FileSources.

``dd.read_parquet`` reads an integer column that contains nulls as
float64, so values above 2**53 were silently rounded on the way into
historical retrieval and materialization. Integer (and boolean) columns
are now read as nullable pandas dtypes, as Delta sources already were.
"""

from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from feast import Entity, FeatureStore, FeatureView, Field, RepoConfig
from feast.infra.offline_stores import dask as dask_mod
from feast.infra.offline_stores.dask import (
    DaskOfflineStore,
    DaskOfflineStoreConfig,
)
from feast.infra.offline_stores.file_source import FileSource
from feast.types import Int64, ValueType

TIMESTAMP = datetime(2025, 1, 3, tzinfo=timezone.utc)


def _write_parquet(path: Path, table: pa.Table) -> str:
    pq.write_table(table, path)
    return str(path)


def test_read_datasource_parquet_nullable_integers_keep_precision(
    tmp_path: Path,
) -> None:
    large = 2**53 + 1
    path = _write_parquet(
        tmp_path / "data.parquet",
        pa.table(
            {
                "driver_id": pa.array([large - 1, large, None], pa.int64()),
                "value": pa.array([large, None, -large - 2], pa.int64()),
                "small": pa.array([1, None, 3], pa.int32()),
                "unsigned": pa.array([2**64 - 1, None, 5], pa.uint64()),
                "is_active": pa.array([True, None, False], pa.bool_()),
                "conv_rate": pa.array([0.5, None, 0.25], pa.float64()),
                "event_timestamp": [TIMESTAMP] * 3,
            }
        ),
    )
    source = FileSource(path=path, timestamp_field="event_timestamp")

    result = dask_mod._read_datasource(source, None).compute()

    assert str(result["driver_id"].dtype) == "Int64"
    assert str(result["value"].dtype) == "Int64"
    assert str(result["small"].dtype) == "Int32"
    assert str(result["unsigned"].dtype) == "UInt64"
    assert str(result["is_active"].dtype) == "boolean"
    assert str(result["conv_rate"].dtype) == "float64"
    assert result["driver_id"].tolist()[:2] == [large - 1, large]
    assert pd.isna(result["driver_id"].tolist()[2])
    values = result["value"].tolist()
    assert values[0] == large
    assert pd.isna(values[1])
    assert values[2] == -large - 2
    assert result["unsigned"].tolist()[0] == 2**64 - 1
    assert result["is_active"].tolist()[0] is True
    assert pd.isna(result["is_active"].tolist()[1])


def test_historical_retrieval_parquet_large_int64_with_nulls(
    tmp_path: Path,
) -> None:
    # large - 1 and large round to the same float64, so a float read of
    # the join key column (which also contains a null) would give one
    # entity the other entity's feature value.
    large = 2**53 + 1
    path = _write_parquet(
        tmp_path / "source.parquet",
        pa.table(
            {
                "driver_id": pa.array([large - 1, large, None, 4], pa.int64()),
                "value": pa.array([10, 20, 30, None], pa.int64()),
                "event_timestamp": [TIMESTAMP] * 4,
            }
        ),
    )
    entity = Entity(name="driver", join_keys=["driver_id"], value_type=ValueType.INT64)
    view = FeatureView(
        name="stats",
        entities=[entity],
        schema=[Field(name="value", dtype=Int64)],
        source=FileSource(path=path, timestamp_field="event_timestamp"),
        ttl=None,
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

    job = store.get_historical_features(
        entity_df=pd.DataFrame(
            {
                "driver_id": [large - 1, large, 4, 5],
                "event_timestamp": [TIMESTAMP] * 4,
            }
        ),
        features=["stats:value"],
    )
    result = job.to_df().set_index("driver_id")

    assert str(result["value"].dtype) == "Int64"
    assert result.loc[large - 1, "value"] == 10
    assert result.loc[large, "value"] == 20
    assert pd.isna(result.loc[4, "value"])
    assert pd.isna(result.loc[5, "value"])
    arrow = job.to_arrow()
    assert arrow.schema.field("value").type == pa.int64()
    assert dict(zip(arrow["driver_id"].to_pylist(), arrow["value"].to_pylist())) == {
        large - 1: 10,
        large: 20,
        4: None,
        5: None,
    }


def test_pull_all_parquet_max_int64_with_null(tmp_path: Path) -> None:
    # Materialization reads through pull_all_from_table_or_query. A float
    # read turned 2**63 - 1 into 2**63, which then failed conversion to
    # the online store with "Value out of range".
    path = _write_parquet(
        tmp_path / "data.parquet",
        pa.table(
            {
                "driver_id": pa.array([1, 2], pa.int64()),
                "value": pa.array([2**63 - 1, None], pa.int64()),
                "event_timestamp": [TIMESTAMP] * 2,
            }
        ),
    )
    source = FileSource(path=path, timestamp_field="event_timestamp")
    config = RepoConfig(
        project="test_project",
        registry="test_registry",
        provider="local",
        repo_path=tmp_path,
        offline_store=DaskOfflineStoreConfig(type="dask"),
    )

    table = DaskOfflineStore.pull_all_from_table_or_query(
        config, source, ["driver_id"], ["value"], "event_timestamp"
    ).to_arrow()

    assert table.schema.field("value").type == pa.int64()
    assert dict(zip(table["driver_id"].to_pylist(), table["value"].to_pylist())) == {
        1: 2**63 - 1,
        2: None,
    }
