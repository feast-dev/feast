from datetime import datetime, timedelta, timezone

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from feast import BatchFeatureView, Entity, FeatureStore, Field, FileSource, ValueType
from feast.infra.offline_stores.dask import DaskOfflineStoreConfig
from feast.infra.online_stores.sqlite import SqliteOnlineStoreConfig
from feast.repo_config import RepoConfig
from feast.types import Float32

END = datetime(2026, 1, 2, tzinfo=timezone.utc)
SCHEMA = pa.schema(
    [
        ("driver_id", pa.int64()),
        ("conv_rate", pa.float32()),
        ("event_timestamp", pa.timestamp("us", tz="UTC")),
    ]
)
DRIVER = Entity(name="driver", join_keys=["driver_id"], value_type=ValueType.INT64)


def _file_source(tmp_path, name, rows):
    path = tmp_path / f"{name}.parquet"
    columns = [list(column) for column in zip(*rows)] if rows else [[], [], []]
    pq.write_table(pa.table(columns, schema=SCHEMA), path)
    return FileSource(name=name, path=str(path), timestamp_field="event_timestamp")


def _store(tmp_path, backend):
    return FeatureStore(
        config=RepoConfig(
            project="test",
            provider="local",
            registry=str(tmp_path / "registry.db"),
            online_store=SqliteOnlineStoreConfig(path=str(tmp_path / "online.db")),
            offline_store=DaskOfflineStoreConfig(type="dask"),
            batch_engine={"type": "local", "backend": backend},
            entity_key_serialization_version=3,
        )
    )


def _batch_feature_view(name, source, udf=None, **kwargs):
    if udf is not None:
        kwargs.update(mode="pandas", udf=udf)
    return BatchFeatureView(
        name=name,
        entities=[DRIVER],
        ttl=timedelta(days=1),
        schema=[Field(name="conv_rate", dtype=Float32)],
        source=source,
        online=True,
        **kwargs,
    )


@pytest.mark.parametrize("backend", ["pandas", "polars"])
def test_materialize_derived_view_writes_to_the_sink(tmp_path, backend):
    """The source is unsorted and has a row outside the window, so sorting,
    filtering and dedup all leave a dataframe index that must not be written."""
    if backend == "polars":
        pytest.importorskip("polars")
    source = _file_source(
        tmp_path,
        "source",
        [
            (1, 0.9, END - timedelta(hours=60)),
            (1, 0.2, END - timedelta(hours=1)),
            (2, 0.3, END - timedelta(hours=1)),
            (1, 0.1, END - timedelta(hours=3)),
        ],
    )
    sink = _file_source(tmp_path, "sink", [])
    base = _batch_feature_view("base", source)
    derived = _batch_feature_view(
        "derived", base, udf=lambda df: df, sink_source=sink, offline=True
    )
    store = _store(tmp_path, backend)
    store.apply([DRIVER, base, derived])

    store.materialize(END - timedelta(days=1), END, feature_views=["derived"])

    written = pq.read_table(sink.path)
    assert written.schema.names == SCHEMA.names
    rows = written.to_pandas().sort_values("driver_id")
    assert rows["driver_id"].tolist() == [1, 2]
    assert rows["conv_rate"].tolist() == pytest.approx([0.2, 0.3])


def test_materialize_keeps_a_named_index_returned_by_a_udf(tmp_path):
    source = _file_source(
        tmp_path,
        "source",
        [
            (1, 0.1, END - timedelta(hours=3)),
            (1, 0.2, END - timedelta(hours=1)),
            (2, 0.3, END - timedelta(hours=1)),
        ],
    )

    def index_by_timestamp(df: pd.DataFrame) -> pd.DataFrame:
        return df.set_index("event_timestamp").sort_index()

    view = _batch_feature_view("view", source, udf=index_by_timestamp)
    store = _store(tmp_path, "pandas")
    store.apply([DRIVER, view])

    store.materialize(END - timedelta(days=1), END, feature_views=["view"])

    online = store.get_online_features(
        ["view:conv_rate"], [{"driver_id": 1}, {"driver_id": 2}]
    ).to_dict()
    assert online["conv_rate"] == pytest.approx([0.2, 0.3])
