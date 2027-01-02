"""Phase 1 streaming: the Kafka processors route a tiled view's raw micro-batch
to the IR tiler (no latest-value collapse), so continuous streaming feeds the
same read-time lambda merge as the push path.

The processors need PyFlink / PySpark to run end to end (CI only); these tests
exercise just the per-micro-batch routing decision, which is pure pandas.
"""

import pandas as pd

from feast.data_source import PushMode
from feast.infra.contrib.flink_kafka_processor import FlinkKafkaProcessor


class _FakeFS:
    def __init__(self) -> None:
        self.online: list[pd.DataFrame] = []
        self.offline: list[pd.DataFrame] = []

    def write_to_online_store(self, name: str, rows: pd.DataFrame) -> None:
        self.online.append(rows)

    def write_to_offline_store(self, name: str, rows: pd.DataFrame) -> None:
        self.offline.append(rows)


class _FakeSFV:
    name = "streaming_view"
    timestamp_field = "event_timestamp"


def _processor(tiled: bool) -> FlinkKafkaProcessor:
    proc = FlinkKafkaProcessor.__new__(FlinkKafkaProcessor)
    proc._tiled = tiled
    proc.preprocess_fn = None
    proc.join_keys = ["driver_id"]
    proc.fs = _FakeFS()  # type: ignore[assignment]
    proc.sfv = _FakeSFV()  # type: ignore[assignment]
    return proc


def _microbatch() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "driver_id": [1, 1, 2],
            "amount": [1.0, 2.0, 3.0],
            "event_timestamp": pd.to_datetime(
                ["2024-01-01T00:00:00Z", "2024-01-01T00:01:00Z", "2024-01-01T00:02:00Z"]
            ),
        }
    )


def test_tiled_view_writes_whole_microbatch_as_raw_events():
    proc = _processor(tiled=True)
    proc._write_df(_microbatch(), PushMode.ONLINE)
    # All three raw events reach the tiler -- no latest-value-per-entity collapse.
    assert len(proc.fs.online) == 1  # type: ignore[attr-defined]
    written = proc.fs.online[0]  # type: ignore[attr-defined]
    assert len(written) == 3
    assert "created" not in written.columns


def test_non_tiled_view_collapses_to_latest_per_entity():
    proc = _processor(tiled=False)
    proc._write_df(_microbatch(), PushMode.ONLINE)
    written = proc.fs.online[0]  # type: ignore[attr-defined]
    # Two entities -> two finalized rows, each stamped with 'created'.
    assert len(written) == 2
    assert "created" in written.columns
