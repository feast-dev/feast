"""The compute-engine DAG fork for online tile seeding (step 3).

A tiling-enabled online view, at materialize, seeds per-hop IR tiles from the
raw rows instead of writing finalized windows under the ordinary entity key.
These drive the base ``FeatureBuilder._build`` with a recording double so the
fork decision is verified without a Spark/Ray/Flink runtime. The Spark and
Flink builders use this exact ``_build``; the Ray builder mirrors it.
"""

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

from feast.infra.common.materialization_job import MaterializationTask
from feast.infra.common.retrieval_task import HistoricalRetrievalTask
from feast.infra.compute_engines.dag.node import DAGNode
from feast.infra.compute_engines.feature_builder import FeatureBuilder


class _SentinelNode(DAGNode):
    def execute(self, context):  # pragma: no cover - never executed here
        raise NotImplementedError


class _RecordingBuilder(FeatureBuilder):
    """FeatureBuilder double that records which nodes ``_build`` wires up."""

    supports_online_tile_seeding = True

    def __init__(self, task):
        self.task = task
        self.nodes = []
        self.calls = []

    def _record(self, label, inputs=None):
        self.calls.append(label)
        return _SentinelNode(label, inputs=inputs)

    def build_source_node(self, view):
        return self._record("source")

    def build_aggregation_node(self, view, input_node):
        return self._record("aggregation", [input_node])

    def build_join_node(self, view, input_nodes):
        return self._record("join", input_nodes)

    def build_filter_node(self, view, input_node):
        return self._record("filter", [input_node])

    def build_dedup_node(self, view, input_node):
        return self._record("dedup", [input_node])

    def build_transformation_node(self, view, input_nodes):
        return self._record("transform", input_nodes)

    def build_output_nodes(self, view, final_node):
        return self._record("output", [final_node])

    def build_validation_node(self, view, input_node):
        return self._record("validate", [input_node])

    def build_tile_seed_node(self, view, input_node):
        return self._record("seed", [input_node])


def _view(*, online=True, offline=False, enable_tiling=True, aggregations=True):
    aggs = [SimpleNamespace(time_window=timedelta(hours=1))] if aggregations else []
    return SimpleNamespace(
        name="v",
        data_source=object(),
        online=online,
        offline=offline,
        enable_tiling=enable_tiling,
        aggregations=aggs,
        feature_transformation=None,
        enable_validation=False,
        online_config=SimpleNamespace(max_length=None),
    )


def _materialize_task(view):
    now = datetime.now(timezone.utc)
    return MaterializationTask(
        project="p",
        feature_view=view,
        start_time=now - timedelta(days=1),
        end_time=now,
        only_latest=True,
    )


def test_tiled_online_only_view_seeds_and_skips_aggregation():
    view = _view(online=True, offline=False)
    builder = _RecordingBuilder(_materialize_task(view))
    builder._build(view, None)
    assert "seed" in builder.calls
    # Online-only: the finalized-window aggregation is skipped.
    assert "aggregation" not in builder.calls


def test_tiled_online_and_offline_view_seeds_and_aggregates():
    view = _view(online=True, offline=True)
    builder = _RecordingBuilder(_materialize_task(view))
    builder._build(view, None)
    # Offline retrieval still needs the finalized-window aggregation.
    assert "seed" in builder.calls
    assert "aggregation" in builder.calls


def test_non_tiling_view_does_not_seed():
    view = _view(enable_tiling=False)
    builder = _RecordingBuilder(_materialize_task(view))
    builder._build(view, None)
    assert "seed" not in builder.calls
    assert "aggregation" in builder.calls


def test_offline_only_tiling_view_does_not_seed():
    view = _view(online=False, offline=True)
    builder = _RecordingBuilder(_materialize_task(view))
    builder._build(view, None)
    assert "seed" not in builder.calls
    assert "aggregation" in builder.calls


def test_engine_without_seeding_support_does_not_seed():
    view = _view(online=True)
    builder = _RecordingBuilder(_materialize_task(view))
    builder.supports_online_tile_seeding = False
    builder._build(view, None)
    assert "seed" not in builder.calls


def test_historical_retrieval_does_not_seed():
    view = _view(online=True)
    task = HistoricalRetrievalTask(
        project="p",
        entity_df="",
        feature_view=view,
        full_feature_name=False,
        registry=None,  # type: ignore[arg-type]
    )
    builder = _RecordingBuilder(task)
    builder._build(view, None)
    assert "seed" not in builder.calls
    assert "aggregation" in builder.calls


def _task_with_range(view, start, end):
    return MaterializationTask(
        project="p",
        feature_view=view,
        start_time=start,
        end_time=end,
        only_latest=True,
    )


def test_tiling_source_start_widens_incremental_to_full_window():
    # An incremental delta start inside the window is widened back to
    # end - max_window, so each generation is a complete active-window snapshot
    # and no earlier in-window interval is stranded under an older generation.
    view = _view()  # one 1h aggregation
    now = datetime.now(timezone.utc)
    builder = _RecordingBuilder(
        _task_with_range(view, now - timedelta(minutes=10), now)
    )
    assert builder._tiling_source_start(view, now - timedelta(minutes=10)) == (
        now - timedelta(hours=1)
    )


def test_tiling_source_start_does_not_narrow_wider_range():
    # A full materialize already reaching further back than the window is left
    # as-is.
    view = _view()
    now = datetime.now(timezone.utc)
    builder = _RecordingBuilder(_task_with_range(view, now - timedelta(days=1), now))
    assert builder._tiling_source_start(view, now - timedelta(days=1)) == (
        now - timedelta(days=1)
    )


def test_tiling_source_start_noop_for_non_tiling_view():
    view = _view(enable_tiling=False)
    now = datetime.now(timezone.utc)
    start = now - timedelta(minutes=10)
    builder = _RecordingBuilder(_task_with_range(view, start, now))
    assert builder._tiling_source_start(view, start) == start
