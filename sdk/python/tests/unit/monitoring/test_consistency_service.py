"""Unit tests for online/offline consistency comparison logic.

These cover the pure comparison helpers in
``feast.monitoring.consistency_service`` with no feature store or offline
store dependency.
"""

import itertools
import json
import math
from collections.abc import Set as AbstractSet
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

from feast.monitoring.consistency_service import (
    BOTH_NULL,
    MATCH,
    MISMATCH,
    ONLINE_NULL_OFFLINE_PRESENT,
    ONLINE_PRESENT_OFFLINE_NULL,
    ConsistencyService,
    classify_cell,
    collect_divergences,
    compare_feature_column,
    status_label,
    summarize_overall,
)
from feast.protos.feast.serving.ServingService_pb2 import FieldStatus

PRESENT = int(FieldStatus.PRESENT)
NULL_VALUE = int(FieldStatus.NULL_VALUE)
NOT_FOUND = int(FieldStatus.NOT_FOUND)
OUTSIDE_MAX_AGE = int(FieldStatus.OUTSIDE_MAX_AGE)

REL = 1e-6
ABS = 1e-6


class TestClassifyCell:
    def test_exact_numeric_match(self):
        assert classify_cell(1.0, PRESENT, 1.0, REL, ABS) == MATCH

    def test_numeric_within_tolerance_matches(self):
        assert classify_cell(1.0, PRESENT, 1.0 + 1e-9, REL, ABS) == MATCH

    def test_numeric_outside_tolerance_mismatches(self):
        assert classify_cell(1.0, PRESENT, 1.5, REL, ABS) == MISMATCH

    def test_string_match_and_mismatch(self):
        assert classify_cell("a", PRESENT, "a", REL, ABS) == MATCH
        assert classify_cell("a", PRESENT, "b", REL, ABS) == MISMATCH

    def test_bool_is_not_treated_as_int(self):
        # True == 1 numerically, but booleans compare as booleans here.
        assert classify_cell(True, PRESENT, True, REL, ABS) == MATCH
        assert classify_cell(True, PRESENT, False, REL, ABS) == MISMATCH

    def test_embedding_sequence_match(self):
        assert (
            classify_cell([0.1, 0.2, 0.3], PRESENT, [0.1, 0.2, 0.3], REL, ABS) == MATCH
        )

    def test_embedding_sequence_mismatch_on_value(self):
        assert classify_cell([0.1, 0.2], PRESENT, [0.1, 0.9], REL, ABS) == MISMATCH

    def test_embedding_sequence_mismatch_on_length(self):
        assert classify_cell([0.1, 0.2], PRESENT, [0.1], REL, ABS) == MISMATCH

    def test_both_null(self):
        assert classify_cell(None, NULL_VALUE, None, REL, ABS) == BOTH_NULL

    def test_online_null_offline_present_via_status(self):
        # The TTL silent-null failure mode: serving returned stale/missing,
        # but the offline store shows a real value existed.
        assert (
            classify_cell(None, OUTSIDE_MAX_AGE, 42.0, REL, ABS)
            == ONLINE_NULL_OFFLINE_PRESENT
        )
        assert (
            classify_cell(None, NOT_FOUND, 42.0, REL, ABS)
            == ONLINE_NULL_OFFLINE_PRESENT
        )

    def test_online_null_by_value_even_if_status_present(self):
        assert (
            classify_cell(None, PRESENT, 42.0, REL, ABS) == ONLINE_NULL_OFFLINE_PRESENT
        )

    def test_online_null_when_status_missing(self):
        assert (
            classify_cell(float("nan"), None, 42.0, REL, ABS)
            == ONLINE_NULL_OFFLINE_PRESENT
        )

    def test_online_present_offline_null(self):
        assert (
            classify_cell(42.0, PRESENT, None, REL, ABS) == ONLINE_PRESENT_OFFLINE_NULL
        )

    def test_empty_sequence_is_a_value_not_null(self):
        # An empty embedding is a real value, not a missing one.
        assert classify_cell([], PRESENT, [], REL, ABS) == MATCH
        assert classify_cell([], PRESENT, None, REL, ABS) == ONLINE_PRESENT_OFFLINE_NULL

    def test_mapping_values_are_compared_not_only_keys(self):
        # Same keys with different values must mismatch (list(dict) only yields keys).
        assert (
            classify_cell({"score": 0.1}, PRESENT, {"score": 999.0}, REL, ABS)
            == MISMATCH
        )
        # Key order should not matter and nested floats should respect tolerance.
        assert (
            classify_cell(
                {"a": 1.0, "b": 2.0},
                PRESENT,
                {"b": 2.0 + 1e-9, "a": 1.0},
                REL,
                ABS,
            )
            == MATCH
        )
        # Nested mappings and float32 arrays should compare recursively.
        assert (
            classify_cell(
                {"nested": {"vec": [0.1, 0.2]}},
                PRESENT,
                {"nested": {"vec": np.array([0.1, 0.2], dtype=np.float32)}},
                1e-5,
                1e-5,
            )
            == MATCH
        )
        assert classify_cell({"a": 1}, PRESENT, ["a"], REL, ABS) == MISMATCH
        assert classify_cell({}, PRESENT, {}, REL, ABS) == MATCH
        assert classify_cell({}, PRESENT, None, REL, ABS) == ONLINE_PRESENT_OFFLINE_NULL

    def test_set_comparison_is_order_independent_and_tolerance_aware(self):
        assert classify_cell({"a", "b"}, PRESENT, {"b", "a"}, REL, ABS) == MATCH
        assert classify_cell({1.0, 2.0}, PRESENT, {2.0 + 1e-9, 1.0}, REL, ABS) == MATCH
        assert classify_cell({1.0, 2.0}, PRESENT, {1.0, 3.0}, REL, ABS) == MISMATCH
        assert classify_cell({True}, PRESENT, {1}, REL, ABS) == MISMATCH
        assert classify_cell({1, 2}, PRESENT, [1, 2], REL, ABS) == MISMATCH
        assert classify_cell(set(), PRESENT, set(), REL, ABS) == MATCH
        assert (
            classify_cell(set(), PRESENT, None, REL, ABS) == ONLINE_PRESENT_OFFLINE_NULL
        )

    def test_set_comparison_with_overlapping_tolerances_is_order_independent(self):
        class _OrderedSet(AbstractSet):
            def __init__(self, items):
                self._items = tuple(items)

            def __contains__(self, item):
                return item in self._items

            def __iter__(self):
                return iter(self._items)

            def __len__(self):
                return len(self._items)

        # Plain sets with overlapping tolerance windows.
        assert classify_cell({0.0, 1.0}, PRESENT, {-0.6, 0.6}, 0.0, 0.7) == MATCH
        assert (
            classify_cell({0.0, 0.5, 1.0}, PRESENT, {0.5, 1.0, 1.5}, 0.0, 0.6) == MATCH
        )

        # Every iteration order must produce the same result, even when a greedy
        # first-match choice (e.g. 0.0 -> 0.6) would strand another element.
        for left_order in itertools.permutations((0.0, 1.0)):
            for right_order in itertools.permutations((-0.6, 0.6)):
                assert (
                    classify_cell(
                        _OrderedSet(left_order),
                        PRESENT,
                        _OrderedSet(right_order),
                        0.0,
                        0.7,
                    )
                    == MATCH
                )

        # 3-element chain requiring multi-step augmentation (0.5 -> 0.5 greedy
        # choice would strand 0.0 or 1.0).
        for left_order in itertools.permutations((0.0, 0.5, 1.0)):
            for right_order in itertools.permutations((0.5, 1.0, 1.5)):
                assert (
                    classify_cell(
                        _OrderedSet(left_order),
                        PRESENT,
                        _OrderedSet(right_order),
                        0.0,
                        0.6,
                    )
                    == MATCH
                )

        # Overlapping ranges with no complete one-to-one pairing must mismatch
        # under every iteration order.
        for left_order in itertools.permutations((0.0, 0.1, 1.0)):
            for right_order in itertools.permutations((0.5, 5.0, 6.0)):
                assert (
                    classify_cell(
                        _OrderedSet(left_order),
                        PRESENT,
                        _OrderedSet(right_order),
                        0.0,
                        0.6,
                    )
                    == MISMATCH
                )

    def test_bool_does_not_match_numeric_and_supports_numpy_bool(self):
        assert classify_cell(True, PRESENT, 1, REL, ABS) == MISMATCH
        assert classify_cell(False, PRESENT, 0, REL, ABS) == MISMATCH
        assert classify_cell(np.bool_(True), PRESENT, True, REL, ABS) == MATCH
        assert classify_cell(np.bool_(True), PRESENT, 1, REL, ABS) == MISMATCH

    def test_numpy_numeric_scalars_and_embeddings_use_tolerance(self):
        assert classify_cell(np.float32(1.0), PRESENT, 1.0 + 1e-6, 1e-5, 1e-5) == MATCH
        assert (
            classify_cell(
                [1.0, 2.0],
                PRESENT,
                np.array([1.0 + 1e-6, 2.0], dtype=np.float32),
                1e-5,
                1e-5,
            )
            == MATCH
        )
        assert classify_cell(np.int64(42), PRESENT, 42.0 + 1e-9, REL, ABS) == MATCH
        assert (
            classify_cell(np.float32("nan"), PRESENT, 1.0, REL, ABS)
            == ONLINE_NULL_OFFLINE_PRESENT
        )
        assert (
            classify_cell(np.float32("nan"), PRESENT, float("nan"), REL, ABS)
            == BOTH_NULL
        )

    def test_sequence_vs_scalar_mismatches_without_raising(self):
        assert classify_cell(np.array([1.0, 2.0]), PRESENT, 1.0, REL, ABS) == MISMATCH
        assert classify_cell(1.0, PRESENT, np.array([1.0, 2.0]), REL, ABS) == MISMATCH


class TestCompareFeatureColumn:
    def test_counts_and_match_rate(self):
        online = [1.0, 2.0, None, 4.0, None]
        statuses = [PRESENT, PRESENT, OUTSIDE_MAX_AGE, PRESENT, NULL_VALUE]
        offline = [1.0, 9.0, 3.0, 4.0, None]

        result = compare_feature_column(online, statuses, offline, REL, ABS)

        assert result["total"] == 5
        assert result["matches"] == 2  # rows 0 and 3
        assert result["mismatches"] == 1  # row 1
        assert result["online_null_offline_present"] == 1  # row 2
        assert result["both_null"] == 1  # row 4
        assert result["online_present_offline_null"] == 0
        assert result["comparable"] == 3  # matches + mismatches
        assert result["null_divergence"] == 1
        assert result["match_rate"] == pytest.approx(2 / 3)

    def test_match_rate_none_when_nothing_comparable(self):
        result = compare_feature_column([None], [NULL_VALUE], [None], REL, ABS)
        assert result["comparable"] == 0
        assert result["match_rate"] is None

    def test_works_without_status_column(self):
        online = [1.0, 2.0, None]
        offline = [1.0, 2.5, 3.0]
        result = compare_feature_column(online, None, offline, REL, ABS)
        assert result["matches"] == 1
        assert result["mismatches"] == 1
        assert result["online_null_offline_present"] == 1

    def test_length_mismatch_raises(self):
        with pytest.raises(ValueError):
            compare_feature_column([1.0, 2.0], None, [1.0], REL, ABS)


class TestSummarizeOverall:
    def test_overall_score_is_matches_over_comparable(self):
        features = {
            "fv__a": compare_feature_column(
                [1.0, 2.0, 3.0], None, [1.0, 2.0, 9.0], REL, ABS
            ),  # 2 match, 1 mismatch -> comparable 3
            "fv__b": compare_feature_column(
                [1.0, None], [PRESENT, OUTSIDE_MAX_AGE], [1.0, 5.0], REL, ABS
            ),  # 1 match, 1 online_null_offline_present -> comparable 1
        }
        summary = summarize_overall(features)
        assert summary["total_comparable"] == 4
        assert summary["total_matches"] == 3
        assert summary["overall_consistency_score"] == pytest.approx(3 / 4)
        assert summary["total_null_divergence"] == 1

    def test_overall_score_none_when_no_comparable(self):
        features = {
            "fv__a": compare_feature_column([None], [NULL_VALUE], [None], REL, ABS),
        }
        summary = summarize_overall(features)
        assert summary["overall_consistency_score"] is None

    def test_tolerance_is_respected_in_summary(self):
        features = {
            "fv__a": compare_feature_column(
                [1.0], [PRESENT], [1.0 + 1e-12], rel_tol=1e-6, abs_tol=1e-6
            ),
        }
        summary = summarize_overall(features)
        assert summary["overall_consistency_score"] == pytest.approx(1.0)
        assert not math.isnan(summary["overall_consistency_score"])


# ---------------------------------------------------------------------------
# End-to-end orchestration test (mocked store/offline/replay boundaries)
# ---------------------------------------------------------------------------


def _mock_feature_service():
    feature = MagicMock()
    feature.name = "conv_rate"
    projection = MagicMock()
    projection.name_to_use.return_value = "driver_hourly_stats"
    projection.features = [feature]

    fs = MagicMock()
    fs.feature_view_projections = [projection]
    fs.logging_config = MagicMock()
    fs.logging_config.destination.to_data_source.return_value = MagicMock()
    return fs


def _log_schema():
    value = "driver_hourly_stats__conv_rate"
    return pa.schema(
        [
            pa.field("driver_id", pa.int64()),
            pa.field(value, pa.float64()),
            pa.field(f"{value}__status", pa.int32()),
            pa.field(f"{value}__timestamp", pa.timestamp("us", tz="UTC")),
            pa.field("__log_timestamp", pa.timestamp("us", tz="UTC")),
            pa.field("__log_date", pa.date32()),
            pa.field("__request_id", pa.string()),
        ]
    )


class TestStatusLabel:
    def test_known_statuses(self):
        assert status_label(OUTSIDE_MAX_AGE) == "ttl_expired"
        assert status_label(NOT_FOUND) == "missing_key"
        assert status_label(NULL_VALUE) == "null_value"
        assert status_label(PRESENT) == "present"

    def test_unknown_and_none(self):
        assert status_label(None) == "unknown"
        assert status_label(999) == "unknown"


class TestCollectDivergences:
    def _ctx(self, n):
        return [{"__request_id": f"r{i}", "driver_id": i} for i in range(n)]

    def test_matches_are_not_sampled(self):
        out = collect_divergences(
            online_values=[0.1, 0.2],
            online_statuses=[PRESENT, PRESENT],
            offline_values=[0.1, 0.2],
            contexts=self._ctx(2),
        )
        assert out["samples"] == []
        assert out["cause_breakdown"] == {}

    def test_value_mismatch_sample_carries_context_and_delta(self):
        out = collect_divergences(
            online_values=[0.9],
            online_statuses=[PRESENT],
            offline_values=[0.4],
            contexts=[{"__request_id": "r4", "driver_id": 4}],
        )
        assert out["cause_breakdown"] == {"value_mismatch": 1}
        (sample,) = out["samples"]
        assert sample["__request_id"] == "r4"
        assert sample["driver_id"] == 4
        assert sample["reason"] == "value_mismatch"
        assert sample["online"] == pytest.approx(0.9)
        assert sample["offline"] == pytest.approx(0.4)
        assert sample["delta"] == pytest.approx(0.5)

    def test_ttl_null_is_labeled_and_has_no_delta(self):
        out = collect_divergences(
            online_values=[None],
            online_statuses=[OUTSIDE_MAX_AGE],
            offline_values=[0.3],
            contexts=[{"__request_id": "r3"}],
        )
        assert out["cause_breakdown"] == {"ttl_expired": 1}
        (sample,) = out["samples"]
        assert sample["reason"] == "ttl_expired"
        assert sample["status"] == "ttl_expired"
        assert sample["online"] is None
        assert sample["delta"] is None

    def test_missing_key_vs_ttl_are_distinct_causes(self):
        out = collect_divergences(
            online_values=[None, None],
            online_statuses=[NOT_FOUND, OUTSIDE_MAX_AGE],
            offline_values=[0.3, 0.4],
            contexts=self._ctx(2),
        )
        assert out["cause_breakdown"] == {"missing_key": 1, "ttl_expired": 1}

    def test_samples_prioritize_mismatches_and_respect_limit(self):
        # 2 mismatches then 2 ttl-nulls; limit 3 keeps both mismatches first.
        out = collect_divergences(
            online_values=[0.9, 0.8, None, None],
            online_statuses=[PRESENT, PRESENT, OUTSIDE_MAX_AGE, OUTSIDE_MAX_AGE],
            offline_values=[0.1, 0.2, 0.3, 0.4],
            contexts=self._ctx(4),
            limit=3,
        )
        reasons = [s["reason"] for s in out["samples"]]
        assert reasons[:2] == ["value_mismatch", "value_mismatch"]
        assert len(out["samples"]) == 3
        # cause_breakdown counts ALL divergences, not just the 3 sampled.
        assert out["cause_breakdown"]["ttl_expired"] == 2

    def test_mapping_and_set_samples_preserve_structure_and_are_jsonable(self):
        out = collect_divergences(
            online_values=[{"score": np.float32(0.9), "tag": "a"}],
            online_statuses=[PRESENT],
            offline_values=[{"score": 0.1, "tag": "a"}],
            contexts=[{"__request_id": "r1"}],
        )
        assert out["cause_breakdown"] == {"value_mismatch": 1}
        (sample,) = out["samples"]
        assert isinstance(sample["online"], dict)
        assert sample["online"]["score"] == pytest.approx(0.9, rel=1e-5)
        assert sample["online"]["tag"] == "a"
        assert sample["offline"] == {"score": 0.1, "tag": "a"}
        json.dumps(out, allow_nan=False)

        set_out = collect_divergences(
            online_values=[{"a", "b"}],
            online_statuses=[PRESENT],
            offline_values=[{"a", "c"}],
            contexts=[{"__request_id": "r2"}],
        )
        assert set_out["cause_breakdown"] == {"value_mismatch": 1}
        (set_sample,) = set_out["samples"]
        assert isinstance(set_sample["online"], list)
        assert set(set_sample["online"]) == {"a", "b"}
        assert set(set_sample["offline"]) == {"a", "c"}
        json.dumps(set_out, allow_nan=False)

    def test_numpy_numeric_delta_is_computed(self):
        out = collect_divergences(
            online_values=[np.float32(0.9)],
            online_statuses=[PRESENT],
            offline_values=[np.float32(0.4)],
            contexts=[{"__request_id": "r1"}],
        )
        assert out["cause_breakdown"] == {"value_mismatch": 1}
        (sample,) = out["samples"]
        assert sample["delta"] == pytest.approx(0.5, rel=1e-5)
        json.dumps(out, allow_nan=False)


class TestComputeConsistencyOrchestration:
    """Exercises the full log-read -> replay -> compare glue with mocks."""

    def test_end_to_end_scoring_including_ttl_null(self):
        value = "driver_hourly_stats__conv_rate"
        ts = datetime(2025, 3, 26, tzinfo=timezone.utc)

        # Online serving logs: match, mismatch, and a TTL silent-null row.
        online_log = pa.table(
            {
                "driver_id": [1, 2, 3],
                value: [0.1, 0.5, None],
                f"{value}__status": [
                    int(FieldStatus.PRESENT),
                    int(FieldStatus.PRESENT),
                    int(FieldStatus.OUTSIDE_MAX_AGE),
                ],
                "__request_id": ["r1", "r2", "r3"],
                "__log_timestamp": [ts, ts, ts],
            }
        )

        # Offline replay: r2 diverges, r3 shows a value existed (TTL skew). The
        # per-row id (carried through the real retrieval as a passthrough
        # column) is what online and offline rows join on.
        offline_df = pd.DataFrame(
            {
                "__consistency_row_id": [0, 1, 2],
                "__request_id": ["r1", "r2", "r3"],
                value: [0.1, 0.9, 0.7],
            }
        )

        store = MagicMock()
        store.config.project = "test_project"
        store.get_feature_service.return_value = _mock_feature_service()

        offline_store = MagicMock()
        log_job = MagicMock()
        log_job.to_arrow.return_value = online_log
        offline_store.pull_all_from_table_or_query.return_value = log_job
        store._get_provider.return_value.offline_store = offline_store

        replay_job = MagicMock()
        replay_job.to_df.return_value = offline_df
        store.get_historical_features.return_value = replay_job

        with patch(
            "feast.monitoring.consistency_service.FeatureServiceLoggingSource"
        ) as mock_log_source:
            mock_log_source.return_value.get_schema.return_value = _log_schema()
            svc = ConsistencyService(store)
            result = svc.compute_consistency(feature_service_name="driver_service")

        assert result["status"] == "success"
        assert result["rows_compared"] == 3

        feat = result["features"][value]
        assert feat["matches"] == 1  # r1
        assert feat["mismatches"] == 1  # r2
        assert feat["online_null_offline_present"] == 1  # r3 (TTL silent null)
        assert feat["comparable"] == 2
        assert feat["match_rate"] == pytest.approx(0.5)

        assert result["overall_consistency_score"] == pytest.approx(0.5)
        assert result["total_null_divergence"] == 1

        # Drill-down: the mismatch and the TTL silent-null are both explained,
        # each sample traceable to its request id.
        assert feat["cause_breakdown"] == {"value_mismatch": 1, "ttl_expired": 1}
        by_request = {s["__request_id"]: s for s in feat["samples"]}
        assert by_request["r2"]["reason"] == "value_mismatch"
        assert by_request["r2"]["delta"] == pytest.approx(0.5 - 0.9)
        assert by_request["r3"]["reason"] == "ttl_expired"
        assert by_request["r3"]["online"] is None

        # Replay must use the logged timestamp as the point-in-time column.
        _, kwargs = store.get_historical_features.call_args
        entity_df = kwargs["entity_df"]
        assert "event_timestamp" in entity_df.columns
        assert "__request_id" in entity_df.columns
        assert kwargs["full_feature_names"] is True

    def test_skipped_when_no_logging_config(self):
        store = MagicMock()
        store.config.project = "p"
        fs = MagicMock()
        fs.logging_config = None
        store.get_feature_service.return_value = fs

        result = ConsistencyService(store).compute_consistency(
            feature_service_name="svc"
        )
        assert result["status"] == "skipped"
        assert "logging" in result["reason"]

    def test_skipped_when_no_logs_in_window(self):
        store = MagicMock()
        store.config.project = "p"
        store.get_feature_service.return_value = _mock_feature_service()

        offline_store = MagicMock()
        empty_job = MagicMock()
        empty_job.to_arrow.return_value = _log_schema().empty_table()
        offline_store.pull_all_from_table_or_query.return_value = empty_job
        store._get_provider.return_value.offline_store = offline_store

        with patch(
            "feast.monitoring.consistency_service.FeatureServiceLoggingSource"
        ) as mock_log_source:
            mock_log_source.return_value.get_schema.return_value = _log_schema()
            result = ConsistencyService(store).compute_consistency(
                feature_service_name="svc"
            )
        assert result["status"] == "skipped"
        assert "no serving logs" in result["reason"]

    def test_skipped_when_offline_store_cannot_read_logs(self):
        store = MagicMock()
        store.config.project = "p"
        store.get_feature_service.return_value = _mock_feature_service()

        offline_store = MagicMock()
        offline_store.pull_all_from_table_or_query.side_effect = NotImplementedError
        store._get_provider.return_value.offline_store = offline_store

        with patch(
            "feast.monitoring.consistency_service.FeatureServiceLoggingSource"
        ) as mock_log_source:
            mock_log_source.return_value.get_schema.return_value = _log_schema()
            result = ConsistencyService(store).compute_consistency(
                feature_service_name="svc"
            )
        assert result["status"] == "skipped"
        assert "pull_all_from_table_or_query" in result["reason"]
