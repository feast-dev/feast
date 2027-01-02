"""Known dataset, expected metrics and assertions for the monitoring compute tests."""

import statistics
from typing import Any, Dict

import pytest

# ---------------------------------------------------------------------------
# Golden dataset: known values with hand-computable statistics
# ---------------------------------------------------------------------------

NUMERIC_VALUES = [1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0, 10.0]
NUMERIC_WITH_NULLS = [1.0, None, 3.0, None, 5.0, None, 7.0, None, 9.0, None]
CATEGORICAL_VALUES = ["a", "b", "a", "c", "a", "b", "d", "a", "b", "c"]

ROW_COUNT = len(NUMERIC_VALUES)
NON_NULL_VALUES = [v for v in NUMERIC_WITH_NULLS if v is not None]


def expected_numeric_stats():
    """Hand-computed expected values for NUMERIC_VALUES = [1..10]."""
    vals = NUMERIC_VALUES
    return {
        "row_count": 10,
        "null_count": 0,
        "null_rate": 0.0,
        "mean": 5.5,
        "stddev": statistics.stdev(vals),  # sample stddev ≈ 3.0277
        "min_val": 1.0,
        "max_val": 10.0,
        "p50": 5.5,
        "p75": 7.75,
        "p90": 9.1,
        "p95": 9.55,
        "p99": 9.91,
    }


def expected_numeric_with_nulls_stats():
    """Hand-computed expected values for NUMERIC_WITH_NULLS."""
    vals = NON_NULL_VALUES  # [1, 3, 5, 7, 9]
    return {
        "row_count": 10,
        "null_count": 5,
        "null_rate": 0.5,
        "mean": 5.0,
        "stddev": statistics.stdev(vals),  # sample stddev ≈ 3.1623
        "min_val": 1.0,
        "max_val": 9.0,
    }


def expected_categorical_stats():
    """Expected values for CATEGORICAL_VALUES."""
    return {
        "row_count": 10,
        "null_count": 0,
        "null_rate": 0.0,
        "unique_count": 4,
        "top_value": "a",
        "top_count": 4,
    }


# ---------------------------------------------------------------------------
# Shared assertions: validate any backend's numeric/categorical result
# ---------------------------------------------------------------------------


def assert_numeric_correctness(
    result: Dict[str, Any], expected: Dict, label: str, approx_percentiles: bool = False
):
    """Assert that a numeric result from any backend matches expected values."""
    assert result["feature_type"] == "numeric", f"{label}: wrong feature_type"
    assert result["row_count"] == expected["row_count"], f"{label}: wrong row_count"
    assert result["null_count"] == expected["null_count"], f"{label}: wrong null_count"
    assert result["null_rate"] == pytest.approx(expected["null_rate"], abs=1e-6), (
        f"{label}: wrong null_rate"
    )
    assert result["mean"] == pytest.approx(expected["mean"], abs=1e-4), (
        f"{label}: wrong mean"
    )
    assert result["stddev"] == pytest.approx(expected["stddev"], abs=0.05), (
        f"{label}: wrong stddev"
    )
    assert result["min_val"] == pytest.approx(expected["min_val"], abs=1e-6), (
        f"{label}: wrong min_val"
    )
    assert result["max_val"] == pytest.approx(expected["max_val"], abs=1e-6), (
        f"{label}: wrong max_val"
    )

    if "p50" in expected and not approx_percentiles:
        assert result["p50"] == pytest.approx(expected["p50"], abs=0.5), (
            f"{label}: wrong p50"
        )
        assert result["p75"] == pytest.approx(expected["p75"], abs=0.5), (
            f"{label}: wrong p75"
        )
        assert result["p90"] == pytest.approx(expected["p90"], abs=0.5), (
            f"{label}: wrong p90"
        )

    # Percentile ordering is always enforced
    assert result["p50"] <= result["p75"], f"{label}: p50 > p75"
    assert result["p75"] <= result["p90"], f"{label}: p75 > p90"
    assert result["p90"] <= result["p95"], f"{label}: p90 > p95"
    assert result["p95"] <= result["p99"], f"{label}: p95 > p99"
    assert result["p50"] >= result["min_val"], f"{label}: p50 < min"
    assert result["p99"] <= result["max_val"], f"{label}: p99 > max"


def assert_histogram_correctness(
    result: Dict[str, Any], label: str, expected_bins: int = 5
):
    """Assert that a numeric histogram has consistent structure and totals."""
    hist = result.get("histogram")
    assert hist is not None, f"{label}: histogram is None"
    assert len(hist["counts"]) == expected_bins, f"{label}: wrong number of bins"
    assert len(hist["bins"]) == expected_bins + 1, f"{label}: wrong number of bin edges"
    total = sum(hist["counts"])
    non_null = result["row_count"] - result["null_count"]
    assert total == non_null, f"{label}: histogram total {total} != non_null {non_null}"
    assert hist["bins"][0] <= result["min_val"], f"{label}: first bin edge > min_val"
    assert hist["bins"][-1] >= result["max_val"], f"{label}: last bin edge < max_val"


def assert_categorical_correctness(result: Dict[str, Any], expected: Dict, label: str):
    """Assert that a categorical result from any backend matches expected values."""
    assert result["feature_type"] == "categorical", f"{label}: wrong feature_type"
    assert result["row_count"] == expected["row_count"], f"{label}: wrong row_count"
    assert result["null_count"] == expected["null_count"], f"{label}: wrong null_count"
    assert result["null_rate"] == pytest.approx(expected["null_rate"], abs=1e-6), (
        f"{label}: wrong null_rate"
    )

    hist = result["histogram"]
    assert hist is not None, f"{label}: histogram is None"
    assert hist["unique_count"] == expected["unique_count"], (
        f"{label}: wrong unique_count"
    )

    top_entry = hist["values"][0]
    assert top_entry["value"] == expected["top_value"], f"{label}: wrong top value"
    assert top_entry["count"] == expected["top_count"], f"{label}: wrong top count"

    total = sum(e["count"] for e in hist["values"]) + hist["other_count"]
    expected_total = expected["row_count"] - expected["null_count"]
    assert total == expected_total, (
        f"{label}: categorical total {total} != expected {expected_total}"
    )
