from datetime import datetime

import pytest
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from feast.infra.offline_stores.contrib.spark_offline_store.spark import (
    _spark_sql_categorical_stats,
    _spark_sql_numeric_stats,
)
from tests.utils.monitoring_golden import (
    CATEGORICAL_VALUES,
    NUMERIC_VALUES,
    NUMERIC_WITH_NULLS,
    ROW_COUNT,
    assert_categorical_correctness,
    assert_numeric_correctness,
    expected_categorical_stats,
    expected_numeric_stats,
    expected_numeric_with_nulls_stats,
)


class TestSparkComputeCorrectness:
    """Test Spark SQL helpers produce correct metric values."""

    @pytest.fixture(autouse=True)
    def setup_spark(self, spark_session):
        self.spark = spark_session
        schema = StructType(
            [
                StructField("event_timestamp", TimestampType(), False),
                StructField("numeric_col", DoubleType(), True),
                StructField("numeric_with_nulls", DoubleType(), True),
                StructField("categorical_col", StringType(), True),
                StructField("categorical_all_nulls", StringType(), True),
            ]
        )

        ts = datetime(2025, 1, 15, 12, 0, 0)
        rows = [
            (ts, NUMERIC_VALUES[i], NUMERIC_WITH_NULLS[i], CATEGORICAL_VALUES[i], None)
            for i in range(ROW_COUNT)
        ]
        df = self.spark.createDataFrame(rows, schema)
        df.createOrReplaceTempView("feast_test_monitoring")

        yield
        self.spark.sql("DROP VIEW IF EXISTS feast_test_monitoring")

    def test_numeric_stats(self):
        results = _spark_sql_numeric_stats(
            self.spark,
            "feast_test_monitoring",
            ["numeric_col"],
            "1=1",
            histogram_bins=5,
        )

        assert len(results) == 1
        expected = expected_numeric_stats()
        assert_numeric_correctness(
            results[0],
            expected,
            "spark_numeric",
            approx_percentiles=True,
        )
        assert results[0]["histogram"] is not None
        assert sum(results[0]["histogram"]["counts"]) == 10

    def test_numeric_stats_with_nulls(self):
        results = _spark_sql_numeric_stats(
            self.spark,
            "feast_test_monitoring",
            ["numeric_with_nulls"],
            "1=1",
            histogram_bins=5,
        )

        expected = expected_numeric_with_nulls_stats()
        assert_numeric_correctness(
            results[0],
            expected,
            "spark_numeric_nulls",
            approx_percentiles=True,
        )

    def test_categorical_stats(self):
        result = _spark_sql_categorical_stats(
            self.spark,
            "feast_test_monitoring",
            "categorical_col",
            "1=1",
            top_n=10,
        )

        expected = expected_categorical_stats()
        assert_categorical_correctness(result, expected, "spark_categorical")

    def test_numeric_multiple_features(self):
        results = _spark_sql_numeric_stats(
            self.spark,
            "feast_test_monitoring",
            ["numeric_col", "numeric_with_nulls"],
            "1=1",
            histogram_bins=5,
        )

        assert len(results) == 2
        assert results[0]["mean"] == pytest.approx(5.5, abs=1e-4)
        assert results[1]["mean"] == pytest.approx(5.0, abs=1e-4)

    def test_categorical_top_n_truncation(self):
        result = _spark_sql_categorical_stats(
            self.spark,
            "feast_test_monitoring",
            "categorical_col",
            "1=1",
            top_n=2,
        )

        assert len(result["histogram"]["values"]) == 2
        assert result["histogram"]["other_count"] > 0
        total = (
            sum(e["count"] for e in result["histogram"]["values"])
            + result["histogram"]["other_count"]
        )
        assert total == 10

    def test_categorical_all_nulls(self):
        result = _spark_sql_categorical_stats(
            self.spark,
            "feast_test_monitoring",
            "categorical_all_nulls",
            "1=1",
            top_n=10,
        )

        assert result["row_count"] == 10
        assert result["null_count"] == 10
        assert result["null_rate"] == 1.0
        assert result["histogram"]["unique_count"] == 0
        assert result["histogram"]["values"] == []
        assert result["histogram"]["other_count"] == 0
