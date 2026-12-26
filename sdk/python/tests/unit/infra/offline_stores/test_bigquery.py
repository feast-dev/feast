import re
from datetime import datetime, timezone
from unittest.mock import Mock, patch

import pandas as pd
import pyarrow
import pytest
from google.api_core.exceptions import PreconditionFailed

from feast.infra.offline_stores.bigquery import (
    BigQueryOfflineStore,
    BigQueryOfflineStoreConfig,
    BigQueryRetrievalJob,
    _bq_ensure_monitoring_tables,
    _set_table_expiration,
)
from feast.infra.offline_stores.bigquery_source import BigQuerySource
from feast.infra.online_stores.sqlite import SqliteOnlineStoreConfig
from feast.monitoring.monitoring_utils import (
    MON_TABLE_FEATURE,
    MON_TABLE_FEATURE_SERVICE,
    MON_TABLE_FEATURE_VIEW,
    MON_TABLE_JOB,
)
from feast.repo_config import RepoConfig


@pytest.fixture
def pandas_dataframe():
    return pd.DataFrame(
        data={
            "key": [1, 2, 3],
            "value": ["a", None, "c"],
        }
    )


@pytest.fixture
def big_query_result(pandas_dataframe):
    class BigQueryResult:
        def to_dataframe(self, **kwargs):
            return pandas_dataframe

        def to_arrow(self, **kwargs):
            return pyarrow.Table.from_pandas(pandas_dataframe)

        def exception(self, timeout=None):
            return None

    return BigQueryResult()


class TestBigQueryRetrievalJob:
    query = "SELECT * FROM bigquery"
    client = Mock()
    retrieval_job = BigQueryRetrievalJob(
        query=query,
        client=client,
        config=RepoConfig(
            registry="gs://ml-test/repo/registry.db",
            project="test",
            provider="gcp",
            online_store=SqliteOnlineStoreConfig(type="sqlite"),
            offline_store=BigQueryOfflineStoreConfig(type="bigquery", dataset="feast"),
        ),
        full_feature_names=True,
        on_demand_feature_views=[],
    )

    def test_to_sql(self):
        assert self.retrieval_job.to_sql() == self.query

    def test_to_df(self, big_query_result, pandas_dataframe):
        self.client.query.return_value = big_query_result
        actual = self.retrieval_job.to_df()
        pd.testing.assert_frame_equal(actual, pandas_dataframe)

    def test_to_df_timeout(self, big_query_result):
        self.client.query.return_value = big_query_result
        with patch.object(self.retrieval_job, "_execute_query"):
            self.retrieval_job.to_df(timeout=30)
            self.retrieval_job._execute_query.assert_called_once_with(
                query=self.query, timeout=30
            )

    def test_to_arrow(self, big_query_result, pandas_dataframe):
        self.client.query.return_value = big_query_result
        actual = self.retrieval_job.to_arrow()
        pd.testing.assert_frame_equal(actual.to_pandas(), pandas_dataframe)

    def test_to_arrow_timeout(self, big_query_result):
        self.client.query.return_value = big_query_result
        with patch.object(self.retrieval_job, "_execute_query"):
            self.retrieval_job.to_arrow(timeout=30)
            self.retrieval_job._execute_query.assert_called_once_with(
                query=self.query, timeout=30
            )


@patch("feast.infra.offline_stores.bigquery._get_bigquery_client")
def test_pull_latest_from_table_or_query_partition_pruning(mock_get_bigquery_client):
    mock_get_bigquery_client.return_value = Mock()
    test_repo_config = RepoConfig(
        registry="gs://ml-test/repo/registry.db",
        project="test",
        provider="gcp",
        online_store=SqliteOnlineStoreConfig(type="sqlite"),
        offline_store=BigQueryOfflineStoreConfig(type="bigquery", dataset="feast"),
    )
    test_data_source = BigQuerySource(
        table="project:dataset.table",
        timestamp_field="event_timestamp",
        date_partition_column="partition_date",
    )
    retrieval_job = BigQueryOfflineStore.pull_latest_from_table_or_query(
        config=test_repo_config,
        data_source=test_data_source,
        join_key_columns=["driver_id"],
        feature_name_columns=["feature1"],
        timestamp_field="event_timestamp",
        created_timestamp_column=None,
        start_date=datetime(2021, 1, 1, tzinfo=timezone.utc),
        end_date=datetime(2021, 1, 2, tzinfo=timezone.utc),
    )
    actual_query = retrieval_job.to_sql()
    assert (
        "event_timestamp BETWEEN TIMESTAMP('2021-01-01T00:00:00+00:00') AND TIMESTAMP('2021-01-02T00:00:00+00:00')"
        in actual_query
    )
    assert "partition_date >= '2021-01-01'" in actual_query
    assert "partition_date <= '2021-01-02'" in actual_query


@patch("feast.infra.offline_stores.bigquery._get_bigquery_client")
def test_pull_all_from_table_or_query_partition_pruning(mock_get_bigquery_client):
    mock_get_bigquery_client.return_value = Mock()
    test_repo_config = RepoConfig(
        registry="gs://ml-test/repo/registry.db",
        project="test",
        provider="gcp",
        online_store=SqliteOnlineStoreConfig(type="sqlite"),
        offline_store=BigQueryOfflineStoreConfig(type="bigquery", dataset="feast"),
    )
    test_data_source = BigQuerySource(
        table="project:dataset.table",
        timestamp_field="event_timestamp",
        date_partition_column="partition_date",
    )
    retrieval_job = BigQueryOfflineStore.pull_all_from_table_or_query(
        config=test_repo_config,
        data_source=test_data_source,
        join_key_columns=["driver_id"],
        feature_name_columns=["feature1"],
        timestamp_field="event_timestamp",
        start_date=datetime(2021, 1, 1, tzinfo=timezone.utc),
        end_date=datetime(2021, 1, 2, tzinfo=timezone.utc),
    )
    actual_query = retrieval_job.to_sql()
    assert (
        "event_timestamp BETWEEN TIMESTAMP('2021-01-01T00:00:00+00:00') AND TIMESTAMP('2021-01-02T00:00:00+00:00')"
        in actual_query
    )
    assert "partition_date >= '2021-01-01'" in actual_query
    assert "partition_date <= '2021-01-02'" in actual_query


@patch("feast.infra.offline_stores.bigquery._get_bigquery_client")
def test_pull_all_empty_feature_columns_selects_all(mock_get_bigquery_client):
    """BatchFeatureView pandas/python UDF mode passes an empty feature list to
    signal "read all source columns" (FeatureBuilder.get_column_info)."""
    mock_get_bigquery_client.return_value = Mock()
    test_repo_config = RepoConfig(
        registry="gs://ml-test/repo/registry.db",
        project="test",
        provider="gcp",
        online_store=SqliteOnlineStoreConfig(type="sqlite"),
        offline_store=BigQueryOfflineStoreConfig(type="bigquery", dataset="feast"),
    )
    test_data_source = BigQuerySource(
        table="project:dataset.table",
        timestamp_field="event_timestamp",
    )
    retrieval_job = BigQueryOfflineStore.pull_all_from_table_or_query(
        config=test_repo_config,
        data_source=test_data_source,
        join_key_columns=["driver_id"],
        feature_name_columns=[],
        timestamp_field="event_timestamp",
        start_date=datetime(2021, 1, 1, tzinfo=timezone.utc),
        end_date=datetime(2021, 1, 2, tzinfo=timezone.utc),
    )
    actual_query = retrieval_job.to_sql()
    normalized = " ".join(actual_query.split())
    assert "SELECT * FROM" in normalized
    assert "`driver_id`" not in normalized.split("FROM")[0]


@patch("feast.infra.offline_stores.bigquery._get_bigquery_client")
def test_pull_latest_empty_feature_columns_selects_all(mock_get_bigquery_client):
    """BatchFeatureView pandas/python UDF mode passes an empty feature list to
    signal "read all source columns" (FeatureBuilder.get_column_info)."""
    mock_get_bigquery_client.return_value = Mock()
    test_repo_config = RepoConfig(
        registry="gs://ml-test/repo/registry.db",
        project="test",
        provider="gcp",
        online_store=SqliteOnlineStoreConfig(type="sqlite"),
        offline_store=BigQueryOfflineStoreConfig(type="bigquery", dataset="feast"),
    )
    test_data_source = BigQuerySource(
        table="project:dataset.table",
        timestamp_field="event_timestamp",
    )
    retrieval_job = BigQueryOfflineStore.pull_latest_from_table_or_query(
        config=test_repo_config,
        data_source=test_data_source,
        join_key_columns=["driver_id"],
        feature_name_columns=[],
        timestamp_field="event_timestamp",
        created_timestamp_column=None,
        start_date=datetime(2021, 1, 1, tzinfo=timezone.utc),
        end_date=datetime(2021, 1, 2, tzinfo=timezone.utc),
    )
    actual_query = retrieval_job.to_sql()
    normalized = " ".join(actual_query.split())
    assert "SELECT * EXCEPT(_feast_row)" in normalized
    assert "SELECT *, ROW_NUMBER()" in normalized


@patch("feast.infra.offline_stores.bigquery._get_bigquery_client")
def test_pull_latest_date_type_timestamp_field(mock_get_bigquery_client):
    mock_get_bigquery_client.return_value = Mock()
    test_repo_config = RepoConfig(
        registry="gs://ml-test/repo/registry.db",
        project="test",
        provider="gcp",
        online_store=SqliteOnlineStoreConfig(type="sqlite"),
        offline_store=BigQueryOfflineStoreConfig(type="bigquery", dataset="feast"),
    )
    test_data_source = BigQuerySource(
        table="project:dataset.table",
        timestamp_field="event_date",
        timestamp_field_type="DATE",
    )
    retrieval_job = BigQueryOfflineStore.pull_latest_from_table_or_query(
        config=test_repo_config,
        data_source=test_data_source,
        join_key_columns=["driver_id"],
        feature_name_columns=["feature1"],
        timestamp_field="event_date",
        created_timestamp_column=None,
        start_date=datetime(2021, 1, 1, tzinfo=timezone.utc),
        end_date=datetime(2021, 1, 2, tzinfo=timezone.utc),
    )
    actual_query = retrieval_job.to_sql()
    assert (
        "event_date BETWEEN DATE('2021-01-01') AND DATE('2021-01-02')" in actual_query
    )
    assert "TIMESTAMP(" not in actual_query


@patch("feast.infra.offline_stores.bigquery._get_bigquery_client")
def test_pull_all_date_type_timestamp_field(mock_get_bigquery_client):
    mock_get_bigquery_client.return_value = Mock()
    test_repo_config = RepoConfig(
        registry="gs://ml-test/repo/registry.db",
        project="test",
        provider="gcp",
        online_store=SqliteOnlineStoreConfig(type="sqlite"),
        offline_store=BigQueryOfflineStoreConfig(type="bigquery", dataset="feast"),
    )
    test_data_source = BigQuerySource(
        table="project:dataset.table",
        timestamp_field="event_date",
        timestamp_field_type="DATE",
    )
    retrieval_job = BigQueryOfflineStore.pull_all_from_table_or_query(
        config=test_repo_config,
        data_source=test_data_source,
        join_key_columns=["driver_id"],
        feature_name_columns=["feature1"],
        timestamp_field="event_date",
        start_date=datetime(2021, 1, 1, tzinfo=timezone.utc),
        end_date=datetime(2021, 1, 2, tzinfo=timezone.utc),
    )
    actual_query = retrieval_job.to_sql()
    assert (
        "event_date BETWEEN DATE('2021-01-01') AND DATE('2021-01-02')" in actual_query
    )
    assert "TIMESTAMP(" not in actual_query


@patch("feast.infra.offline_stores.bigquery._get_bigquery_client")
def test_pull_latest_date_type_with_partition_column(mock_get_bigquery_client):
    mock_get_bigquery_client.return_value = Mock()
    test_repo_config = RepoConfig(
        registry="gs://ml-test/repo/registry.db",
        project="test",
        provider="gcp",
        online_store=SqliteOnlineStoreConfig(type="sqlite"),
        offline_store=BigQueryOfflineStoreConfig(type="bigquery", dataset="feast"),
    )
    test_data_source = BigQuerySource(
        table="project:dataset.table",
        timestamp_field="event_date",
        timestamp_field_type="DATE",
        date_partition_column="_PARTITIONDATE",
    )
    retrieval_job = BigQueryOfflineStore.pull_latest_from_table_or_query(
        config=test_repo_config,
        data_source=test_data_source,
        join_key_columns=["driver_id"],
        feature_name_columns=["feature1"],
        timestamp_field="event_date",
        created_timestamp_column=None,
        start_date=datetime(2021, 1, 1, tzinfo=timezone.utc),
        end_date=datetime(2021, 1, 2, tzinfo=timezone.utc),
    )
    actual_query = retrieval_job.to_sql()
    assert "DATE('2021-01-01')" in actual_query
    assert "DATE('2021-01-02')" in actual_query
    assert "_PARTITIONDATE >= '2021-01-01'" in actual_query
    assert "_PARTITIONDATE <= '2021-01-02'" in actual_query


class TestSetTableExpiration:
    def test_succeeds_on_first_attempt(self):
        client = Mock()
        table = Mock()
        client.get_table.return_value = table
        client.update_table.return_value = table

        result = _set_table_expiration(client, "project.dataset.table")

        assert result is table
        client.get_table.assert_called_once_with(table="project.dataset.table")
        client.update_table.assert_called_once_with(table, ["expires"])

    def test_retries_on_stale_etag_then_succeeds(self):
        """
        Simulates the race where `update_table`'s conditional PATCH is rejected
        because the table's etag changed after `get_table` fetched it (e.g. BigQuery
        still finalizing the table's metadata right after the upload job completed).
        A refetched table should be retried against until it succeeds.
        """
        client = Mock()
        stale_table = Mock(name="stale_table")
        fresh_table = Mock(name="fresh_table")
        client.get_table.side_effect = [stale_table, fresh_table]
        client.update_table.side_effect = [
            PreconditionFailed("did not meet condition IF_MATCH"),
            fresh_table,
        ]

        result = _set_table_expiration(client, "project.dataset.table")

        assert result is fresh_table
        assert client.get_table.call_count == 2
        assert client.update_table.call_count == 2
        # The retry must act on the refetched table, not the stale one that
        # triggered the PreconditionFailed.
        client.update_table.assert_called_with(fresh_table, ["expires"])

    def test_gives_up_after_max_attempts(self):
        client = Mock()
        client.get_table.return_value = Mock()
        client.update_table.side_effect = PreconditionFailed(
            "did not meet condition IF_MATCH"
        )

        with pytest.raises(PreconditionFailed):
            _set_table_expiration(client, "project.dataset.table")

        assert client.update_table.call_count == 5


def test_bigquery_source_date_type_proto_roundtrip():
    source = BigQuerySource(
        table="project:dataset.table",
        timestamp_field="event_date",
        timestamp_field_type="DATE",
        date_partition_column="_PARTITIONDATE",
    )
    proto = source.to_proto()
    restored = BigQuerySource.from_proto(proto)
    assert restored.timestamp_field_type == "DATE"
    assert restored.date_partition_column == "_PARTITIONDATE"
    assert restored.timestamp_field == "event_date"
    assert source == restored


class TestBigQuerySourceGetTableQueryString:
    def test_table_only(self):
        source = BigQuerySource(
            name="test",
            table="project.dataset.table",
            timestamp_field="ts",
        )
        assert source.get_table_query_string() == "`project.dataset.table`"

    def test_query_only(self):
        source = BigQuerySource(
            name="test",
            query="SELECT * FROM `project.dataset.table` WHERE active = TRUE",
            timestamp_field="ts",
        )
        assert (
            source.get_table_query_string()
            == "(SELECT * FROM `project.dataset.table` WHERE active = TRUE)"
        )

    def test_both_table_and_query_prefers_query(self):
        """When both table and query are set, query takes priority for reads."""
        query = (
            "SELECT * FROM `project.dataset.table`"
            " QUALIFY ROW_NUMBER() OVER (PARTITION BY entity_id, event_time) = 1"
        )
        source = BigQuerySource(
            name="test",
            table="project.dataset.table",
            query=query,
            timestamp_field="ts",
        )
        result = source.get_table_query_string()
        assert result.startswith("(")
        assert "QUALIFY" in result
        assert result != "`project.dataset.table`"

    def test_table_property_unaffected_by_query_priority(self):
        """The .table property is still accessible for write paths."""
        source = BigQuerySource(
            name="test",
            table="project.dataset.write_target",
            query="SELECT * FROM `project.dataset.write_target` WHERE deduped",
            timestamp_field="ts",
        )
        assert source.table == "project.dataset.write_target"


class TestOfflineWriteBatch:
    @patch("feast.infra.offline_stores.bigquery._get_bigquery_client")
    def test_offline_write_batch_enables_list_inference(self, mock_get_client):
        """LoadJobConfig must set parquet_options.enable_list_inference = True
        so that BigQuery correctly interprets PyArrow list columns from parquet.
        """
        from unittest.mock import MagicMock

        source = BigQuerySource(
            name="test",
            table="project.dataset.table",
            timestamp_field="ts",
        )
        fv = MagicMock()
        fv.batch_source = source

        pa_schema = pyarrow.schema(
            [
                pyarrow.field("entity_id", pyarrow.string()),
                pyarrow.field("tags", pyarrow.list_(pyarrow.string())),
                pyarrow.field("ts", pyarrow.timestamp("us", tz="UTC")),
            ]
        )
        pa_table = pyarrow.table(
            {
                "entity_id": ["e1"],
                "tags": [["a", "b"]],
                "ts": [datetime(2024, 1, 1, tzinfo=timezone.utc)],
            },
            schema=pa_schema,
        )

        mock_client = MagicMock()
        mock_get_client.return_value = mock_client
        mock_client.load_table_from_file.return_value = MagicMock()

        config = RepoConfig(
            registry="gs://test/registry.db",
            project="test",
            provider="gcp",
            offline_store=BigQueryOfflineStoreConfig(project_id="test-project"),
            online_store=SqliteOnlineStoreConfig(),
        )

        with patch(
            "feast.infra.offline_stores.offline_utils.get_pyarrow_schema_from_batch_source",
            return_value=(pa_schema, pa_table.column_names),
        ):
            BigQueryOfflineStore.offline_write_batch(
                config=config,
                feature_view=fv,
                table=pa_table,
                progress=None,
            )

        call_kwargs = mock_client.load_table_from_file.call_args
        job_config = call_kwargs[1]["job_config"]
        assert job_config.parquet_options is not None
        assert job_config.parquet_options.enable_list_inference is True


@patch("feast.infra.offline_stores.bigquery._get_bigquery_client")
def test_ensure_monitoring_tables_primary_key_inside_column_list(
    mock_get_bigquery_client,
):
    """BigQuery only accepts table constraints inside the table element list.

    ``CREATE TABLE t (...) PRIMARY KEY (...) NOT ENFORCED`` is rejected at parse
    time, so each PRIMARY KEY clause must come before the closing parenthesis.
    """
    mock_client = Mock()
    mock_get_bigquery_client.return_value = mock_client
    test_repo_config = RepoConfig(
        registry="gs://ml-test/repo/registry.db",
        project="test",
        provider="gcp",
        online_store=SqliteOnlineStoreConfig(type="sqlite"),
        offline_store=BigQueryOfflineStoreConfig(
            type="bigquery", project_id="my-project", dataset="my_dataset"
        ),
    )

    _bq_ensure_monitoring_tables(test_repo_config)

    create_ddls = [
        call.args[0]
        for call in mock_client.query.call_args_list
        if "CREATE TABLE" in call.args[0]
    ]
    created_tables = {
        re.search(r"`my-project\.my_dataset\.(\w+)`", ddl).group(1)
        for ddl in create_ddls
    }
    assert created_tables == {
        MON_TABLE_FEATURE,
        MON_TABLE_FEATURE_VIEW,
        MON_TABLE_FEATURE_SERVICE,
        MON_TABLE_JOB,
    }
    for ddl in create_ddls:
        statement = ddl.strip()
        assert statement.endswith(")"), (
            f"Nothing may follow the table element list:\n{ddl}"
        )
        element_list = statement[statement.index("(") + 1 : -1]
        assert re.search(r"PRIMARY KEY \([^)]*\) NOT ENFORCED\s*$", element_list), (
            f"PRIMARY KEY ... NOT ENFORCED must be inside the element list:\n{ddl}"
        )
