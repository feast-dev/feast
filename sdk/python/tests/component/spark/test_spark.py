import os
from datetime import datetime
from unittest.mock import MagicMock, patch

import pandas as pd
import pyarrow as pa
import pytest
from pyspark.sql.pandas.types import from_arrow_schema

from feast.entity import Entity
from feast.feature_view import FeatureView, Field
from feast.infra.data_sources.contrib.iceberg_catalog.iceberg_source import (
    IcebergSource,
)
from feast.infra.offline_stores.contrib.spark_offline_store import spark as spark_module
from feast.infra.offline_stores.contrib.spark_offline_store.spark import (
    SparkOfflineStore,
    SparkOfflineStoreConfig,
    SparkRetrievalJob,
)
from feast.infra.offline_stores.contrib.spark_offline_store.spark_source import (
    SparkSource,
)
from feast.infra.offline_stores.file_source import FileSource
from feast.infra.offline_stores.offline_store import RetrievalJob, RetrievalMetadata
from feast.on_demand_feature_view import on_demand_feature_view
from feast.repo_config import RepoConfig
from feast.types import Bytes, Float32, Float64, ValueType


@pytest.mark.parametrize("empty", [False, True])
def test_register_iceberg_source_preserves_arrow_values_and_schema(
    spark_session, empty
):
    schema = pa.schema(
        [pa.field("id", pa.int64(), nullable=False), pa.field("count", pa.int32())]
    )
    rows = [{"id": 1, "count": 2}, {"id": 2, "count": None}]
    table = pa.concat_tables(
        [pa.Table.from_pylist(rows[:1], schema), pa.Table.from_pylist(rows[1:], schema)]
    )
    if empty:
        table = table.slice(0, 0)
        rows = []
    source = IcebergSource(warehouse="test", namespace="test", table="arrow_input")
    iceberg_table = MagicMock()
    iceberg_table.scan.return_value.to_arrow.return_value = table
    view_name = "iceberg_tmp_arrow_input"
    try:
        with patch.object(
            spark_module, "_load_pyiceberg_table", return_value=iceberg_table
        ):
            spark_module._register_iceberg_source_as_temp_view(
                spark_session, source, MagicMock()
            )
        result = spark_session.table(view_name)
        assert result.schema == from_arrow_schema(schema)
        assert [row.asDict() for row in result.orderBy("id").collect()] == rows
    finally:
        spark_session.catalog.dropTempView(view_name)


@patch(
    "feast.infra.offline_stores.contrib.spark_offline_store.spark.get_spark_session_or_start_new_with_repoconfig"
)
def test_pull_latest_from_table_with_nested_timestamp_or_query(mock_get_spark_session):
    mock_spark_session = MagicMock()
    mock_get_spark_session.return_value = mock_spark_session

    test_repo_config = RepoConfig(
        project="test_project",
        registry="test_registry",
        provider="local",
        offline_store=SparkOfflineStoreConfig(type="spark"),
    )

    test_data_source = SparkSource(
        name="test_nested_batch_source",
        description="test_nested_batch_source",
        table="offline_store_database_name.offline_store_table_name",
        timestamp_field="nested_timestamp",
        field_mapping={
            "event_header.event_published_datetime_utc": "nested_timestamp",
        },
    )

    # Define the parameters for the method
    join_key_columns = ["key1", "key2"]
    feature_name_columns = ["feature1", "feature2"]
    timestamp_field = "event_header.event_published_datetime_utc"
    created_timestamp_column = "created_timestamp"
    start_date = datetime(2021, 1, 1)
    end_date = datetime(2021, 1, 2)

    # Call the method
    retrieval_job = SparkOfflineStore.pull_latest_from_table_or_query(
        config=test_repo_config,
        data_source=test_data_source,
        join_key_columns=join_key_columns,
        feature_name_columns=feature_name_columns,
        timestamp_field=timestamp_field,
        created_timestamp_column=created_timestamp_column,
        start_date=start_date,
        end_date=end_date,
    )

    expected_query = """SELECT
                    key1, key2, feature1, feature2, nested_timestamp, created_timestamp
                    
                FROM (
                    SELECT key1, key2, feature1, feature2, event_header.event_published_datetime_utc AS nested_timestamp, created_timestamp,
                    ROW_NUMBER() OVER(PARTITION BY key1, key2 ORDER BY event_header.event_published_datetime_utc DESC, created_timestamp DESC) AS feast_row_
                    FROM `offline_store_database_name`.`offline_store_table_name` t1
                    WHERE event_header.event_published_datetime_utc BETWEEN TIMESTAMP('2021-01-01 00:00:00.000000') AND TIMESTAMP('2021-01-02 00:00:00.000000')
                ) t2
                WHERE feast_row_ = 1"""  # noqa: W293

    assert isinstance(retrieval_job, RetrievalJob)
    assert retrieval_job.query.strip() == expected_query.strip()


@patch(
    "feast.infra.offline_stores.contrib.spark_offline_store.spark.get_spark_session_or_start_new_with_repoconfig"
)
def test_pull_latest_from_table_with_nested_timestamp_or_query_and_date_partition_column_set(
    mock_get_spark_session,
):
    mock_spark_session = MagicMock()
    mock_get_spark_session.return_value = mock_spark_session

    test_repo_config = RepoConfig(
        project="test_project",
        registry="test_registry",
        provider="local",
        offline_store=SparkOfflineStoreConfig(type="spark"),
    )

    test_data_source = SparkSource(
        name="test_nested_batch_source",
        description="test_nested_batch_source",
        table="offline_store_database_name.offline_store_table_name",
        timestamp_field="nested_timestamp",
        field_mapping={
            "event_header.event_published_datetime_utc": "nested_timestamp",
        },
        date_partition_column="effective_date",
    )

    # Define the parameters for the method
    join_key_columns = ["key1", "key2"]
    feature_name_columns = ["feature1", "feature2"]
    timestamp_field = "event_header.event_published_datetime_utc"
    created_timestamp_column = "created_timestamp"
    start_date = datetime(2021, 1, 1)
    end_date = datetime(2021, 1, 2)

    # Call the method
    retrieval_job = SparkOfflineStore.pull_latest_from_table_or_query(
        config=test_repo_config,
        data_source=test_data_source,
        join_key_columns=join_key_columns,
        feature_name_columns=feature_name_columns,
        timestamp_field=timestamp_field,
        created_timestamp_column=created_timestamp_column,
        start_date=start_date,
        end_date=end_date,
    )

    expected_query = """SELECT
                    key1, key2, feature1, feature2, nested_timestamp, created_timestamp
                    
                FROM (
                    SELECT key1, key2, feature1, feature2, event_header.event_published_datetime_utc AS nested_timestamp, created_timestamp,
                    ROW_NUMBER() OVER(PARTITION BY key1, key2 ORDER BY event_header.event_published_datetime_utc DESC, created_timestamp DESC) AS feast_row_
                    FROM `offline_store_database_name`.`offline_store_table_name` t1
                    WHERE event_header.event_published_datetime_utc BETWEEN TIMESTAMP('2021-01-01 00:00:00.000000') AND TIMESTAMP('2021-01-02 00:00:00.000000') AND effective_date >= '2021-01-01' AND effective_date <= '2021-01-02' 
                ) t2
                WHERE feast_row_ = 1"""  # noqa: W293, W291

    assert isinstance(retrieval_job, RetrievalJob)
    assert retrieval_job.query.strip() == expected_query.strip()


@patch(
    "feast.infra.offline_stores.contrib.spark_offline_store.spark.get_spark_session_or_start_new_with_repoconfig"
)
def test_pull_latest_from_table_without_nested_timestamp_or_query(
    mock_get_spark_session,
):
    mock_spark_session = MagicMock()
    mock_get_spark_session.return_value = mock_spark_session

    test_repo_config = RepoConfig(
        project="test_project",
        registry="test_registry",
        provider="local",
        offline_store=SparkOfflineStoreConfig(type="spark"),
    )

    test_data_source = SparkSource(
        name="test_batch_source",
        description="test_nested_batch_source",
        table="offline_store_database_name.offline_store_table_name",
        timestamp_field="event_published_datetime_utc",
    )

    # Define the parameters for the method
    join_key_columns = ["key1", "key2"]
    feature_name_columns = ["feature1", "feature2"]
    timestamp_field = "event_published_datetime_utc"
    created_timestamp_column = "created_timestamp"
    start_date = datetime(2021, 1, 1)
    end_date = datetime(2021, 1, 2)

    # Call the method
    retrieval_job = SparkOfflineStore.pull_latest_from_table_or_query(
        config=test_repo_config,
        data_source=test_data_source,
        join_key_columns=join_key_columns,
        feature_name_columns=feature_name_columns,
        timestamp_field=timestamp_field,
        created_timestamp_column=created_timestamp_column,
        start_date=start_date,
        end_date=end_date,
    )

    expected_query = """SELECT
                    key1, key2, feature1, feature2, event_published_datetime_utc, created_timestamp
                    
                FROM (
                    SELECT key1, key2, feature1, feature2, event_published_datetime_utc, created_timestamp,
                    ROW_NUMBER() OVER(PARTITION BY key1, key2 ORDER BY event_published_datetime_utc DESC, created_timestamp DESC) AS feast_row_
                    FROM `offline_store_database_name`.`offline_store_table_name` t1
                    WHERE event_published_datetime_utc BETWEEN TIMESTAMP('2021-01-01 00:00:00.000000') AND TIMESTAMP('2021-01-02 00:00:00.000000')
                ) t2
                WHERE feast_row_ = 1"""  # noqa: W293

    assert isinstance(retrieval_job, RetrievalJob)
    assert retrieval_job.query.strip() == expected_query.strip()


@patch(
    "feast.infra.offline_stores.contrib.spark_offline_store.spark.get_spark_session_or_start_new_with_repoconfig"
)
def test_pull_latest_from_table_without_nested_timestamp_or_query_and_date_partition_column_set(
    mock_get_spark_session,
):
    mock_spark_session = MagicMock()
    mock_get_spark_session.return_value = mock_spark_session

    test_repo_config = RepoConfig(
        project="test_project",
        registry="test_registry",
        provider="local",
        offline_store=SparkOfflineStoreConfig(type="spark"),
    )

    test_data_source = SparkSource(
        name="test_batch_source",
        description="test_nested_batch_source",
        table="offline_store_database_name.offline_store_table_name",
        timestamp_field="event_published_datetime_utc",
        date_partition_column="effective_date",
    )

    # Define the parameters for the method
    join_key_columns = ["key1", "key2"]
    feature_name_columns = ["feature1", "feature2"]
    timestamp_field = "event_published_datetime_utc"
    created_timestamp_column = "created_timestamp"
    start_date = datetime(2021, 1, 1)
    end_date = datetime(2021, 1, 2)

    # Call the method
    retrieval_job = SparkOfflineStore.pull_latest_from_table_or_query(
        config=test_repo_config,
        data_source=test_data_source,
        join_key_columns=join_key_columns,
        feature_name_columns=feature_name_columns,
        timestamp_field=timestamp_field,
        created_timestamp_column=created_timestamp_column,
        start_date=start_date,
        end_date=end_date,
    )

    expected_query = """SELECT
                    key1, key2, feature1, feature2, event_published_datetime_utc, created_timestamp
                    
                FROM (
                    SELECT key1, key2, feature1, feature2, event_published_datetime_utc, created_timestamp,
                    ROW_NUMBER() OVER(PARTITION BY key1, key2 ORDER BY event_published_datetime_utc DESC, created_timestamp DESC) AS feast_row_
                    FROM `offline_store_database_name`.`offline_store_table_name` t1
                    WHERE event_published_datetime_utc BETWEEN TIMESTAMP('2021-01-01 00:00:00.000000') AND TIMESTAMP('2021-01-02 00:00:00.000000') AND effective_date >= '2021-01-01' AND effective_date <= '2021-01-02' 
                ) t2
                WHERE feast_row_ = 1"""  # noqa: W293, W291

    assert isinstance(retrieval_job, RetrievalJob)
    assert retrieval_job.query.strip() == expected_query.strip()


@patch(
    "feast.infra.offline_stores.contrib.spark_offline_store.spark.get_spark_session_or_start_new_with_repoconfig"
)
def test_get_historical_features(mock_get_spark_session):
    mock_spark_session = MagicMock()
    mock_get_spark_session.return_value = mock_spark_session

    test_repo_config = RepoConfig(
        project="test_project",
        registry="test_registry",
        provider="local",
        offline_store=SparkOfflineStoreConfig(type="spark"),
    )

    test_data_source1 = SparkSource(
        name="test_nested_batch_source1",
        description="test_nested_batch_source",
        table="offline_store_database_name.offline_store_table_name1",
        timestamp_field="nested_timestamp",
        field_mapping={
            "event_header.event_published_datetime_utc": "nested_timestamp",
        },
        date_partition_column="effective_date",
        date_partition_column_format="%Y%m%d",
    )

    test_data_source2 = SparkSource(
        name="test_nested_batch_source2",
        description="test_nested_batch_source",
        table="offline_store_database_name.offline_store_table_name2",
        timestamp_field="nested_timestamp",
        field_mapping={
            "event_header.event_published_datetime_utc": "nested_timestamp",
        },
        date_partition_column="effective_date",
    )

    test_feature_view1 = FeatureView(
        name="test_feature_view1",
        entities=_mock_entity(),
        schema=[
            Field(name="feature1", dtype=Float32),
        ],
        source=test_data_source1,
    )

    test_feature_view2 = FeatureView(
        name="test_feature_view2",
        entities=_mock_entity(),
        schema=[
            Field(name="feature2", dtype=Float32),
        ],
        source=test_data_source2,
    )

    # Create a DataFrame with the required event_timestamp column
    entity_df = pd.DataFrame(
        {"event_timestamp": [datetime(2021, 1, 1)], "driver_id": [1]}
    )

    mock_registry = MagicMock()
    retrieval_job = SparkOfflineStore.get_historical_features(
        config=test_repo_config,
        feature_views=[test_feature_view2, test_feature_view1],
        feature_refs=["test_feature_view2:feature2", "test_feature_view1:feature1"],
        entity_df=entity_df,
        registry=mock_registry,
        project="test_project",
    )
    query = retrieval_job.query.strip()

    assert "effective_date <= '2021-01-01'" in query
    assert "effective_date <= '20210101'" in query


def _mock_entity():
    return [
        Entity(
            name="driver_id",
            join_keys=["driver_id"],
            description="Driver ID",
            value_type=ValueType.INT64,
        )
    ]


@patch(
    "feast.infra.offline_stores.contrib.spark_offline_store.spark.get_spark_session_or_start_new_with_repoconfig"
)
def test_get_historical_features_non_entity_with_date_range(mock_get_spark_session):
    mock_spark_session = MagicMock()
    # Return a DataFrame for any sql call; last call is used by RetrievalJob
    final_df = MagicMock()
    expected_pdf = pd.DataFrame([{"feature1": 1.0, "feature2": 2.0}])
    final_df.toPandas.return_value = expected_pdf
    mock_spark_session.sql.return_value = final_df
    mock_get_spark_session.return_value = mock_spark_session

    test_repo_config = RepoConfig(
        project="test_project",
        registry="test_registry",
        provider="local",
        offline_store=SparkOfflineStoreConfig(type="spark"),
    )

    test_data_source1 = SparkSource(
        name="test_nested_batch_source1",
        description="test_nested_batch_source",
        table="offline_store_database_name.offline_store_table_name1",
        timestamp_field="nested_timestamp",
        field_mapping={
            "event_header.event_published_datetime_utc": "nested_timestamp",
        },
        date_partition_column="effective_date",
        date_partition_column_format="%Y%m%d",
    )

    test_data_source2 = SparkSource(
        name="test_nested_batch_source2",
        description="test_nested_batch_source",
        table="offline_store_database_name.offline_store_table_name2",
        timestamp_field="nested_timestamp",
        field_mapping={
            "event_header.event_published_datetime_utc": "nested_timestamp",
        },
        date_partition_column="effective_date",
    )

    test_feature_view1 = FeatureView(
        name="test_feature_view1",
        entities=_mock_entity(),
        schema=[
            Field(name="feature1", dtype=Float32),
        ],
        source=test_data_source1,
    )

    test_feature_view2 = FeatureView(
        name="test_feature_view2",
        entities=_mock_entity(),
        schema=[
            Field(name="feature2", dtype=Float32),
        ],
        source=test_data_source2,
    )

    mock_registry = MagicMock()
    start_date = datetime(2021, 1, 1)
    end_date = datetime(2021, 1, 2)
    retrieval_job = SparkOfflineStore.get_historical_features(
        config=test_repo_config,
        feature_views=[test_feature_view2, test_feature_view1],
        feature_refs=["test_feature_view2:feature2", "test_feature_view1:feature1"],
        entity_df=None,
        registry=mock_registry,
        project="test_project",
        start_date=start_date,
        end_date=end_date,
    )

    # Verify query bounded by end_date correctly in both date formats from the two sources
    query = retrieval_job.query
    assert "effective_date <= '2021-01-02'" in query
    assert "effective_date <= '20210102'" in query

    # Verify data: the mocked Spark DataFrame flows through to Pandas
    pdf = retrieval_job._to_df_internal()
    assert pdf.equals(expected_pdf)


@patch(
    "feast.infra.offline_stores.contrib.spark_offline_store.spark.get_spark_session_or_start_new_with_repoconfig"
)
def test_get_historical_features_non_entity_with_only_end_date(mock_get_spark_session):
    mock_spark_session = MagicMock()
    final_df = MagicMock()
    expected_pdf = pd.DataFrame([{"feature1": 10.0, "feature2": 20.0}])
    final_df.toPandas.return_value = expected_pdf
    mock_spark_session.sql.return_value = final_df
    mock_get_spark_session.return_value = mock_spark_session

    test_repo_config = RepoConfig(
        project="test_project",
        registry="test_registry",
        provider="local",
        offline_store=SparkOfflineStoreConfig(type="spark"),
    )

    test_data_source1 = SparkSource(
        name="test_nested_batch_source1",
        description="test_nested_batch_source",
        table="offline_store_database_name.offline_store_table_name1",
        timestamp_field="nested_timestamp",
        field_mapping={
            "event_header.event_published_datetime_utc": "nested_timestamp",
        },
        date_partition_column="effective_date",
        date_partition_column_format="%Y%m%d",
    )

    test_data_source2 = SparkSource(
        name="test_nested_batch_source2",
        description="test_nested_batch_source",
        table="offline_store_database_name.offline_store_table_name2",
        timestamp_field="nested_timestamp",
        field_mapping={
            "event_header.event_published_datetime_utc": "nested_timestamp",
        },
        date_partition_column="effective_date",
    )

    test_feature_view1 = FeatureView(
        name="test_feature_view1",
        entities=_mock_entity(),
        schema=[
            Field(name="feature1", dtype=Float32),
        ],
        source=test_data_source1,
    )

    test_feature_view2 = FeatureView(
        name="test_feature_view2",
        entities=_mock_entity(),
        schema=[
            Field(name="feature2", dtype=Float32),
        ],
        source=test_data_source2,
    )

    mock_registry = MagicMock()
    end_date = datetime(2021, 1, 2)
    retrieval_job = SparkOfflineStore.get_historical_features(
        config=test_repo_config,
        feature_views=[test_feature_view2, test_feature_view1],
        feature_refs=["test_feature_view2:feature2", "test_feature_view1:feature1"],
        entity_df=None,
        registry=mock_registry,
        project="test_project",
        end_date=end_date,
    )

    # Verify query bounded by end_date correctly for both sources
    query = retrieval_job.query
    assert "effective_date <= '2021-01-02'" in query
    assert "effective_date <= '20210102'" in query

    # Verify data: mocked DataFrame flows to Pandas
    pdf = retrieval_job._to_df_internal()
    assert pdf.equals(expected_pdf)


def test_to_arrow_uses_staging_when_enabled(monkeypatch, tmp_path):
    repo_config = RepoConfig(
        project="test_project",
        registry="test_registry",
        provider="local",
        offline_store=SparkOfflineStoreConfig(
            type="spark",
            staging_location=str(tmp_path),
        ),
    )

    job = SparkRetrievalJob(
        spark_session=MagicMock(),
        query="select 1",
        full_feature_names=False,
        config=repo_config,
    )

    expected_table = pa.table({"a": [1]})
    dataset_mock = MagicMock()

    monkeypatch.setattr(
        job, "to_remote_storage", MagicMock(return_value=["file:///test.parquet"])
    )
    monkeypatch.setattr(
        spark_module.ds, "dataset", MagicMock(return_value=dataset_mock)
    )
    dataset_mock.to_table.return_value = expected_table

    result = job._to_arrow_internal()

    job.to_remote_storage.assert_called_once()
    spark_module.ds.dataset.assert_called_once_with(
        ["/test.parquet"], format="parquet", filesystem=None
    )
    assert result.equals(expected_table)


def test_to_arrow_normalizes_local_staging_paths(monkeypatch, tmp_path):
    repo_config = RepoConfig(
        project="test_project",
        registry="test_registry",
        provider="local",
        offline_store=SparkOfflineStoreConfig(
            type="spark",
            staging_location=str(tmp_path / "local"),
        ),
    )

    job = SparkRetrievalJob(
        spark_session=MagicMock(),
        query="select 1",
        full_feature_names=False,
        config=repo_config,
    )

    expected_table = pa.table({"a": [1]})
    dataset_mock = MagicMock()

    raw_path = os.path.join(str(tmp_path), "staged.parquet")
    monkeypatch.setattr(job, "to_remote_storage", MagicMock(return_value=[raw_path]))
    monkeypatch.setattr(
        spark_module.ds, "dataset", MagicMock(return_value=dataset_mock)
    )
    dataset_mock.to_table.return_value = expected_table

    result = job._to_arrow_internal()

    job.to_remote_storage.assert_called_once()
    spark_module.ds.dataset.assert_called_once_with(
        [raw_path], format="parquet", filesystem=None
    )
    assert result.equals(expected_table)


def test_to_arrow_falls_back_to_pandas_when_staging_disabled(monkeypatch):
    repo_config = RepoConfig(
        project="test_project",
        registry="test_registry",
        provider="local",
        offline_store=SparkOfflineStoreConfig(
            type="spark",
            staging_location=None,
        ),
    )

    job = SparkRetrievalJob(
        spark_session=MagicMock(),
        query="select 1",
        full_feature_names=False,
        config=repo_config,
    )

    pdf = pd.DataFrame({"a": [1]})
    monkeypatch.setattr(job, "_to_df_internal", MagicMock(return_value=pdf))
    monkeypatch.setattr(
        job, "to_remote_storage", MagicMock(side_effect=AssertionError("not called"))
    )

    result = job._to_arrow_internal()

    assert result.equals(pa.Table.from_pandas(pdf))


@patch("feast.infra.utils.aws_utils.list_s3_files")
def test_to_remote_storage_lists_with_s3_scheme(mock_list_s3_files):
    spark_df = MagicMock()
    spark_df.write.parquet = MagicMock()
    spark_session = MagicMock()
    spark_session.sql.return_value = spark_df

    mock_list_s3_files.return_value = ["s3://bucket/prefix/file.parquet"]

    repo_config = RepoConfig(
        project="test_project",
        registry="test_registry",
        provider="local",
        offline_store=SparkOfflineStoreConfig(
            type="spark",
            staging_location="s3://bucket/prefix",
            region="us-west-2",
        ),
    )

    job = SparkRetrievalJob(
        spark_session=spark_session,
        query="select 1",
        full_feature_names=False,
        config=repo_config,
    )

    result = job.to_remote_storage()

    assert spark_df.write.parquet.call_args[0][0].startswith("s3a://bucket/prefix")
    assert mock_list_s3_files.call_args[0][1].startswith("s3://bucket/prefix")
    assert result == mock_list_s3_files.return_value


@patch("feast.infra.offline_stores.contrib.spark_offline_store.spark._list_gcs_files")
def test_to_remote_storage_lists_with_gcs_scheme(mock_list_gcs_files):
    spark_df = MagicMock()
    spark_df.write.parquet = MagicMock()
    spark_session = MagicMock()
    spark_session.sql.return_value = spark_df

    mock_list_gcs_files.return_value = ["gs://bucket/prefix/file.parquet"]

    repo_config = RepoConfig(
        project="test_project",
        registry="test_registry",
        provider="local",
        offline_store=SparkOfflineStoreConfig(
            type="spark",
            staging_location="gs://bucket/prefix",
        ),
    )

    job = SparkRetrievalJob(
        spark_session=spark_session,
        query="select 1",
        full_feature_names=False,
        config=repo_config,
    )

    result = job.to_remote_storage()

    assert spark_df.write.parquet.call_args[0][0].startswith("gs://bucket/prefix")
    mock_list_gcs_files.assert_called_once()
    assert result == mock_list_gcs_files.return_value


@patch("feast.infra.offline_stores.contrib.spark_offline_store.spark._list_azure_files")
def test_to_remote_storage_lists_with_azure_scheme(mock_list_azure_files):
    spark_df = MagicMock()
    spark_df.write.parquet = MagicMock()
    spark_session = MagicMock()
    spark_session.sql.return_value = spark_df

    mock_list_azure_files.return_value = [
        "wasbs://container@account.blob.core.windows.net/path/file.parquet"
    ]

    repo_config = RepoConfig(
        project="test_project",
        registry="test_registry",
        provider="local",
        offline_store=SparkOfflineStoreConfig(
            type="spark",
            staging_location="wasbs://container@account.blob.core.windows.net/path",
        ),
    )

    job = SparkRetrievalJob(
        spark_session=spark_session,
        query="select 1",
        full_feature_names=False,
        config=repo_config,
    )

    result = job.to_remote_storage()

    assert spark_df.write.parquet.call_args[0][0].startswith(
        "wasbs://container@account.blob.core.windows.net/path"
    )
    mock_list_azure_files.assert_called_once()
    assert result == mock_list_azure_files.return_value


def test_to_spark_df_applies_odfvs(spark_session):
    driver_stats = FeatureView(
        name="driver_stats",
        entities=_mock_entity(),
        schema=[Field(name="conv_rate", dtype=Float64)],
        source=FileSource(
            path="driver_stats.parquet", timestamp_field="event_timestamp"
        ),
    )

    @on_demand_feature_view(
        sources=[driver_stats],
        schema=[
            Field(name="conv_rate_x2", dtype=Float64),
            Field(name="conv_rate_x3", dtype=Float64),
            Field(name="conv_rate_bytes", dtype=Bytes),
        ],
        mode="pandas",
    )
    def conv_rate_odfv(inputs: pd.DataFrame) -> pd.DataFrame:
        df = pd.DataFrame()
        df["conv_rate_x2"] = inputs["conv_rate"] * 2
        df["conv_rate_x3"] = inputs["conv_rate"] * 3
        df["conv_rate_bytes"] = inputs["conv_rate"].astype(str).str.encode("utf-8")
        return df

    spark_session.createDataFrame(
        pd.DataFrame(
            {
                "driver_id": [1, 2],
                "event_timestamp": [datetime(2021, 1, 1)] * 2,
                "conv_rate": [0.5, 0.25],
            }
        )
    ).repartition(2).createOrReplaceTempView("odfv_input")

    # The alias must reach the executors, where the ODFV is rebuilt from its proto.
    job = SparkRetrievalJob(
        spark_session=spark_session,
        query="select * from odfv_input",
        full_feature_names=True,
        config=RepoConfig(
            project="test_project",
            registry="test_registry",
            provider="local",
            offline_store=SparkOfflineStoreConfig(type="spark"),
        ),
        on_demand_feature_views=[conv_rate_odfv.with_name("rates")],
        metadata=RetrievalMetadata(
            features=[
                "driver_stats:conv_rate",
                "rates:conv_rate_x2",
                "rates:conv_rate_bytes",
            ],
            keys=["driver_id"],
        ),
    )

    try:
        result = job.to_spark_df().drop("event_timestamp")
        assert [row.asDict() for row in result.orderBy("driver_id").collect()] == [
            {
                "driver_id": 1,
                "conv_rate": 0.5,
                "rates__conv_rate_x2": 1.0,
                "rates__conv_rate_bytes": b"0.5",
            },
            {
                "driver_id": 2,
                "conv_rate": 0.25,
                "rates__conv_rate_x2": 0.5,
                "rates__conv_rate_bytes": b"0.25",
            },
        ]
    finally:
        spark_session.catalog.dropTempView("odfv_input")
