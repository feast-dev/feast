import pytest

from feast.errors import DataSourceNoNameException
from feast.infra.offline_stores.contrib.trino_offline_store.trino_source import (
    SavedDatasetTrinoStorage,
    TrinoSource,
)


def test_trino_source_get_table_query_string_with_table() -> None:
    source = TrinoSource(
        table="my_catalog.my_schema.my_table",
        timestamp_field="event_timestamp",
    )
    assert source.get_table_query_string() == "my_catalog.my_schema.my_table"


def test_trino_source_get_table_query_string_with_query() -> None:
    query = "SELECT user_id, event_timestamp, val FROM catalog.schema.table"
    source = TrinoSource(
        name="user_source",
        query=query,
        timestamp_field="event_timestamp",
    )
    assert source.get_table_query_string() == f"({query})"


def test_trino_source_proto_roundtrip_query() -> None:
    query = "SELECT user_id, event_timestamp, val FROM catalog.schema.table"
    source = TrinoSource(
        name="user_source",
        query=query,
        timestamp_field="event_timestamp",
    )
    proto = source.to_proto()
    deserialized = TrinoSource.from_proto(proto)

    assert deserialized.name == source.name
    assert deserialized.query == source.query
    assert deserialized.get_table_query_string() == f"({query})"


def test_trino_source_proto_roundtrip_table() -> None:
    source = TrinoSource(
        table="my_catalog.my_schema.my_table",
        timestamp_field="event_timestamp",
    )
    proto = source.to_proto()
    deserialized = TrinoSource.from_proto(proto)

    assert deserialized.name == source.name
    assert deserialized.table == source.table
    assert deserialized.get_table_query_string() == "my_catalog.my_schema.my_table"


def test_trino_source_requires_a_name_or_table() -> None:
    with pytest.raises(DataSourceNoNameException):
        TrinoSource(query="SELECT 1", timestamp_field="event_timestamp")


def test_trino_source_is_not_equal_to_other_types() -> None:
    source = TrinoSource(table="my_catalog.my_schema.my_table")

    assert source != "my_catalog.my_schema.my_table"


def test_saved_dataset_trino_storage_proto_roundtrip() -> None:
    storage = SavedDatasetTrinoStorage(table="my_catalog.my_schema.saved")

    deserialized = SavedDatasetTrinoStorage.from_proto(storage.to_proto())

    assert isinstance(deserialized, SavedDatasetTrinoStorage)
    assert deserialized.trino_options.table == "my_catalog.my_schema.saved"


def test_saved_dataset_trino_storage_reads_back_as_a_trino_source() -> None:
    data_source = SavedDatasetTrinoStorage(
        table="my_catalog.my_schema.saved"
    ).to_data_source()

    assert isinstance(data_source, TrinoSource)
    assert data_source.get_table_query_string() == "my_catalog.my_schema.saved"
