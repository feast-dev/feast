from __future__ import annotations

import json
from typing import Callable

from feast.data_source import DataSource
from feast.errors import DataSourceNoNameException
from feast.protos.feast.core.DataSource_pb2 import DataSource as DataSourceProto
from feast.repo_config import RepoConfig
from feast.type_map import pa_to_feast_value_type
from feast.value_type import ValueType


def quote_identifier(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


def _doris_to_feast_value_type(arrow_type: str) -> ValueType:
    if arrow_type.startswith("decimal"):
        return ValueType.DECIMAL
    return pa_to_feast_value_type(arrow_type)


class DorisSource(DataSource):
    """A table or SELECT query on the configured Apache Doris frontend."""

    def __init__(
        self,
        *,
        table: str | None = None,
        query: str | None = None,
        name: str | None = None,
        timestamp_field: str | None = None,
        created_timestamp_column: str | None = None,
        field_mapping: dict[str, str] | None = None,
        description: str = "",
        tags: dict[str, str] | None = None,
        owner: str = "",
    ) -> None:
        if bool(table) == bool(query):
            raise ValueError("Specify exactly one of table or query for DorisSource")
        name = name or table
        if not name:
            raise DataSourceNoNameException()
        super().__init__(
            name=name,
            timestamp_field=timestamp_field,
            created_timestamp_column=created_timestamp_column,
            field_mapping=field_mapping,
            description=description,
            tags=tags,
            owner=owner,
        )
        self.table = table
        self.query = query

    def __eq__(self, other: object) -> bool:
        return (
            isinstance(other, DorisSource)
            and super().__eq__(other)
            and self.table == other.table
            and self.query == other.query
        )

    def __hash__(self) -> int:
        return super().__hash__()

    def source_type(self) -> DataSourceProto.SourceType.ValueType:
        return DataSourceProto.CUSTOM_SOURCE

    def _to_proto_impl(self) -> DataSourceProto:
        return DataSourceProto(
            name=self.name,
            type=self.source_type(),
            data_source_class_type=f"{type(self).__module__}.{type(self).__name__}",
            custom_options=DataSourceProto.CustomSourceOptions(
                configuration=json.dumps(
                    {"table": self.table, "query": self.query}
                ).encode()
            ),
            timestamp_field=self.timestamp_field,
            created_timestamp_column=self.created_timestamp_column,
            field_mapping=self.field_mapping,
            description=self.description,
            tags=self.tags,
            owner=self.owner,
        )

    @staticmethod
    def from_proto(data_source: DataSourceProto) -> DorisSource:
        return DorisSource(
            name=data_source.name,
            timestamp_field=data_source.timestamp_field,
            created_timestamp_column=data_source.created_timestamp_column,
            field_mapping=dict(data_source.field_mapping),
            description=data_source.description,
            tags=dict(data_source.tags),
            owner=data_source.owner,
            **json.loads(data_source.custom_options.configuration),
        )

    def get_table_query_string(self) -> str:
        if self.table:
            return ".".join(quote_identifier(part) for part in self.table.split("."))
        assert self.query
        return f"({self.query.strip().removesuffix(';')})"

    def validate(self, config: RepoConfig) -> None:
        self.get_table_column_names_and_types(config)

    def get_table_column_names_and_types(
        self, config: RepoConfig
    ) -> list[tuple[str, str]]:
        from .doris import read_schema

        schema = read_schema(config, self.get_table_query_string())
        return [(field.name, str(field.type)) for field in schema]

    @staticmethod
    def source_datatype_to_feast_value_type() -> Callable[[str], ValueType]:
        return _doris_to_feast_value_type
