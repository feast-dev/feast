"""Feast data source for datasets stored on the Hugging Face Hub."""

import json
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, Optional, Tuple

from feast import type_map
from feast.data_source import DataSource
from feast.protos.feast.core.DataSource_pb2 import DataSource as DataSourceProto
from feast.repo_config import RepoConfig
from feast.value_type import ValueType


class HuggingFaceSource(DataSource):
    """Reference a dataset repository, configuration, split, and revision."""

    def __init__(
        self,
        path: str,
        split: str,
        timestamp_field: str,
        config: str = "default",
        revision: str = "main",
        name: Optional[str] = None,
        created_timestamp_column: Optional[str] = None,
        field_mapping: Optional[Dict[str, str]] = None,
        description: Optional[str] = "",
        tags: Optional[Dict[str, str]] = None,
        owner: Optional[str] = "",
    ):
        if not path:
            raise ValueError("path must be a Hugging Face dataset repository id.")
        if not split:
            raise ValueError("split must be a non-empty dataset split name.")
        if not revision:
            raise ValueError("revision must be a non-empty branch, tag, or commit.")

        self.dataset_path = path
        self.dataset_config = config
        self.split = split
        self.revision = revision
        super().__init__(
            name=name or f"{path}:{config}:{split}@{revision}",
            timestamp_field=timestamp_field,
            created_timestamp_column=created_timestamp_column,
            field_mapping=field_mapping,
            description=description,
            tags=tags,
            owner=owner,
        )

    def __eq__(self, other: Any) -> bool:
        return (
            isinstance(other, HuggingFaceSource)
            and super().__eq__(other)
            and self.dataset_path == other.dataset_path
            and self.dataset_config == other.dataset_config
            and self.split == other.split
            and self.revision == other.revision
        )

    def __hash__(self) -> int:
        return hash(
            (
                super().__hash__(),
                self.dataset_path,
                self.dataset_config,
                self.split,
                self.revision,
            )
        )

    def source_type(self) -> DataSourceProto.SourceType.ValueType:
        return DataSourceProto.CUSTOM_SOURCE

    @staticmethod
    def from_proto(data_source: DataSourceProto) -> "HuggingFaceSource":
        options = json.loads(data_source.custom_options.configuration.decode("utf8"))
        return HuggingFaceSource(
            path=options["path"],
            config=options["config"],
            split=options["split"],
            revision=options["revision"],
            name=data_source.name,
            timestamp_field=data_source.timestamp_field,
            created_timestamp_column=data_source.created_timestamp_column,
            field_mapping=dict(data_source.field_mapping),
            description=data_source.description,
            tags=dict(data_source.tags),
            owner=data_source.owner,
        )

    def _to_proto_impl(self) -> DataSourceProto:
        return DataSourceProto(
            name=self.name,
            type=DataSourceProto.CUSTOM_SOURCE,
            data_source_class_type=(
                "feast.infra.offline_stores.contrib.huggingface_offline_store."
                "huggingface_source.HuggingFaceSource"
            ),
            custom_options=DataSourceProto.CustomSourceOptions(
                configuration=json.dumps(
                    {
                        "path": self.dataset_path,
                        "config": self.dataset_config,
                        "split": self.split,
                        "revision": self.revision,
                    }
                ).encode("utf8")
            ),
            field_mapping=self.field_mapping,
            description=self.description,
            tags=self.tags,
            owner=self.owner,
            timestamp_field=self.timestamp_field,
            created_timestamp_column=self.created_timestamp_column,
        )

    def validate(self, config: RepoConfig) -> None:
        self.get_table_column_names_and_types(config)

    @staticmethod
    def source_datatype_to_feast_value_type() -> Callable[[str], ValueType]:
        return type_map.pa_to_feast_value_type

    def get_table_column_names_and_types(
        self, config: RepoConfig
    ) -> Iterable[Tuple[str, str]]:
        dataset = load_huggingface_dataset(self, config)
        return [(field.name, str(field.type)) for field in dataset.data.schema]

    def get_table_query_string(self) -> str:
        return f"{self.dataset_path}:{self.dataset_config}:{self.split}@{self.revision}"


def load_huggingface_dataset(source: HuggingFaceSource, config: RepoConfig) -> Any:
    """Load a Hub dataset split using the configured optional cache directory."""
    try:
        from datasets import load_dataset
    except ImportError as exc:
        raise ImportError(
            "Hugging Face data sources require the feast[hf_datasets] extra."
        ) from exc

    store_config = config.offline_store
    cache_dir = getattr(store_config, "dataset_cache_dir", None)
    if cache_dir is not None and config.repo_path is not None:
        cache_path = Path(cache_dir)
        if not cache_path.is_absolute():
            cache_dir = str(Path(config.repo_path) / cache_path)
    return load_dataset(
        source.dataset_path,
        name=None if source.dataset_config == "default" else source.dataset_config,
        split=source.split,
        revision=source.revision,
        cache_dir=cache_dir,
    )
