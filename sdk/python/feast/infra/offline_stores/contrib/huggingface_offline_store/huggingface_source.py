"""Feast data source for Parquet datasets stored on the Hugging Face Hub."""

from typing import Dict, Iterable, Optional, Tuple
from urllib.parse import quote

from feast.data_format import ParquetFormat
from feast.infra.offline_stores.file_source import FileSource
from feast.protos.feast.core.DataSource_pb2 import DataSource as DataSourceProto
from feast.repo_config import RepoConfig


class HuggingFaceSource(FileSource):
    """Reference Parquet files in a Hugging Face dataset repository.

    The source expects Parquet files under ``data/<config>/<split>-*.parquet``
    (or ``data/<split>-*.parquet`` for the default config). The ``revision`` may
    be a branch, tag, or commit hash. Use the Hub's normal login/token setup for
    private or gated datasets.
    """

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
        if not path or "/" not in path:
            raise ValueError("path must be a Hugging Face dataset repo id (org/name).")
        if not split or "/" in split:
            raise ValueError("split must be a non-empty split name without '/'.")
        if not revision or "/" in revision:
            raise ValueError("revision must be a branch, tag, or commit without '/'.")

        self.dataset_path = path
        self.dataset_config = config
        self.split = split
        self.revision = revision
        repo = quote(path, safe="/")
        ref = quote(revision, safe="")
        config_path = "" if config == "default" else f"{quote(config, safe='')}/"
        parquet_path = (
            f"hf://datasets/{repo}@{ref}/data/{config_path}"
            f"{quote(split, safe='')}-*.parquet"
        )
        super().__init__(
            path=parquet_path,
            name=name or f"{path}:{config}:{split}@{revision}",
            timestamp_field=timestamp_field,
            created_timestamp_column=created_timestamp_column,
            field_mapping=field_mapping,
            file_format=ParquetFormat(),
            description=description,
            tags=tags,
            owner=owner,
        )

    def _to_proto_impl(self) -> DataSourceProto:
        proto = super()._to_proto_impl()
        proto.type = DataSourceProto.CUSTOM_SOURCE
        proto.data_source_class_type = (
            "feast.infra.offline_stores.contrib.huggingface_offline_store."
            "huggingface_source.HuggingFaceSource"
        )
        proto.custom_options.configuration = (
            f"{self.dataset_path}\n{self.dataset_config}\n{self.split}\n{self.revision}"
        ).encode()
        return proto

    @staticmethod
    def from_proto(data_source: DataSourceProto) -> "HuggingFaceSource":
        path, config, split, revision = (
            data_source.custom_options.configuration.decode().split("\n")
        )
        return HuggingFaceSource(
            path=path,
            config=config,
            split=split,
            revision=revision,
            name=data_source.name,
            timestamp_field=data_source.timestamp_field,
            created_timestamp_column=data_source.created_timestamp_column,
            field_mapping=dict(data_source.field_mapping),
            description=data_source.description,
            tags=dict(data_source.tags),
            owner=data_source.owner,
        )

    def validate(self, config: RepoConfig) -> None:
        """Defer remote path and schema validation to the Dask Parquet reader."""

    def get_table_column_names_and_types(
        self, config: RepoConfig
    ) -> Iterable[Tuple[str, str]]:
        # Dask's fsspec reader handles hf:// paths; PyArrow's filesystem URI
        # parser used by FileSource does not.
        import dask.dataframe as dd

        try:
            frame = dd.read_parquet(self.path)
        except Exception as exc:
            raise ValueError(
                f"Could not inspect Hugging Face Parquet source {self.path!r}. "
                "Check the repo, config, split, revision, and Hub authentication."
            ) from exc
        return [(name, str(dtype)) for name, dtype in frame.dtypes.items()]
