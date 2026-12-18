"""Shared helpers for offline stores that read Delta Lake ``FileSource`` data.

A ``FileSource`` that declares ``file_format=DeltaFormat()`` must be read
through the table's current snapshot: the transaction log decides which data
files and partition values are live, while the directory on disk can still
contain files that an overwrite, delete, or compaction removed but has not
vacuumed yet. Offline stores that read the directory as plain Parquet therefore
return stale or duplicated rows.
"""

from typing import Dict

from feast.data_format import DeltaFormat, ParquetFormat
from feast.infra.offline_stores.file_source import FileSource


def is_delta_file_source(data_source: FileSource, store_name: str) -> bool:
    """Return whether ``data_source`` declares the Delta format.

    ``store_name`` only appears in the error raised for a file format the
    offline store cannot read, so every store keeps naming itself in that
    message.
    """
    file_format = data_source.file_format
    if isinstance(file_format, DeltaFormat):
        return True
    if file_format is None or isinstance(file_format, ParquetFormat):
        return False
    raise NotImplementedError(
        f"The {store_name} cannot read file source '{data_source.name}' "
        f"with file format {type(file_format).__name__}; only Parquet and Delta "
        "are supported."
    )


def get_delta_storage_options(data_source: FileSource) -> Dict[str, str]:
    """Storage options for the ``deltalake`` reader of ``data_source``.

    The keys are the object_store options that ``deltalake`` expects, which
    differ from the fsspec options used for Parquet reads.
    """
    credentials = data_source.resolve_credentials() or {}
    storage_options = {
        key: credentials[key]
        for key in (
            "AWS_ACCESS_KEY_ID",
            "AWS_SECRET_ACCESS_KEY",
            "AWS_SESSION_TOKEN",
            "AWS_DEFAULT_REGION",
        )
        if credentials.get(key)
    }
    endpoint = data_source.file_options.s3_endpoint_override
    if endpoint:
        storage_options["AWS_ENDPOINT_URL"] = str(endpoint)
        if str(endpoint).startswith("http://"):
            storage_options["AWS_ALLOW_HTTP"] = "true"
    return storage_options
