import tempfile
from importlib.util import find_spec
from typing import Any, Dict, Optional

import pandas as pd

from feast import FileSource
from feast.data_format import DeltaFormat
from feast.data_source import DataSource
from feast.infra.offline_stores.contrib.ray_repo_configuration import (
    RayDataSourceCreator,
)
from feast.infra.ray_initializer import _require_delta_reader


class RayDeltaDataSourceCreator(RayDataSourceCreator):
    """Writes every source as a Delta Lake table.

    The Ray offline store reads each table through its current snapshot, so the
    universal suites exercise the Delta reader with the Ray offline store.
    Saved datasets and logged features keep the Parquet destinations of the
    parent class; the Ray offline store writes Parquet only.
    """

    supports_offline_writes = False

    def create_data_source(
        self,
        df: Any,
        destination_name: str,
        created_timestamp_column: Optional[Any] = "created_ts",
        field_mapping: Optional[Dict[str, str]] = None,
        timestamp_field: Optional[str] = "ts",
    ) -> DataSource:
        from deltalake import write_deltalake

        destination_name = self.get_prefixed_table_name(destination_name)

        # A Delta table is a directory; the data source is the table root.
        d = tempfile.mkdtemp(prefix=f"{self.project_name}_{destination_name}_")
        self.dirs.append(d)
        write_deltalake(d, df)

        return FileSource(
            name=destination_name,
            file_format=DeltaFormat(),
            path=d,
            timestamp_field=timestamp_field,
            created_timestamp_column=created_timestamp_column,
            field_mapping=field_mapping or {"ts_1": "ts"},
        )

    def overwrite_data_source(self, source: FileSource, df: pd.DataFrame) -> None:
        """Replace the table contents. The previous data files stay on disk."""
        from deltalake import write_deltalake

        write_deltalake(source.path, df, mode="overwrite")


def _supports_delta() -> bool:
    # The ray-tests lock still uses Ray 2.47 on Intel macOS. Keep the
    # Parquet configuration runnable on platforms without the Delta reader.
    try:
        _require_delta_reader()
    except NotImplementedError:
        return False
    return find_spec("deltalake") is not None


AVAILABLE_OFFLINE_STORES: list[tuple[str, type[RayDataSourceCreator]]] = [
    ("local", RayDataSourceCreator)
]
if _supports_delta():
    AVAILABLE_OFFLINE_STORES.append(("local", RayDeltaDataSourceCreator))

AVAILABLE_ONLINE_STORES = {"sqlite": ({"type": "sqlite"}, None)}
