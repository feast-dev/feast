from typing import List, Optional

import pandas as pd
import pyarrow
import pytest

from feast.infra.offline_stores.offline_store import RetrievalJob, RetrievalMetadata
from feast.on_demand_feature_view import OnDemandFeatureView


@pytest.fixture(scope="module", autouse=True)
def load_torch() -> None:
    """Import torch only where these tests run; it takes seconds to load."""
    global torch
    torch = pytest.importorskip("torch")


class _TableRetrievalJob(RetrievalJob):
    """A retrieval job that returns a fixed table, like an offline store would."""

    def __init__(self, df: pd.DataFrame):
        self._table = pyarrow.Table.from_pandas(df, preserve_index=False)

    def _to_df_internal(self, timeout: Optional[int] = None) -> pd.DataFrame:
        return self._table.to_pandas()

    def _to_arrow_internal(self, timeout: Optional[int] = None) -> pyarrow.Table:
        return self._table

    @property
    def full_feature_names(self) -> bool:  # type: ignore
        return False

    @property
    def on_demand_feature_views(self) -> List[OnDemandFeatureView]:  # type: ignore
        return []

    @property
    def metadata(self) -> Optional[RetrievalMetadata]:
        return None


def test_to_tensor_string_feature_with_missing_first_row():
    job = _TableRetrievalJob(pd.DataFrame({"driver_id": [1, 2], "city": [None, "SF"]}))

    result = job.to_tensor()

    assert isinstance(result["driver_id"], torch.Tensor)
    assert result["driver_id"].tolist() == [1, 2]
    assert isinstance(result["city"], list)
    assert pd.isna(result["city"][0])
    assert result["city"][1] == "SF"


def test_to_tensor_numeric_feature_with_missing_first_row():
    job = _TableRetrievalJob(pd.DataFrame({"conv_rate": [None, 0.5]}))

    result = job.to_tensor()

    assert isinstance(result["conv_rate"], torch.Tensor)
    assert torch.isnan(result["conv_rate"][0])
    assert result["conv_rate"][1].item() == 0.5


def test_to_tensor_numeric_feature_all_missing_still_tensor():
    job = _TableRetrievalJob(pd.DataFrame({"conv_rate": [None, None]}, dtype=float))

    result = job.to_tensor()

    assert isinstance(result["conv_rate"], torch.Tensor)
    assert torch.isnan(result["conv_rate"]).all()


def test_to_tensor_uses_default_value_for_missing_string_entries():
    job = _TableRetrievalJob(pd.DataFrame({"city": [None, "SF"]}))

    result = job.to_tensor(default_value="unknown")

    assert result["city"] == ["unknown", "SF"]


@pytest.mark.parametrize("dtype", ["Float64", "Int64"])
@pytest.mark.parametrize("default_value", [float("nan"), -1])
def test_to_tensor_nullable_numeric_feature_with_missing_first_row(
    dtype, default_value
):
    job = _TableRetrievalJob(pd.DataFrame({"trips": pd.array([None, 3], dtype=dtype)}))

    result = job.to_tensor(default_value=default_value)

    assert isinstance(result["trips"], torch.Tensor)
    assert result["trips"][1].item() == 3
    if default_value == -1:
        assert result["trips"][0].item() == -1
    else:
        assert torch.isnan(result["trips"][0])
