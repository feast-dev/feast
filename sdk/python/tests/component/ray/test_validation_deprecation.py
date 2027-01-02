from unittest.mock import MagicMock

import pandas as pd
import pyarrow as pa
import pytest

from feast.infra.compute_engines.ray.job import RayDAGRetrievalJob
from feast.infra.offline_stores.contrib.ray_offline_store.ray import RayRetrievalJob


@pytest.mark.parametrize("method", ["to_df", "to_arrow"])
@pytest.mark.parametrize("job_class", [RayRetrievalJob, RayDAGRetrievalJob])
def test_validation_reference_warns(job_class, method):
    """These jobs run validation themselves instead of through RetrievalJob."""
    df = pd.DataFrame({"a": [1, 2]})
    job = object.__new__(job_class)
    job._on_demand_feature_views = []
    job._cached_df = job._result_df = df
    job._result_arrow = pa.Table.from_pandas(df)
    job._feature_pa_types = {}
    reference = MagicMock()

    with pytest.warns(DeprecationWarning, match="Great Expectations .* deprecated"):
        getattr(job, method)(validation_reference=reference)
    reference.profile.validate.assert_called_once()
