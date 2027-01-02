import warnings
from datetime import datetime
from unittest.mock import MagicMock, patch

import pandas as pd
import pyarrow as pa
import pytest
from click.testing import CliRunner

from feast import FeatureService, FeatureStore
from feast.cli.cli import cli
from feast.dqm.deprecation import GE_VALIDATION_DEPRECATION_MESSAGE
from feast.infra.offline_stores.dask import DaskRetrievalJob
from feast.saved_dataset import ValidationReference

DEPRECATED = "Great Expectations based dataset validation .* is deprecated"


@pytest.fixture
def retrieval_job():
    dask_df = MagicMock()
    dask_df.compute.return_value = pd.DataFrame({"a": [1, 2]})
    return DaskRetrievalJob(
        evaluation_function=lambda: dask_df,
        full_feature_names=False,
        repo_path="",
    )


@pytest.fixture
def reference():
    reference = MagicMock(spec=ValidationReference)
    reference.profile.validate.return_value.is_success = True
    return reference


@pytest.mark.parametrize("method", ["to_df", "to_arrow"])
def test_validation_reference_warns(retrieval_job, reference, method):
    with pytest.warns(DeprecationWarning, match=DEPRECATED):
        getattr(retrieval_job, method)(validation_reference=reference)
    reference.profile.validate.assert_called_once()


@pytest.mark.parametrize("method", ["to_df", "to_arrow"])
def test_retrieval_without_validation_does_not_warn(retrieval_job, method):
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        getattr(retrieval_job, method)()
    assert GE_VALIDATION_DEPRECATION_MESSAGE not in [str(w.message) for w in caught]


def test_validate_logged_features_warns(reference):
    store = MagicMock(spec=FeatureStore)
    provider = store._get_provider.return_value
    provider.retrieve_feature_service_logs.return_value.to_arrow.return_value = (
        pa.table({"a": [1]})
    )
    store.config = store.registry = MagicMock()

    with pytest.warns(DeprecationWarning, match=DEPRECATED) as caught:
        FeatureStore.validate_logged_features(
            store,
            source=FeatureService(name="svc", features=[]),
            start=datetime(2024, 1, 1),
            end=datetime(2024, 1, 2),
            reference=reference,
        )
    # Points at the calling code, not at Feast internals.
    assert caught[0].filename == __file__


def test_ge_profiler_warns_but_reading_a_stored_one_does_not():
    ge_profiler_module = pytest.importorskip("feast.dqm.profilers.ge_profiler")

    def profile(dataset):
        return None

    with pytest.warns(DeprecationWarning, match=DEPRECATED) as caught:
        profiler = ge_profiler_module.ge_profiler(profile)
    assert caught[0].filename == __file__

    with pytest.warns(DeprecationWarning, match=DEPRECATED):
        ge_profiler_module.ge_profiler(with_feature_metadata=True)

    with warnings.catch_warnings(record=True) as caught_on_read:
        warnings.simplefilter("always")
        ge_profiler_module.GEProfiler.from_proto(profiler.to_proto())
    assert GE_VALIDATION_DEPRECATION_MESSAGE not in [
        str(w.message) for w in caught_on_read
    ]


def test_validate_command_is_deprecated():
    runner = CliRunner()
    assert "deprecated" in runner.invoke(cli, ["validate", "--help"]).output.lower()

    with patch("feast.cli.cli.create_feature_store") as create_feature_store:
        create_feature_store.return_value.validate_logged_features.return_value = None
        result = runner.invoke(cli, ["validate", "2024-01-01", "2024-01-02"])
    assert result.exit_code == 0
    assert "deprecated" in result.output.lower()
