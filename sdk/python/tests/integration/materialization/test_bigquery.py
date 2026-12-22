import os
from datetime import timedelta

import pandas as pd
import pytest

from feast import BatchFeatureView, Entity, Field
from feast.infra.offline_stores.bigquery import BigQueryOfflineStore
from feast.types import Array, Float64
from tests.universal.feature_repos.integration_test_repo_config import (
    IntegrationTestRepoConfig,
)
from tests.universal.feature_repos.repo_configuration import (
    construct_test_environment,
)
from tests.universal.feature_repos.universal.data_sources.bigquery import (
    BigQueryDataSourceCreator,
)

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        not os.getenv("GOOGLE_APPLICATION_CREDENTIALS"),
        reason=(
            "BigQuery credentials are not configured "
            "(GOOGLE_APPLICATION_CREDENTIALS is not set)"
        ),
    ),
]

BIGQUERY_REPO_CONFIG = IntegrationTestRepoConfig(
    offline_store_creator=BigQueryDataSourceCreator,
    full_feature_names=False,
)


@pytest.fixture
def bigquery_environment():
    environment = construct_test_environment(BIGQUERY_REPO_CONFIG, None)
    environment.setup()
    try:
        yield environment
    finally:
        environment.teardown()


def _create_source_dataframe() -> pd.DataFrame:
    """Source data whose column names deliberately differ from the feature names.

    ``raw_embedding`` is the raw source column the UDF reads; the feature the
    BatchFeatureView declares is ``derived_embedding``. If the offline store
    only selects the declared feature columns (the bug in #7047), the UDF never
    receives ``raw_embedding`` and materialization fails.
    """
    return pd.DataFrame(
        {
            "item_id": [1, 2],
            "raw_embedding": [[1.0, 2.0], [3.0, 4.0]],
            "event_timestamp": pd.to_datetime(["2024-01-01", "2024-01-01"], utc=True),
            "created_timestamp": pd.to_datetime(["2024-01-01", "2024-01-01"], utc=True),
        }
    )


def _apply_batch_feature_view(environment):
    fs = environment.feature_store
    df = _create_source_dataframe()
    source = environment.data_source_creator.create_data_source(
        df,
        fs.project,
        timestamp_field="event_timestamp",
        created_timestamp_column="created_timestamp",
    )

    item = Entity(name="item_id", join_keys=["item_id"])
    batch_fv = BatchFeatureView(
        name="item_derived_embedding",
        entities=[item],
        ttl=timedelta(days=1),
        schema=[Field(name="derived_embedding", dtype=Array(Float64))],
        source=source,
        # BatchFeatureView defaults to online=False, and materialize() rejects a
        # view that is not online-enabled before the offline store is ever
        # reached, so the regression has to opt in to the online store to be
        # able to verify the written values.
        online=True,
        udf=lambda df: df.assign(derived_embedding=df["raw_embedding"]),
    )

    fs.apply([item, batch_fv])
    return df, source, item, batch_fv


def _materialization_window(df: pd.DataFrame):
    return (
        df["event_timestamp"].min().to_pydatetime() - timedelta(days=1),
        df["event_timestamp"].max().to_pydatetime() + timedelta(days=1),
    )


def test_batch_feature_view_udf_materialization_uses_raw_source_columns(
    bigquery_environment,
):
    """End-to-end regression for #7047.

    A BatchFeatureView UDF derives ``derived_embedding`` from the differently
    named source column ``raw_embedding``. Materializing it on BigQuery must
    feed the UDF the raw source columns and write the derived feature to the
    online store.
    """
    fs = bigquery_environment.feature_store
    df, _, _, batch_fv = _apply_batch_feature_view(bigquery_environment)
    start_date, end_date = _materialization_window(df)

    fs.materialize(
        start_date=start_date,
        end_date=end_date,
        feature_views=[batch_fv.name],
    )

    online = fs.get_online_features(
        features=[f"{batch_fv.name}:derived_embedding"],
        entity_rows=[{"item_id": 1}, {"item_id": 2}],
    ).to_dict()

    assert [list(row) for row in online["derived_embedding"]] == [
        [1.0, 2.0],
        [3.0, 4.0],
    ]


def test_pull_from_table_or_query_with_empty_feature_columns(bigquery_environment):
    """The SQL helpers must expose raw source columns and hide ``_feast_row``.

    FeatureBuilder signals "read all source columns" with an empty
    ``feature_name_columns`` list. Both pulls then have to return the raw
    source columns, and ``pull_latest_from_table_or_query`` must not leak its
    ``_feast_row`` ROW_NUMBER helper into the result.
    """
    fs = bigquery_environment.feature_store
    df, source, _, _ = _apply_batch_feature_view(bigquery_environment)
    start_date, end_date = _materialization_window(df)

    latest_df = BigQueryOfflineStore.pull_latest_from_table_or_query(
        config=fs.config,
        data_source=source,
        join_key_columns=["item_id"],
        feature_name_columns=[],
        timestamp_field="event_timestamp",
        created_timestamp_column="created_timestamp",
        start_date=start_date,
        end_date=end_date,
    ).to_df()

    assert "_feast_row" not in latest_df.columns
    assert "raw_embedding" in latest_df.columns
    latest_df = latest_df.sort_values("item_id")
    assert latest_df["item_id"].tolist() == [1, 2]
    # BigQuery returns repeated numeric fields as NumPy arrays, and a plain
    # .tolist() on the column leaves those inner arrays in place, so comparing
    # them to a list of lists raises an ambiguous truth-value error. Normalize
    # every row to a Python list first.
    assert [list(row) for row in latest_df["raw_embedding"]] == [
        [1.0, 2.0],
        [3.0, 4.0],
    ]

    all_df = BigQueryOfflineStore.pull_all_from_table_or_query(
        config=fs.config,
        data_source=source,
        join_key_columns=["item_id"],
        feature_name_columns=[],
        timestamp_field="event_timestamp",
        created_timestamp_column="created_timestamp",
        start_date=start_date,
        end_date=end_date,
    ).to_df()

    assert "_feast_row" not in all_df.columns
    assert "raw_embedding" in all_df.columns
    assert sorted(all_df["item_id"].tolist()) == [1, 2]
