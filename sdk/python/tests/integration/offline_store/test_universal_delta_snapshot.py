"""Delta Lake tables are read through their current snapshot.

A Delta overwrite, delete, or compaction removes data files from the
transaction log but leaves them in the table directory until a vacuum runs.
An offline store that scans the directory returns those files as rows that no
longer belong to the table.
"""

from typing import List

import pandas as pd
import pytest

from feast.feature_view import FeatureView
from feast.field import Field
from feast.types import Float32, Int64
from tests.universal.feature_repos.repo_configuration import Environment
from tests.universal.feature_repos.universal.entities import driver

pytest.importorskip("deltalake")


@pytest.mark.integration
@pytest.mark.universal_offline_stores
def test_delta_rows_removed_by_an_overwrite_are_not_returned(
    environment: Environment,
) -> None:
    overwrite = getattr(environment.data_source_creator, "overwrite_data_source", None)
    if overwrite is None:
        pytest.skip("The data source creator does not write Delta Lake tables")

    creator = environment.data_source_creator
    event_timestamp = pd.Timestamp("2025-01-01 00:00:00", tz="UTC")

    def rows(driver_ids: List[int], conv_rates: List[float]) -> pd.DataFrame:
        return pd.DataFrame(
            {
                "driver_id": driver_ids,
                "conv_rate": conv_rates,
                "event_timestamp": [event_timestamp] * len(driver_ids),
                "created": [event_timestamp] * len(driver_ids),
            }
        )

    source = creator.create_data_source(
        rows([5001, 5002], [0.4, 0.5]),
        destination_name="driver_delta_snapshot",
        timestamp_field="event_timestamp",
        created_timestamp_column="created",
    )
    # Keep only driver 5002 with a new value. Driver 5001 is removed and its
    # data file stays in the table directory.
    overwrite(source, rows([5002], [0.9]))

    driver_delta_stats = FeatureView(
        name="driver_delta_stats",
        entities=[driver()],
        schema=[
            Field(name="conv_rate", dtype=Float32),
            Field(name="driver_id", dtype=Int64),
        ],
        source=source,
    )
    store = environment.feature_store
    store.apply([driver(), driver_delta_stats])

    entity_df = pd.DataFrame(
        {
            "driver_id": [5001, 5002],
            "event_timestamp": [event_timestamp + pd.Timedelta(hours=1)] * 2,
        }
    )
    actual_df = store.get_historical_features(
        features=["driver_delta_stats:conv_rate"], entity_df=entity_df
    ).to_df()

    actual_df = actual_df.sort_values("driver_id").reset_index(drop=True)
    assert actual_df["driver_id"].tolist() == [5001, 5002]
    assert pd.isna(actual_df["conv_rate"].tolist()[0])
    assert actual_df["conv_rate"].tolist()[1] == pytest.approx(0.9)
