"""Run historical retrieval, materialization, and online retrieval."""

from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from feast import FeatureStore


def main() -> None:
    store = FeatureStore(repo_path=Path(__file__).parent)
    entity_df = pd.DataFrame(
        {
            "driver_id": [1, 2],
            "event_timestamp": pd.to_datetime(
                ["2025-01-03T00:00:00Z", "2025-01-03T00:00:00Z"], utc=True
            ),
        }
    )

    historical = store.get_historical_features(
        entity_df=entity_df,
        features=["driver_stats:conv_rate"],
    ).to_df()
    print("Historical retrieval:")
    print(historical)

    store.materialize(
        start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
        end_date=datetime(2025, 1, 4, tzinfo=timezone.utc),
        feature_views=["driver_stats"],
    )
    online = store.get_online_features(
        features=["driver_stats:conv_rate"],
        entity_rows=[{"driver_id": 1}, {"driver_id": 2}],
    )
    print("Online retrieval after materialization:")
    print(online.to_dict())


if __name__ == "__main__":
    main()
