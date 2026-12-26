from datetime import timedelta, timezone

import pandas as pd
import pytest

from feast.dataset_utils import build_entity_df_from_inline
from feast.utils import make_df_tzaware


@pytest.mark.parametrize("hours", [8, -7])
def test_inline_rows_use_the_current_instant_for_historical_retrieval(
    monkeypatch, hours
):
    utc_now = pd.Timestamp("2026-01-02T01:30:00Z")
    local_now = utc_now.tz_convert(timezone(timedelta(hours=hours)))

    class FixedTimestamp(pd.Timestamp):
        @classmethod
        def now(cls, tz=None):
            if tz is None:
                return local_now.tz_localize(None)
            return local_now.tz_convert(tz)

    with monkeypatch.context() as clock:
        clock.setattr(pd, "Timestamp", FixedTimestamp)
        rows = build_entity_df_from_inline(["driver_id"], "42,43")

    # FeatureStore.get_historical_features coerces timestamp columns to UTC.
    actual = make_df_tzaware(rows)["event_timestamp"]
    assert actual.tolist() == [utc_now, utc_now]


def test_inline_rows_keep_an_explicit_end_date():
    end = "2026-01-02T09:30:00+08:00"
    rows = build_entity_df_from_inline(["driver_id"], "42,43", end_date=end)
    assert rows["event_timestamp"].tolist() == [pd.Timestamp(end)] * 2
