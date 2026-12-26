from datetime import timedelta
from unittest.mock import Mock, patch

import pandas as pd
import yaml
from click.testing import CliRunner

from feast import (
    Entity,
    FeatureStore,
    FeatureView,
    Field,
    FileSource,
    OnlineConfig,
    PushSource,
    RepoConfig,
    StreamFeatureView,
)
from feast.cli.feature_views import feature_views_cmd
from feast.on_demand_feature_view import on_demand_feature_view
from feast.types import Int64


def _describe(feature_view: FeatureView) -> dict:
    store = Mock()
    store.get_feature_view.return_value = feature_view

    with patch("feast.cli.feature_views.create_feature_store", return_value=store):
        result = CliRunner().invoke(feature_views_cmd, ["describe", feature_view.name])

    assert result.exit_code == 0, result.output
    return yaml.safe_load(result.output)


def test_feature_view_describe_shows_sequence_online_config() -> None:
    data = _describe(
        FeatureView(
            name="events",
            online_config=OnlineConfig(
                mode="sequence",
                max_length=50,
                max_age=timedelta(days=90),
                write_mode="append",
            ),
        )
    )

    assert data["spec"]["onlineConfig"] == {
        "mode": "sequence",
        "maxLength": 50,
        "maxAgeSeconds": 90 * 24 * 60 * 60,
        "writeMode": "append",
    }


def test_feature_view_list_with_on_demand_view_of_stream_feature_view(tmp_path) -> None:
    store = FeatureStore(
        config=RepoConfig(
            project="test",
            provider="local",
            registry=str(tmp_path / "registry.db"),
            entity_key_serialization_version=3,
        )
    )
    driver = Entity(name="driver", join_keys=["driver_id"])
    stream_view = StreamFeatureView(
        name="stream_view",
        entities=[driver],
        schema=[Field(name="trips", dtype=Int64)],
        source=PushSource(
            name="push_source",
            batch_source=FileSource(path="trips.parquet", timestamp_field="ts"),
        ),
    )

    @on_demand_feature_view(
        sources=[stream_view], schema=[Field(name="double_trips", dtype=Int64)]
    )
    def doubled(inputs: pd.DataFrame) -> pd.DataFrame:
        return pd.DataFrame({"double_trips": inputs["trips"] * 2})

    store.registry.apply_entity(driver, "test")
    store.registry.apply_feature_view(stream_view, "test")
    store.registry.apply_feature_view(doubled, "test")

    with patch("feast.cli.feature_views.create_feature_store", return_value=store):
        result = CliRunner().invoke(feature_views_cmd, ["list"])

    assert result.exit_code == 0, result.output
    row = next(line for line in result.output.splitlines() if "doubled" in line)
    assert "{'driver'}" in row
