from pathlib import Path

from click.testing import CliRunner

from feast import (
    Entity,
    FeatureStore,
    Field,
    FileSource,
    LabelView,
    PushSource,
    ValueType,
)
from feast.cli.cli import cli
from feast.types import Int64, String


def test_delete_label_view(tmp_path: Path) -> None:
    (tmp_path / "feature_store.yaml").write_text(
        "project: test_delete\n"
        "registry: registry.db\n"
        "provider: local\n"
        "online_store:\n"
        "  type: sqlite\n"
        "  path: online_store.db\n"
        "entity_key_serialization_version: 3\n"
    )
    driver = Entity(name="driver_id", value_type=ValueType.INT64)
    label_view = LabelView(
        name="driver_labels",
        entities=[driver],
        schema=[
            Field(name="is_reliable", dtype=Int64),
            Field(name="labeler", dtype=String),
        ],
        source=PushSource(
            name="driver_labels_push",
            batch_source=FileSource(
                path=str(tmp_path / "labels.parquet"), timestamp_field="ts"
            ),
        ),
    )
    store = FeatureStore(repo_path=str(tmp_path))
    store.apply([driver, label_view])

    result = CliRunner().invoke(
        cli, ["--chdir", str(tmp_path), "delete", "driver_labels"]
    )

    assert result.exit_code == 0, result.output
    assert "Deleted" in result.output
    store.refresh_registry()
    assert store.list_label_views() == []
