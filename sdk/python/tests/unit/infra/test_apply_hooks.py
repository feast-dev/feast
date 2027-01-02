import warnings
from datetime import timedelta
from pathlib import Path
from typing import List, Optional, Tuple
from unittest.mock import MagicMock, Mock, patch

import pandas as pd
import pytest

from feast import Entity, FeatureStore, FeatureView, Field, FileSource, RepoConfig
from feast.infra.data_sources.contrib.iceberg_catalog.polaris_source import (
    PolarisSource,
)
from feast.infra.data_sources.contrib.iceberg_catalog.unity_catalog_source import (
    UnityCatalogSource,
)
from feast.infra.passthrough_provider import PassthroughProvider
from feast.infra.provider import PROVIDERS_CLASS_FOR_TYPE, get_provider, supports_plan
from feast.repo_contents import RepoContents
from feast.repo_operations import apply_total_with_repo_instance
from feast.types import Float32, Int64
from feast.value_type import ValueType

DRIVER = Entity(name="driver_id", value_type=ValueType.INT64)


class CustomProvider(PassthroughProvider):
    update_calls: List[str] = []

    def update_infra(self, project: str, *args, **kwargs):
        self.update_calls.append(project)
        super().update_infra(project, *args, **kwargs)


CUSTOM_PROVIDER = f"{__name__}.CustomProvider"


def _config(tmp_path: Path, provider: Optional[str] = None, **kwargs) -> RepoConfig:
    if provider:
        kwargs["provider"] = provider
    return RepoConfig(
        project="proj",
        registry=str(tmp_path / "registry.db"),
        online_store={"type": "sqlite", "path": str(tmp_path / "online.db")},
        entity_key_serialization_version=3,
        **kwargs,
    )


def _view(source) -> FeatureView:
    return FeatureView(
        name="stats",
        entities=[DRIVER],
        ttl=timedelta(days=1),
        schema=[
            Field(name="driver_id", dtype=Int64),
            Field(name="rate", dtype=Float32),
        ],
        source=source,
    )


def _apply(store: FeatureStore, views: List[FeatureView]) -> None:
    """Applies the same way as the `feast apply` command."""
    repo = RepoContents(
        projects=[],
        data_sources=[view.batch_source for view in views],
        entities=[DRIVER],
        feature_views=views,
        on_demand_feature_views=[],
        stream_feature_views=[],
        label_views=[],
        feature_services=[],
        permissions=[],
    )
    apply_total_with_repo_instance(
        store, "proj", store.registry, repo, skip_source_validation=True
    )


@pytest.mark.parametrize(
    "provider, uses_plan",
    [(None, True), ("aws", True), (CUSTOM_PROVIDER, False)],
)
def test_data_source_hooks_run_on_both_apply_paths(
    tmp_path: Path, provider: Optional[str], uses_plan: bool
) -> None:
    path = str(tmp_path / "stats.parquet")
    pd.DataFrame(
        {"driver_id": [1], "rate": [1.0], "ts": [pd.Timestamp("2026-01-01", tz="UTC")]}
    ).to_parquet(path)
    store = FeatureStore(config=_config(tmp_path, provider))
    assert store._should_use_plan() is uses_plan
    calls: List[Tuple[str, str, str]] = []

    with (
        patch.object(
            FileSource,
            "on_feature_view_applied",
            lambda self, config, project, view: calls.append(
                ("applied", project, view.name)
            ),
        ),
        patch.object(
            FileSource,
            "on_feature_view_deleted",
            lambda self, config, project, view: calls.append(
                ("deleted", project, view.name)
            ),
        ),
    ):
        view = _view(FileSource(name="src", path=path, timestamp_field="ts"))
        _apply(store, [view])
        _apply(store, [view])  # unchanged views are reported too
        _apply(store, [])

    assert calls == [
        ("applied", "proj", "stats"),
        ("applied", "proj", "stats"),
        ("deleted", "proj", "stats"),
    ]


@pytest.mark.parametrize("provider", [None, CUSTOM_PROVIDER])
def test_failing_hook_aborts_apply(tmp_path: Path, provider: Optional[str]) -> None:
    store = FeatureStore(config=_config(tmp_path, provider))
    view = _view(FileSource(name="src", path="unused.parquet", timestamp_field="ts"))
    with patch.object(
        FileSource, "on_feature_view_applied", side_effect=RuntimeError("catalog")
    ):
        with pytest.raises(RuntimeError, match="catalog"):
            _apply(store, [view])

    assert FeatureStore(config=store.config).list_feature_views() == []


def test_custom_provider_on_sqlite_still_updates_its_infra(tmp_path: Path) -> None:
    CustomProvider.update_calls.clear()
    store = FeatureStore(config=_config(tmp_path, CUSTOM_PROVIDER))
    _apply(
        store,
        [_view(FileSource(name="src", path="unused.parquet", timestamp_field="ts"))],
    )
    assert CustomProvider.update_calls == ["proj"]


@pytest.mark.parametrize(
    "batch_engine, expected",
    [
        ("local", True),
        ({"type": "spark.engine"}, True),
        ({"type": "snowflake.engine"}, False),
        ("lambda", False),
        (
            "feast.infra.compute_engines.aws_lambda.lambda_engine.LambdaComputeEngine",
            False,
        ),
    ],
)
def test_plan_is_not_used_with_engines_deployed_on_apply(
    tmp_path: Path, batch_engine, expected: bool
) -> None:
    config = _config(tmp_path)
    config.batch_engine_config = batch_engine
    assert supports_plan(config) is expected


@pytest.mark.parametrize("name", sorted(PROVIDERS_CLASS_FOR_TYPE))
def test_built_in_provider_names_are_aliases(tmp_path: Path, name: str) -> None:
    config = _config(tmp_path, name)
    with warnings.catch_warnings():
        warnings.simplefilter("error", DeprecationWarning)
        assert type(get_provider(config)) is PassthroughProvider
    assert supports_plan(config)


@pytest.mark.parametrize(
    "path",
    [
        "feast.infra.chronon_provider.ChrononProvider",
        "feast.infra.data_sources.contrib.iceberg_catalog.uc_provider.UnityCatalogProvider",
        "feast.infra.data_sources.contrib.iceberg_catalog.polaris_provider.PolarisProvider",
    ],
)
def test_released_provider_paths_still_load(tmp_path: Path, path: str) -> None:
    with pytest.warns(DeprecationWarning, match="Custom providers are deprecated"):
        provider = get_provider(_config(tmp_path, path))
    assert isinstance(provider, PassthroughProvider)


def _uc_source(**kwargs) -> UnityCatalogSource:
    return UnityCatalogSource(
        endpoint="http://uc/api/2.1/unity-catalog/iceberg",
        warehouse="prod",
        namespace="ml",
        table="stats",
        timestamp_field="ts",
        **kwargs,
    )


def test_unity_catalog_source_registers_feature_table() -> None:
    source = _uc_source(register_as_feature_table=True)
    client = MagicMock()
    with patch.object(UnityCatalogSource, "get_uc_client", return_value=client):
        source.on_feature_view_applied(Mock(provider="local"), "proj", _view(source))
        source.on_feature_view_deleted(Mock(provider="local"), "proj", _view(source))

    registered = client.register_feature_table.call_args.kwargs
    assert registered["fqn"] == "prod.ml.stats"
    assert registered["primary_keys"] == ["driver_id"]
    assert registered["properties"] == {
        "feast.project": "proj",
        "feast.feature_view": "stats",
    }
    client.record_lineage.assert_not_called()
    deleted = client.set_table_properties.call_args.kwargs["properties"]
    assert deleted["feast.is_feature_table"] == "false"


@pytest.mark.parametrize(
    "register, provider, registered",
    [
        (None, "local", False),
        (None, "unity_catalog", True),
        (None, "some.module.UnityCatalogProvider", True),
        (True, "local", True),
        (False, "unity_catalog", False),
    ],
)
def test_when_unity_catalog_tables_are_registered(
    register: Optional[bool], provider: str, registered: bool
) -> None:
    source = _uc_source(register_as_feature_table=register)
    client = MagicMock()
    with patch.object(UnityCatalogSource, "get_uc_client", return_value=client):
        source.on_feature_view_applied(Mock(provider=provider), "proj", _view(source))
    assert client.register_feature_table.called is registered


@pytest.mark.parametrize("value", [None, True, False])
def test_sync_settings_survive_the_registry(value: Optional[bool]) -> None:
    uc = _uc_source(register_as_feature_table=value)
    assert (
        UnityCatalogSource.from_proto(uc.to_proto()).register_as_feature_table is value
    )
    polaris = PolarisSource(
        endpoint="http://p",
        warehouse="w",
        namespace="n",
        table="t",
        sync_metadata=value,
    )
    assert PolarisSource.from_proto(polaris.to_proto()).sync_metadata is value
