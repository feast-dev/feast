from __future__ import annotations

import json
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
import yaml
from click.testing import CliRunner

pytest.importorskip("dbt_artifacts_parser", reason="dbt-artifacts-parser not installed")

from feast import FeatureStore, FeatureView  # noqa: E402
from feast.cli.cli import cli  # noqa: E402
from feast.dbt.codegen import DbtCodeGenerator, generate_feast_code  # noqa: E402
from feast.dbt.mapper import DbtToFeastMapper  # noqa: E402
from feast.dbt.parser import DbtColumn, DbtModel  # noqa: E402
from feast.repo_config import FeastConfigError, load_repo_config  # noqa: E402


@pytest.fixture
def project(tmp_path: Path) -> tuple[Path, Path]:
    repo = tmp_path / "repo"
    repo.mkdir()
    manifest = tmp_path / "manifest.json"
    manifest.write_text(
        json.dumps(
            {
                "metadata": {
                    "dbt_schema_version": "https://schemas.getdbt.com/dbt/manifest/v9.json",
                    "dbt_version": "1.5.0",
                    "generated_at": "2026-01-01T00:00:00Z",
                    "invocation_id": "test-ttl",
                    "env": {},
                    "adapter_type": "duckdb",
                },
                "nodes": {
                    "model.demo.driver_stats": {
                        "name": "driver_stats",
                        "unique_id": "model.demo.driver_stats",
                        "resource_type": "model",
                        "package_name": "demo",
                        "path": "models/driver_stats.sql",
                        "original_file_path": "models/driver_stats.sql",
                        "fqn": ["demo", "driver_stats"],
                        "alias": "driver_stats",
                        "checksum": {"name": "sha256", "checksum": "test"},
                        "database": "demo",
                        "schema": "analytics",
                        "description": "",
                        "columns": {
                            name: {"name": name, "data_type": dtype, "description": ""}
                            for name, dtype in (
                                ("driver_id", "INT64"),
                                ("event_timestamp", "TIMESTAMP"),
                                ("value", "INT64"),
                            )
                        },
                        "tags": [],
                        "meta": {},
                        "config": {"enabled": True, "materialized": "table"},
                        "depends_on": {"nodes": [], "macros": []},
                        "refs": [],
                        "sources": [],
                        "metrics": [],
                    }
                },
                **{
                    key: {}
                    for key in (
                        "sources",
                        "macros",
                        "docs",
                        "exposures",
                        "metrics",
                        "groups",
                        "selectors",
                        "disabled",
                        "parent_map",
                        "child_map",
                    )
                },
            }
        )
    )
    return repo, manifest


def _write_config(repo: Path, dbt: dict[str, Any] | None = None) -> Path:
    config: dict[str, Any] = {
        "project": "dbt_ttl",
        "provider": "local",
        "registry": str(repo / "registry.db"),
        "online_store": {"type": "sqlite", "path": str(repo / "online.db")},
        "offline_store": {"type": "file"},
    }
    if dbt is not None:
        config["dbt"] = dbt
    path = repo / "feature_store.yaml"
    path.write_text(yaml.safe_dump(config))
    return path


def _args(repo: Path, manifest: Path) -> list[str]:
    return [
        "-c",
        str(repo),
        "dbt",
        "import",
        "-m",
        manifest.as_posix(),
        "-e",
        "driver_id",
        "-d",
        "file",
    ]


def _generated_ttl(output: Path) -> timedelta:
    namespace: dict[str, Any] = {}
    exec(compile(output.read_text(), str(output), "exec"), namespace)
    return namespace["driver_stats_fv"].ttl


@pytest.mark.parametrize("mode", ["apply", "output", "dry-run"])
@pytest.mark.parametrize(
    ("configured", "explicit", "expected"),
    [
        (None, None, 7),
        (30, None, 30),
        (30, 14, 14),
        (30, 1, 1),
        (30, 0, 0),
        (0, None, 0),
    ],
)
def test_ttl_precedence(
    project: tuple[Path, Path],
    mode: str,
    configured: int | None,
    explicit: int | None,
    expected: int,
) -> None:
    repo, manifest = project
    _write_config(
        repo, {"default_ttl_days": configured} if configured is not None else None
    )
    output = repo / "features.py"
    args = _args(repo, manifest)
    if explicit is not None:
        args.extend(["--ttl-days", str(explicit)])
    if mode == "output":
        args.extend(["--output", str(output)])
    elif mode == "dry-run":
        args.append("--dry-run")

    result = CliRunner().invoke(cli, args)
    assert result.exit_code == 0, (result.output, repr(result.exception))
    if mode == "apply":
        assert FeatureStore(repo_path=str(repo)).get_feature_view(
            "driver_stats"
        ).ttl == timedelta(days=expected)
    elif mode == "output":
        assert _generated_ttl(output) == timedelta(days=expected)
    else:
        assert f"Feature TTL: {expected} days" in result.output
    if mode != "apply":
        assert not (repo / "registry.db").exists()


@pytest.mark.parametrize("mode", ["output", "dry-run"])
def test_preview_without_repo_config(project: tuple[Path, Path], mode: str) -> None:
    repo, manifest = project
    output = repo / "features.py"
    args = _args(repo, manifest)
    args.extend(["--output", str(output)] if mode == "output" else ["--dry-run"])
    result = CliRunner().invoke(cli, args)
    assert result.exit_code == 0, (result.output, repr(result.exception))
    if mode == "output":
        assert _generated_ttl(output) == timedelta(days=7)
    else:
        assert "Feature TTL: 7 days" in result.output
    assert not (repo / "registry.db").exists()


@pytest.mark.parametrize("use_env", [False, True])
def test_custom_config_path(
    project: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch, use_env: bool
) -> None:
    repo, manifest = project
    config = _write_config(repo, {"default_ttl_days": 45})
    custom = repo.parent / "custom.yaml"
    config.rename(custom)
    _write_config(repo, {"default_ttl_days": 3})
    args = _args(repo, manifest)
    if use_env:
        monkeypatch.setenv("FEAST_FS_YAML_FILE_PATH", str(custom))
    else:
        args[0:0] = ["-f", str(custom)]
    output = repo / "features.py"
    result = CliRunner().invoke(cli, [*args, "--output", str(output)])
    assert result.exit_code == 0, (result.output, repr(result.exception))
    assert _generated_ttl(output) == timedelta(days=45)


@pytest.mark.parametrize("value", [-1, 1.5, True, "30", None])
def test_invalid_config_ttl(project: tuple[Path, Path], value: Any) -> None:
    repo, manifest = project
    config = _write_config(repo, {"default_ttl_days": value})
    with pytest.raises(FeastConfigError, match="default_ttl_days"):
        load_repo_config(repo, config)
    output = repo / "features.py"
    output.write_text("existing contents")
    result = CliRunner().invoke(cli, [*_args(repo, manifest), "--output", str(output)])
    assert result.exit_code != 0
    assert "default_ttl_days" in result.output
    assert output.read_text() == "existing contents"
    assert not (repo / "registry.db").exists()


@pytest.mark.parametrize("value", ["-1", "1.5", "invalid"])
def test_invalid_cli_ttl(project: tuple[Path, Path], value: str) -> None:
    repo, manifest = project
    _write_config(repo)
    result = CliRunner().invoke(cli, [*_args(repo, manifest), "--ttl-days", value])
    assert result.exit_code == 2, result.output
    assert "--ttl-days" in result.output
    assert not (repo / "registry.db").exists()


@pytest.mark.parametrize("use_env", [False, True])
def test_missing_explicit_config_is_not_silently_ignored(
    project: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch, use_env: bool
) -> None:
    repo, manifest = project
    missing = repo / "missing.yaml"
    args = _args(repo, manifest)
    if use_env:
        monkeypatch.setenv("FEAST_FS_YAML_FILE_PATH", str(missing))
    else:
        args[0:0] = ["-f", str(missing)]
    output = repo / "features.py"
    result = CliRunner().invoke(cli, [*args, "--output", str(output)])
    assert result.exit_code == 1, result.output
    assert "missing.yaml" in result.output
    assert not output.exists()


def test_empty_dbt_config_uses_default(project: tuple[Path, Path]) -> None:
    repo, manifest = project
    _write_config(repo, {})
    result = CliRunner().invoke(cli, [*_args(repo, manifest), "--dry-run"])
    assert result.exit_code == 0, (result.output, repr(result.exception))
    assert "Feature TTL: 7 days" in result.output


def test_warning_uses_effective_ttl(project: tuple[Path, Path]) -> None:
    repo, manifest = project
    _write_config(repo, {"default_ttl_days": 400})
    result = CliRunner().invoke(
        cli, [*_args(repo, manifest), "--ttl-days", "7", "--dry-run"]
    )
    assert result.exit_code == 0, (result.output, repr(result.exception))
    assert "Warning: Feature TTL" not in result.output


@pytest.mark.parametrize("source", ["config", "cli"])
@pytest.mark.parametrize(
    ("value", "warns"), [(0, True), (1, False), (365, False), (366, True)]
)
def test_ttl_warnings(
    project: tuple[Path, Path], source: str, value: int, warns: bool
) -> None:
    repo, manifest = project
    _write_config(repo, {"default_ttl_days": value} if source == "config" else None)
    args = [*_args(repo, manifest), "--dry-run"]
    if source == "cli":
        args.extend(["--ttl-days", str(value)])
    result = CliRunner().invoke(cli, args)
    assert result.exit_code == 0, (result.output, repr(result.exception))
    assert ("Warning: Feature TTL" in result.output) is warns


def test_python_api_defaults_match_cli() -> None:
    model = DbtModel(
        name="driver_stats",
        unique_id="model.demo.driver_stats",
        database="demo",
        schema="analytics",
        alias="driver_stats",
        columns=[
            DbtColumn(name="driver_id", data_type="INT64"),
            DbtColumn(name="event_timestamp", data_type="TIMESTAMP"),
            DbtColumn(name="value", data_type="INT64"),
        ],
    )
    objects = DbtToFeastMapper(data_source_type="file").create_all_from_model(
        model, "driver_id"
    )
    feature_view = objects["feature_view"]
    assert isinstance(feature_view, FeatureView)
    assert feature_view.ttl == timedelta(days=7)
    for code in (
        DbtCodeGenerator(data_source_type="file").generate([model], "driver_id"),
        generate_feast_code([model], "driver_id", "file"),
    ):
        namespace: dict[str, Any] = {}
        exec(compile(code, "<dbt-generated>", "exec"), namespace)
        assert namespace["driver_stats_fv"].ttl == timedelta(days=7)
