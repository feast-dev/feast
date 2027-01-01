import json
from pathlib import Path
from typing import Any, Iterator
from unittest.mock import patch

import pytest
from click.testing import CliRunner, Result

from feast import FeatureStore, Field, RepoConfig, RequestSource
from feast.cli.cli import cli
from feast.on_demand_feature_view import on_demand_feature_view
from feast.types import Bool, Float32, Float64, Int32, Int64, String

DTYPES = {
    "int32": Int32,
    "int64": Int64,
    "float32": Float32,
    "float64": Float64,
    "bool": Bool,
    "string": String,
}


@pytest.fixture
def store(tmp_path: Path) -> Iterator[FeatureStore]:
    request = RequestSource(
        name="request", schema=[Field(name=n, dtype=t) for n, t in DTYPES.items()]
    )

    @on_demand_feature_view(
        sources=[request],
        # Python mode infers 64-bit outputs from native ints and floats.
        schema=[
            Field(name=f"{n}_out", dtype={Int32: Int64, Float32: Float64}.get(t, t))
            for n, t in DTYPES.items()
        ],
        mode="python",
    )
    def echo(inputs: dict[str, Any]) -> dict[str, Any]:
        return {f"{name}_out": inputs[name] for name in DTYPES}

    @on_demand_feature_view(
        sources=[request], schema=[Field(name="total", dtype=Float64)], mode="python"
    )
    def add(inputs: dict[str, Any]) -> dict[str, Any]:
        return {
            "total": [
                a + b for a, b in zip(inputs["int64"], inputs["float64"], strict=True)
            ]
        }

    store = FeatureStore(
        config=RepoConfig(
            project="test",
            registry=str(tmp_path / "registry.db"),
            provider="local",
            online_store={"type": "sqlite", "path": str(tmp_path / "online.db")},
            entity_key_serialization_version=3,
        )
    )
    store.apply([echo, add])
    with patch("feast.cli.features.create_feature_store", return_value=store):
        yield store


def _get_online_features(ref: str, **request_data: str) -> Result:
    values = {
        "int32": "1",
        "int64": "2",
        "float32": "0.5",
        "float64": "3",
        "bool": "false",
        "string": "7",
        **request_data,
    }
    args = ["get-online-features", "-f", ref]
    for name, value in values.items():
        args += ["-e", f"{name}={value}"]
    return CliRunner().invoke(cli, args)


def test_request_data_is_converted_to_its_declared_type(store: FeatureStore) -> None:
    result = _get_online_features("add:total")
    assert result.exit_code == 0, result.exception
    assert json.loads(result.output)["total"] == [5.0]


@pytest.mark.parametrize(
    "name, expected",
    [
        ("int32", 1),
        ("int64", 2),
        ("float32", 0.5),
        ("float64", 3.0),
        ("bool", False),
        ("string", "7"),
    ],
)
def test_request_data_types(store: FeatureStore, name: str, expected: Any) -> None:
    result = _get_online_features(f"echo:{name}_out")
    assert result.exit_code == 0, result.exception
    value = json.loads(result.output)[f"{name}_out"][0]
    assert value == expected
    assert type(value) is type(expected)


def test_invalid_request_data_is_a_usage_error(store: FeatureStore) -> None:
    result = _get_online_features("add:total", int64="many")
    assert result.exit_code == 2
    assert "Invalid value for 'int64': 'many' is not a valid integer." in result.output
