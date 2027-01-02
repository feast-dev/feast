from pathlib import Path
from unittest.mock import patch

import pytest

from feast import Entity, FeatureStore, ValueType

pytest.importorskip("boto3")


def test_apply_uses_lambda_config_from_yaml(tmp_path: Path) -> None:
    role = "arn:aws:iam::123456789012:role/feast"
    image = "123456789012.dkr.ecr.us-west-2.amazonaws.com/feast:v1"
    (tmp_path / "feature_store.yaml").write_text(
        f"""project: demo
provider: local
registry: registry.db
online_store: {{type: sqlite, path: online.db}}
entity_key_serialization_version: 3
batch_engine:
  type: lambda
  lambda_role: {role}
  materialization_image: {image}
"""
    )
    driver = Entity(name="driver", join_keys=["driver_id"], value_type=ValueType.INT64)

    with patch("boto3.client") as client:
        FeatureStore(repo_path=str(tmp_path)).apply([driver])

    create = client.return_value.create_function
    create.assert_called_once()
    assert create.call_args.kwargs["Role"] == role
    assert create.call_args.kwargs["Code"] == {"ImageUri": image}
