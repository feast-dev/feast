import json
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any
from unittest.mock import Mock, patch
from uuid import UUID

import pytest
from click.testing import CliRunner

from feast import ValueType
from feast.cli.cli import cli
from feast.online_response import OnlineResponse
from feast.protos.feast.serving.ServingService_pb2 import GetOnlineFeaturesResponse
from feast.type_map import python_values_to_proto_values

NOON = datetime(2026, 1, 2, 12, tzinfo=timezone.utc)
RIDE = UUID("12345678-1234-5678-1234-567812345678")


@pytest.mark.parametrize(
    "value_type, value, expected",
    [
        (ValueType.UNIX_TIMESTAMP, NOON, "2026-01-02T12:00:00+00:00"),
        (ValueType.UNIX_TIMESTAMP_LIST, [NOON], ["2026-01-02T12:00:00+00:00"]),
        (ValueType.BYTES, b"\x00\xff", "AP8="),
        (ValueType.UUID, RIDE, str(RIDE)),
        (ValueType.DECIMAL, Decimal("1.50"), "1.50"),
        (ValueType.STRING_SET, {"a"}, ["a"]),
        (ValueType.SCALAR_MAP, {RIDE: NOON}, {str(RIDE): "2026-01-02T12:00:00+00:00"}),
    ],
)
def test_get_online_features_prints_types_json_does_not_have(
    value_type: ValueType, value: Any, expected: Any
) -> None:
    response = GetOnlineFeaturesResponse()
    response.metadata.feature_names.val.append("feature")
    response.results.add().values.extend(
        python_values_to_proto_values([value, None], value_type)
    )
    store = Mock()
    store.get_online_features.return_value = OnlineResponse(
        response, feature_types={"feature": value_type}
    )

    with patch("feast.cli.features.create_feature_store", return_value=store):
        result = CliRunner().invoke(
            cli, ["get-online-features", "-e", "driver_id=1", "-f", "stats:feature"]
        )

    assert result.exit_code == 0, result.exception
    assert json.loads(result.output) == {"feature": [expected, None]}
