# Copyright 2025 The Feast Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import math

import pandas as pd
import pyarrow as pa
import pytest

from feast.online_response import _ALL_MISSING_ARROW_TYPES, OnlineResponse
from feast.protos.feast.serving.ServingService_pb2 import GetOnlineFeaturesResponse
from feast.protos.feast.types.Value_pb2 import (
    BoolList,
    BytesList,
    DoubleList,
    FloatList,
    Int32List,
    Int64List,
    StringList,
    StringSet,
    Value,
)
from feast.value_type import ValueType


def _response(feature_name, values, feature_types=None):
    resp = GetOnlineFeaturesResponse()
    resp.metadata.feature_names.val.extend([feature_name])
    vector = resp.results.add()
    for v in values:
        vector.values.append(v)
    return OnlineResponse(resp, feature_types=feature_types)


@pytest.mark.parametrize("number", [2**53 + 1, -(2**53 + 1), 2**63 - 1])
@pytest.mark.parametrize("missing_first", [False, True])
def test_to_df_preserves_large_integers_with_missing_rows(
    number: int, missing_first: bool
) -> None:
    values = [Value(int64_val=number), Value()]
    if missing_first:
        values.reverse()
    response = _response("ref", values, {"ref": ValueType.INT64})

    column = response.to_df()["ref"]

    assert int(column.dropna().iloc[0]) == number
    assert column.isna().tolist() == [missing_first, not missing_first]


def test_to_df_preserves_large_integers_without_type_metadata() -> None:
    response = _response("ref", [Value(), Value(int64_val=2**53 + 1)])
    for seconds in (0, 123):
        response.proto.results[0].event_timestamps.add(seconds=seconds)

    frame = response.to_df(include_event_timestamps=True)

    assert int(frame["ref"].iloc[1]) == 2**53 + 1
    assert frame["ref__ts"].tolist() == [0, 123]


def test_to_df_keeps_inferred_types_for_other_columns() -> None:
    proto = GetOnlineFeaturesResponse()
    proto.metadata.feature_names.val.extend(["id", "count", "score", "flag"])
    proto.results.add().values.extend([Value(int64_val=2**53 + 1), Value(int64_val=2)])
    proto.results.add().values.extend([Value(int64_val=1), Value()])
    proto.results.add().values.extend([Value(double_val=0.5), Value()])
    proto.results.add().values.extend([Value(bool_val=True), Value()])
    response = OnlineResponse(proto)
    pd.testing.assert_frame_equal(response.to_df(), pd.DataFrame(response.to_dict()))


@pytest.mark.parametrize("other", ["true", "0.5", str(2**63)])
def test_to_df_leaves_mixed_or_out_of_range_json_to_pandas(other: str) -> None:
    response = _response(
        "data",
        [Value(json_val=str(2**53 + 1)), Value(json_val=other), Value()],
    )

    pd.testing.assert_frame_equal(response.to_df(), pd.DataFrame(response.to_dict()))


def _export_columns(
    response: OnlineResponse, method: str, **kwargs: bool
) -> dict[str, list[object]]:
    if method == "to_df":
        return response.to_df(**kwargs).to_dict(orient="list")
    if method == "to_arrow":
        return response.to_arrow(**kwargs).to_pydict()
    return response.to_dict(**kwargs)


@pytest.mark.parametrize("names", [("score", "score__ts"), ("score__ts", "score")])
@pytest.mark.parametrize("method", ["to_dict", "to_df", "to_arrow"])
def test_event_timestamp_column_collision(names: tuple[str, str], method: str) -> None:
    proto = GetOnlineFeaturesResponse()
    values = {"score": 12, "score__ts": 98}
    for name in names:
        proto.metadata.feature_names.val.append(name)
        vector = proto.results.add()
        vector.values.add(int64_val=values[name])
        vector.event_timestamps.add(seconds=123)

    response = OnlineResponse(proto)
    columns = _export_columns(response, method)
    assert list(columns.items()) == [(name, [values[name]]) for name in names]
    with pytest.raises(ValueError, match="score__ts"):
        _export_columns(response, method, include_event_timestamps=True)


def test_join_key_timestamp_collision_precedes_value_decoding() -> None:
    # The join key is returned even when user_id__ts is the only requested feature.
    proto = GetOnlineFeaturesResponse()
    proto.metadata.feature_names.val.extend(["user_id__ts", "user_id"])
    feature = proto.results.add()
    feature.event_timestamps.add(seconds=123)
    # The first instant of year 10000 UTC is outside Python's datetime range.
    feature.values.add().zoned_timestamp_val.unix_timestamp = 253402300800
    key = proto.results.add()
    key.values.add(int64_val=1)
    key.event_timestamps.add(seconds=0)

    with pytest.raises(ValueError, match="user_id__ts.*include_event_timestamps=False"):
        OnlineResponse(proto).to_dict(include_event_timestamps=True)


@pytest.mark.parametrize("method", ["to_dict", "to_df", "to_arrow"])
def test_event_timestamp_for_feature_with_timestamp_suffix(method: str) -> None:
    response = _response("score__ts", [Value(int64_val=98)])
    response.proto.results[0].event_timestamps.add(seconds=123)

    columns = _export_columns(response, method, include_event_timestamps=True)
    assert list(columns.items()) == [("score__ts", [98]), ("score__ts__ts", [123])]


def test_to_tensor_string_feature_with_missing_first_row():
    # driver 0 is not in the online store -> null; driver 1 has a name.
    response = _response("name", [Value(), Value(string_val="John")])

    assert response.to_dict() == {"name": [None, "John"]}

    tensors = response.to_tensor()

    assert isinstance(tensors["name"], list)
    assert math.isnan(tensors["name"][0])
    assert tensors["name"][1] == "John"


def test_to_tensor_numeric_feature_all_missing_still_tensor():
    response = _response("trips", [Value(), Value()])

    tensors = response.to_tensor()

    # numeric-looking default keeps the tensor path (regression guard)
    assert hasattr(tensors["trips"], "shape")
    assert tensors["trips"].shape[0] == 2


_UUID = "00000000-0000-0000-0000-000000000001"


_PRESENT_VALUES = [
    (ValueType.INT32, Value(int32_val=1)),
    (ValueType.INT64, Value(int64_val=1)),
    (ValueType.FLOAT, Value(float_val=0.5)),
    (ValueType.DOUBLE, Value(double_val=0.5)),
    (ValueType.STRING, Value(string_val="a")),
    (ValueType.BYTES, Value(bytes_val=b"a")),
    (ValueType.PDF_BYTES, Value(bytes_val=b"%PDF")),
    (ValueType.IMAGE_BYTES, Value(bytes_val=b"\x89PNG")),
    (ValueType.BOOL, Value(bool_val=True)),
    (ValueType.UNIX_TIMESTAMP, Value(unix_timestamp_val=1700000000)),
    (ValueType.UUID, Value(uuid_val=_UUID)),
    (ValueType.TIME_UUID, Value(time_uuid_val=_UUID)),
    (ValueType.INT32_LIST, Value(int32_list_val=Int32List(val=[1]))),
    (ValueType.INT64_LIST, Value(int64_list_val=Int64List(val=[1]))),
    (ValueType.FLOAT_LIST, Value(float_list_val=FloatList(val=[0.5]))),
    (ValueType.DOUBLE_LIST, Value(double_list_val=DoubleList(val=[0.5]))),
    (ValueType.STRING_LIST, Value(string_list_val=StringList(val=["a"]))),
    (ValueType.BYTES_LIST, Value(bytes_list_val=BytesList(val=[b"a"]))),
    (ValueType.BOOL_LIST, Value(bool_list_val=BoolList(val=[True]))),
    (
        ValueType.UNIX_TIMESTAMP_LIST,
        Value(unix_timestamp_list_val=Int64List(val=[1700000000])),
    ),
    (ValueType.UUID_LIST, Value(uuid_list_val=StringList(val=[_UUID]))),
    (ValueType.TIME_UUID_LIST, Value(time_uuid_list_val=StringList(val=[_UUID]))),
]


@pytest.mark.parametrize(
    "value_type,present",
    _PRESENT_VALUES,
    ids=[value_type.name for value_type, _ in _PRESENT_VALUES],
)
def test_to_arrow_all_missing_feature_keeps_its_type(value_type, present):
    # A batch where no entity has the feature must not change the column type.
    found = _response("f", [present, Value()], {"f": value_type})
    missing = _response("f", [Value(), Value()], {"f": value_type})

    expected = found.to_arrow().schema.field("f").type
    table = missing.to_arrow()

    assert table.schema.field("f").type == expected
    assert table.column("f").to_pylist() == [None, None]


def test_to_arrow_all_missing_cases_cover_every_mapped_type():
    assert {value_type for value_type, _ in _PRESENT_VALUES} == set(
        _ALL_MISSING_ARROW_TYPES
    )


def test_to_arrow_all_missing_feature_with_full_feature_name():
    response = _response(
        "driver_fv__trips",
        [Value(), Value()],
        {"trips": ValueType.INT64, "driver_fv__trips": ValueType.INT64},
    )

    assert response.to_arrow().schema.field("driver_fv__trips").type == pa.int64()


def test_to_arrow_all_missing_feature_without_known_type_stays_null():
    response = _response("f", [Value(), Value()], {})

    assert response.to_arrow().schema.field("f").type == pa.null()


def test_to_arrow_partially_missing_feature_is_unchanged():
    response = _response("f", [Value(float_val=0.5), Value()], {"f": ValueType.FLOAT})

    table = response.to_arrow()

    assert table.schema.field("f").type == pa.float64()
    assert table.column("f").to_pylist() == [0.5, None]


def test_to_arrow_zero_rows_keeps_feature_type():
    response = _response("f", [], {"f": ValueType.INT64})

    table = response.to_arrow()

    assert table.num_rows == 0
    assert table.schema.field("f").type == pa.int64()


_UUID_COLLECTIONS = [
    ("uuid_list_val", StringList),
    ("time_uuid_list_val", StringList),
    ("uuid_set_val", StringSet),
    ("time_uuid_set_val", StringSet),
]


@pytest.mark.parametrize(
    "field,collection",
    _UUID_COLLECTIONS,
    ids=[field for field, _ in _UUID_COLLECTIONS],
)
def test_to_arrow_uuid_collection_after_an_empty_one(field, collection):
    # An entity whose UUID list or set is empty must not decide how the
    # UUIDs of the next entities are converted.
    response = _response(
        "f",
        [
            Value(**{field: collection(val=[])}),
            Value(**{field: collection(val=[_UUID])}),
        ],
    )

    assert response.to_arrow().column("f").to_pylist() == [[], [_UUID]]
