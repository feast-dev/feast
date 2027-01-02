import decimal
import subprocess
import sys
import time
import uuid
from datetime import date, datetime, timedelta, timezone, tzinfo
from typing import Callable

import numpy as np
import pandas as pd
import pyarrow
import pytest

from feast.protos.feast.types.Value_pb2 import Map, MapList
from feast.protos.feast.types.Value_pb2 import Value as ProtoValue
from feast.type_map import (
    _convert_value_type_str_to_value_type,
    _python_dict_to_map_proto,
    _python_list_to_map_list_proto,
    _python_value_to_map_key_proto,
    arrow_to_pg_type,
    convert_scalar_column,
    feast_value_type_to_pa,
    feast_value_type_to_pandas_type,
    feast_value_type_to_python_type,
    mssql_to_feast_value_type,
    pa_to_athena_value_type,
    pa_to_feast_value_type,
    pa_to_mssql_type,
    pa_to_redshift_value_type,
    pg_type_to_feast_value_type,
    python_type_to_feast_value_type,
    python_values_to_proto_values,
    redshift_to_feast_value_type,
    snowflake_type_to_feast_value_type,
    spark_to_feast_value_type,
)
from feast.types import Array, from_feast_to_pyarrow_type
from feast.types import Map as FeastMap
from feast.value_type import ValueType


def test_null_unix_timestamp():
    """Test that null UnixTimestamps get converted from proto correctly."""

    data = np.array(["NaT"], dtype="datetime64")
    protos = python_values_to_proto_values(data, ValueType.UNIX_TIMESTAMP)
    converted = feast_value_type_to_python_type(protos[0])

    assert converted is None


def test_null_unix_timestamp_list():
    """Test that UnixTimestamp lists with a null get converted from proto
    correctly."""

    data = np.array([["NaT"]], dtype="datetime64")
    protos = python_values_to_proto_values(data, ValueType.UNIX_TIMESTAMP_LIST)
    converted = feast_value_type_to_python_type(protos[0])

    assert converted[0] is None


@pytest.mark.parametrize(
    "nanoseconds, expected_seconds, expected",
    [
        (
            -500000000,
            -1,
            datetime(1969, 12, 31, 23, 59, 59, tzinfo=timezone.utc),
        ),
        (
            1704067201000000000,
            1704067201,
            datetime(2024, 1, 1, 0, 0, 1, tzinfo=timezone.utc),
        ),
    ],
)
def test_unix_timestamp_list_from_nanosecond_array(
    nanoseconds: int, expected_seconds: int, expected: datetime
) -> None:
    array = pyarrow.array(
        [[nanoseconds, None]], type=pyarrow.list_(pyarrow.timestamp("ns"))
    )
    values = array.to_numpy(zero_copy_only=False)

    [proto] = python_values_to_proto_values(values, ValueType.UNIX_TIMESTAMP_LIST)

    assert proto.unix_timestamp_list_val.val[0] == expected_seconds
    assert feast_value_type_to_python_type(proto) == [expected, None]


@pytest.fixture
def non_utc_local_timezone(monkeypatch):
    """Run the test with a local timezone that is not UTC."""
    if not hasattr(time, "tzset"):
        pytest.skip("Changing the process timezone requires time.tzset")
    # POSIX fixed offset (UTC-8), so no timezone database is needed.
    monkeypatch.setenv("TZ", "UTC+8")
    time.tzset()
    assert datetime.now().astimezone().utcoffset() != timedelta(0)
    yield
    monkeypatch.undo()
    time.tzset()


class _NoOffsetTimezone(tzinfo):
    """A tzinfo whose utcoffset() is None, so datetimes using it are naive."""

    def utcoffset(self, dt):
        return None

    def dst(self, dt):
        return None

    def tzname(self, dt):
        return None


@pytest.mark.parametrize("naive_tzinfo", [None, _NoOffsetTimezone()])
@pytest.mark.parametrize(
    "value_type",
    [
        ValueType.UNIX_TIMESTAMP,
        ValueType.UNIX_TIMESTAMP_LIST,
        ValueType.UNIX_TIMESTAMP_SET,
    ],
)
def test_naive_datetime_unix_timestamp_is_utc(
    non_utc_local_timezone, value_type, naive_tzinfo
):
    """A naive datetime is read as UTC, not in the local timezone."""
    naive = datetime(2024, 7, 1, 12, 0, 0, tzinfo=naive_tzinfo)
    assert naive.utcoffset() is None
    value = naive if value_type == ValueType.UNIX_TIMESTAMP else [naive]

    proto = python_values_to_proto_values([value], value_type)[0]
    converted = feast_value_type_to_python_type(proto)

    expected = datetime(2024, 7, 1, 12, 0, 0, tzinfo=timezone.utc)
    if value_type == ValueType.UNIX_TIMESTAMP:
        assert converted == expected
    else:
        assert list(converted) == [expected]


_PRE_EPOCH_DATETIME = datetime(1969, 12, 31, 23, 59, 59, 500000, tzinfo=timezone.utc)
_PRE_EPOCH_DATETIME64 = np.datetime64("1969-12-31T23:59:59.5")


@pytest.mark.parametrize(
    "value_type, value",
    [
        (ValueType.UNIX_TIMESTAMP, _PRE_EPOCH_DATETIME),
        (ValueType.UNIX_TIMESTAMP, pd.Timestamp(_PRE_EPOCH_DATETIME)),
        (ValueType.UNIX_TIMESTAMP, _PRE_EPOCH_DATETIME64),
        (ValueType.UNIX_TIMESTAMP_LIST, [_PRE_EPOCH_DATETIME]),
        (ValueType.UNIX_TIMESTAMP_LIST, [_PRE_EPOCH_DATETIME64]),
        (ValueType.UNIX_TIMESTAMP_SET, [_PRE_EPOCH_DATETIME]),
        (ValueType.ZONED_TIMESTAMP, _PRE_EPOCH_DATETIME),
        (ValueType.ZONED_TIMESTAMP, pd.Timestamp(_PRE_EPOCH_DATETIME)),
    ],
)
def test_pre_epoch_fractional_second_floors(value_type, value):
    """A pre-1970 instant with a fractional second floors to the earlier second,
    as numpy's datetime64[s] cast does, instead of rounding up to the epoch."""
    proto = python_values_to_proto_values([value], value_type)[0]
    converted = feast_value_type_to_python_type(proto)

    expected = datetime(1969, 12, 31, 23, 59, 59, tzinfo=timezone.utc)
    if isinstance(value, list):
        assert list(converted) == [expected]
    else:
        assert converted == expected


def test_pre_epoch_fractional_second_map_key_floors():
    """A pre-1970 SCALAR_MAP datetime key floors like a UNIX_TIMESTAMP value."""
    key = _python_value_to_map_key_proto(_PRE_EPOCH_DATETIME)
    assert key.unix_timestamp_key == -1


def test_float_unix_timestamps_preserved_and_floored():
    """Finite float/numpy floating Unix timestamps are floored to seconds, while NaN maps to null."""
    values = [
        1704067200.0,
        1704067200.9,
        -0.5,
        np.float64(1704067200.0),
        np.float32(1000.0),
        float("nan"),
        np.float64("nan"),
        np.float32("nan"),
    ]
    protos = python_values_to_proto_values(values, ValueType.UNIX_TIMESTAMP)
    decoded = [feast_value_type_to_python_type(proto) for proto in protos]

    assert decoded == [
        datetime(2024, 1, 1, 0, 0, 0, tzinfo=timezone.utc),
        datetime(2024, 1, 1, 0, 0, 0, tzinfo=timezone.utc),
        datetime(1969, 12, 31, 23, 59, 59, tzinfo=timezone.utc),
        datetime(2024, 1, 1, 0, 0, 0, tzinfo=timezone.utc),
        datetime(1970, 1, 1, 0, 16, 40, tzinfo=timezone.utc),
        None,
        None,
        None,
    ]


def test_nullable_int_epoch_column_to_proto_values():
    """A pandas nullable integer epoch column (float64 with NaN) preserves non-null timestamps."""
    from feast.utils import _columns_to_proto_values

    df = pd.DataFrame({"ts": [1704067200, None]})
    batch = pyarrow.RecordBatch.from_pandas(df)
    protos = _columns_to_proto_values(batch, [("ts", ValueType.UNIX_TIMESTAMP)])["ts"]
    decoded = [feast_value_type_to_python_type(proto) for proto in protos]

    assert decoded == [datetime(2024, 1, 1, 0, 0, 0, tzinfo=timezone.utc), None]


def test_nat_and_none_unix_timestamps():
    """pd.NaT in tz-aware series and None in UNIX_TIMESTAMP_SET map to null without crashing."""
    tz_series = pd.Series([pd.Timestamp("2024-01-01", tz="UTC"), pd.NaT])
    protos = python_values_to_proto_values(
        tz_series.to_numpy(), ValueType.UNIX_TIMESTAMP
    )
    assert [feast_value_type_to_python_type(proto) for proto in protos] == [
        datetime(2024, 1, 1, 0, 0, 0, tzinfo=timezone.utc),
        None,
    ]

    ts = datetime(2024, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
    [set_proto] = python_values_to_proto_values(
        [{ts, None}], ValueType.UNIX_TIMESTAMP_SET
    )
    assert feast_value_type_to_python_type(set_proto) == {ts, None}


@pytest.mark.parametrize(
    "value_type, values, expected",
    [
        (
            ValueType.UNIX_TIMESTAMP_LIST,
            [
                pd.Timestamp("2024-01-01 12:00", tz="US/Eastern"),
                pd.Timestamp("1969-12-31 23:59:59.5"),
                pd.NaT,
                None,
            ],
            [
                datetime(2024, 1, 1, 17, 0, 0, tzinfo=timezone.utc),
                datetime(1969, 12, 31, 23, 59, 59, tzinfo=timezone.utc),
                None,
                None,
            ],
        ),
        (
            ValueType.UNIX_TIMESTAMP_SET,
            {pd.Timestamp("2024-01-01", tz="UTC"), pd.Timestamp("2024-01-02")},
            {
                datetime(2024, 1, 1, 0, 0, 0, tzinfo=timezone.utc),
                datetime(2024, 1, 2, 0, 0, 0, tzinfo=timezone.utc),
            },
        ),
        (
            ValueType.UNKNOWN,
            [pd.Timestamp("2024-01-01", tz="UTC")],
            [datetime(2024, 1, 1, 0, 0, 0, tzinfo=timezone.utc)],
        ),
    ],
)
def test_pandas_timestamps_in_unix_timestamp_collections(value_type, values, expected):
    """pd.Timestamp and pd.NaT items are accepted, as in a scalar UNIX_TIMESTAMP.

    A python-mode on demand feature view can return them for an
    Array(UnixTimestamp) field.
    """
    [proto] = python_values_to_proto_values([values], value_type)

    assert feast_value_type_to_python_type(proto) == expected


def test_python_datetime_to_int_timestamp_ndarray_fast_path():
    """1D datetime64 ndarrays use the vectorized int64 fast path; higher-D arrays raise ValueError."""
    from feast.type_map import (
        NULL_TIMESTAMP_INT_VALUE,
        _python_datetime_to_int_timestamp,
    )

    arr = np.array(
        ["2024-01-01T00:00:00", "1969-12-31T23:59:59.5", "NaT"],
        dtype="datetime64[ns]",
    )
    result = _python_datetime_to_int_timestamp(arr)
    assert isinstance(result, np.ndarray)
    assert result.dtype == np.int64
    assert result.tolist() == [1704067200, -1, NULL_TIMESTAMP_INT_VALUE]

    arr_2d = np.array([["2024-01-01T00:00:00"]], dtype="datetime64[ns]")
    with pytest.raises(ValueError, match="Only 1 dimensional arrays are supported."):
        _python_datetime_to_int_timestamp(arr_2d)


@pytest.mark.parametrize(
    "values",
    (
        np.array([True]),
        np.array([False]),
        np.array([0]),
        np.array([1]),
        [True],
        [False],
        [0],
        [1],
    ),
)
def test_python_values_to_proto_values_bool(values):
    protos = python_values_to_proto_values(values, ValueType.BOOL)
    converted = feast_value_type_to_python_type(protos[0])

    assert converted is bool(values[0])


@pytest.mark.parametrize(
    "values, value_type, expected",
    (
        (np.array([b"[1,2,3]"]), ValueType.INT64_LIST, [1, 2, 3]),
        (np.array([b"[1,2,3]"]), ValueType.INT32_LIST, [1, 2, 3]),
        (np.array([b"[1.5,2.5,3.5]"]), ValueType.FLOAT_LIST, [1.5, 2.5, 3.5]),
        (np.array([b"[1.5,2.5,3.5]"]), ValueType.DOUBLE_LIST, [1.5, 2.5, 3.5]),
        (np.array([b'["a","b","c"]']), ValueType.STRING_LIST, ["a", "b", "c"]),
        (np.array([b"[true,false]"]), ValueType.BOOL_LIST, [True, False]),
        (np.array([b"[1,0]"]), ValueType.BOOL_LIST, [True, False]),
        (np.array([None]), ValueType.INT32_LIST, None),
        (np.array([None]), ValueType.INT64_LIST, None),
        (np.array([None]), ValueType.FLOAT_LIST, None),
        (np.array([None]), ValueType.DOUBLE_LIST, None),
        (np.array([None]), ValueType.BOOL_LIST, None),
        (np.array([None]), ValueType.BYTES_LIST, None),
        (np.array([None]), ValueType.STRING_LIST, None),
        (np.array([None]), ValueType.UNIX_TIMESTAMP_LIST, None),
        ([np.array([], dtype=np.int32)], ValueType.INT32_LIST, []),
        ([np.array([], dtype=np.float32)], ValueType.FLOAT_LIST, []),
        ([np.array([], dtype=np.bool_)], ValueType.BOOL_LIST, []),
        ([b"[1,2,3]"], ValueType.INT64_LIST, [1, 2, 3]),
        ([b"[1,2,3]"], ValueType.INT32_LIST, [1, 2, 3]),
        ([b"[1.5,2.5,3.5]"], ValueType.FLOAT_LIST, [1.5, 2.5, 3.5]),
        ([b"[1.5,2.5,3.5]"], ValueType.DOUBLE_LIST, [1.5, 2.5, 3.5]),
        ([b'["a","b","c"]'], ValueType.STRING_LIST, ["a", "b", "c"]),
        ([b"[true,false]"], ValueType.BOOL_LIST, [True, False]),
        ([b"[1,0]"], ValueType.BOOL_LIST, [True, False]),
        ([None], ValueType.STRING_LIST, None),
    ),
)
def test_python_values_to_proto_values_bytes_to_list(values, value_type, expected):
    protos = python_values_to_proto_values(values, value_type)
    converted = feast_value_type_to_python_type(protos[0])
    assert converted == expected


@pytest.mark.parametrize(
    "value_type", [ValueType.BYTES, ValueType.PDF_BYTES, ValueType.IMAGE_BYTES]
)
def test_python_values_to_proto_values_binary(value_type):
    protos = python_values_to_proto_values([b"%PDF-1.3", None], value_type)
    assert feast_value_type_to_python_type(protos[0]) == b"%PDF-1.3"
    assert feast_value_type_to_python_type(protos[1]) is None


@pytest.mark.parametrize(
    "value_type",
    [ValueType.BYTES, ValueType.PDF_BYTES, ValueType.IMAGE_BYTES, ValueType.UNKNOWN],
)
@pytest.mark.parametrize("values", [[b""], [b"", None], [None, b""]])
def test_empty_bytes_round_trip(
    value_type: ValueType, values: list[bytes | None]
) -> None:
    protos = python_values_to_proto_values(values, value_type)

    assert protos == [
        ProtoValue() if value is None else ProtoValue(bytes_val=value)
        for value in values
    ]
    assert [feast_value_type_to_python_type(proto) for proto in protos] == values


@pytest.mark.parametrize(
    "value_type, value",
    [
        (ValueType.MAP, {"payload": b""}),
        (ValueType.SCALAR_MAP, {1: b""}),
        (ValueType.STRUCT, {"payload": b""}),
    ],
)
def test_nested_empty_bytes_round_trip(
    value_type: ValueType, value: dict[str | int, bytes]
) -> None:
    [proto] = python_values_to_proto_values([value], value_type)

    assert feast_value_type_to_python_type(proto) == value


@pytest.mark.parametrize(
    "values, value_type, expected",
    (
        ([b"[1,2]", None, b"[3]"], ValueType.INT64_LIST, [[1, 2], None, [3]]),
        ([b"[1,2]", None, b"[3]"], ValueType.INT32_LIST, [[1, 2], None, [3]]),
        ([b"[1.5]", None], ValueType.DOUBLE_LIST, [[1.5], None]),
        ([b"[1.5]", None], ValueType.FLOAT_LIST, [[1.5], None]),
        ([b'["a"]', None], ValueType.STRING_LIST, [["a"], None]),
        ([b"[true,false]", None], ValueType.BOOL_LIST, [[True, False], None]),
    ),
)
def test_python_values_to_proto_values_bytes_to_list_with_null(
    values, value_type, expected
):
    """A JSON-encoded array column keeps its nulls, as the set path already does."""
    protos = python_values_to_proto_values(values, value_type)
    assert [feast_value_type_to_python_type(proto) for proto in protos] == expected


def test_python_values_to_proto_values_bytes_to_list_not_supported():
    with pytest.raises(TypeError):
        _ = python_values_to_proto_values([b"[]"], ValueType.BYTES_LIST)


def test_python_values_to_proto_values_int_list_with_null_not_supported():
    df = pd.DataFrame({"column": [1, 2, None]})
    arr = df["column"].to_numpy()
    with pytest.raises(TypeError):
        _ = python_values_to_proto_values(arr, ValueType.INT32_LIST)


@pytest.mark.parametrize(
    "timestamps",
    [
        pd.Series(pd.to_datetime(["2024-01-01"])).astype("datetime64[us]"),
        pd.Series(pd.to_datetime(["2024-01-01"], utc=True)).astype(
            "datetime64[ms, UTC]"
        ),
        pd.Series(pd.to_datetime(["2024-01-01"], utc=True)).dt.tz_convert(
            "America/New_York"
        ),
    ],
)
def test_python_type_to_feast_value_type_timestamp_dtypes(timestamps):
    """A datetime column is a timestamp whatever its unit or timezone."""
    value_type = python_type_to_feast_value_type(
        "ts", value=timestamps.iloc[0], type_name=str(timestamps.dtype)
    )
    assert value_type == ValueType.UNIX_TIMESTAMP


@pytest.mark.parametrize(
    "values, expected",
    [
        (np.array(["red", "green"], dtype=object), ValueType.STRING_LIST),
        (np.array(["red", "green"]), ValueType.STRING_LIST),
        (np.array([b"red", b"green"]), ValueType.BYTES_LIST),
        (np.array([0, 1], dtype=object), ValueType.INT64_LIST),
    ],
)
def test_infer_numpy_list_type(values: np.ndarray, expected: ValueType) -> None:
    assert python_type_to_feast_value_type("items", values) == expected
    (proto,) = python_values_to_proto_values([values])
    assert feast_value_type_to_python_type(proto) == values.tolist()


def test_infer_empty_numpy_object_array() -> None:
    values = np.array([], dtype=object)
    assert python_type_to_feast_value_type("items", values) == ValueType.UNKNOWN


def test_infer_mixed_numpy_object_array() -> None:
    values = np.array([1, "green"], dtype=object)
    with pytest.raises(
        ValueError, match="List value type for field items is inconsistent"
    ):
        python_type_to_feast_value_type("items", values)


class TestMapTypes:
    """Test cases for MAP and MAP_LIST value types."""

    def test_simple_map_conversion(self):
        """Test basic MAP type conversion from Python dict to proto and back."""
        test_dict = {"key1": "value1", "key2": "value2", "key3": 123}

        protos = python_values_to_proto_values([test_dict], ValueType.MAP)
        converted = feast_value_type_to_python_type(protos[0])

        assert isinstance(converted, dict)
        assert converted["key1"] == "value1"
        assert converted["key2"] == "value2"
        assert converted["key3"] == 123

    def test_nested_map_conversion(self):
        """Test nested MAP type conversion."""
        test_dict = {
            "level1": {
                "level2": {"key": "deep_value", "number": 42},
                "simple": "value",
            },
            "top_level": "top_value",
        }

        protos = python_values_to_proto_values([test_dict], ValueType.MAP)
        converted = feast_value_type_to_python_type(protos[0])

        assert isinstance(converted, dict)
        assert converted["level1"]["level2"]["key"] == "deep_value"
        assert converted["level1"]["level2"]["number"] == 42
        assert converted["level1"]["simple"] == "value"
        assert converted["top_level"] == "top_value"

    def test_map_with_different_value_types(self):
        """Test MAP with various value types."""
        test_dict = {
            "string_val": "hello",
            "int_val": 42,
            "float_val": 3.14,
            "bool_val": True,
            "list_val": [1, 2, 3],
            "string_list_val": ["a", "b", "c"],
        }

        protos = python_values_to_proto_values([test_dict], ValueType.MAP)
        converted = feast_value_type_to_python_type(protos[0])

        assert converted["string_val"] == "hello"
        assert converted["int_val"] == 42
        assert converted["float_val"] == 3.14
        assert converted["bool_val"] is True
        assert converted["list_val"] == [1, 2, 3]
        assert converted["string_list_val"] == ["a", "b", "c"]

    def test_map_with_none_values(self):
        """Test MAP with None values."""
        test_dict = {"key1": "value1", "key2": None, "key3": "value3"}

        protos = python_values_to_proto_values([test_dict], ValueType.MAP)
        converted = feast_value_type_to_python_type(protos[0])

        assert converted["key1"] == "value1"
        assert converted["key2"] is None
        assert converted["key3"] == "value3"

    def test_empty_map(self):
        """Test empty MAP conversion."""
        test_dict = {}

        protos = python_values_to_proto_values([test_dict], ValueType.MAP)
        converted = feast_value_type_to_python_type(protos[0])

        assert isinstance(converted, dict)
        assert len(converted) == 0

    def test_null_map(self):
        """Test None MAP conversion."""
        protos = python_values_to_proto_values([None], ValueType.MAP)
        converted = feast_value_type_to_python_type(protos[0])

        assert converted is None

    def test_map_list_conversion(self):
        """Test basic MAP_LIST type conversion."""
        test_list = [
            {"name": "John", "age": 30},
            {"name": "Jane", "age": 25},
            {"name": "Bob", "score": 85.5},
        ]

        protos = python_values_to_proto_values([test_list], ValueType.MAP_LIST)
        converted = feast_value_type_to_python_type(protos[0])

        assert isinstance(converted, list)
        assert len(converted) == 3
        assert converted[0]["name"] == "John"
        assert converted[0]["age"] == 30
        assert converted[1]["name"] == "Jane"
        assert converted[1]["age"] == 25
        assert converted[2]["name"] == "Bob"
        assert converted[2]["score"] == 85.5

    def test_map_list_with_nested_maps(self):
        """Test MAP_LIST with nested maps."""
        test_list = [
            {"user": {"name": "John", "details": {"city": "NYC"}}, "score": 100},
            {"user": {"name": "Jane", "details": {"city": "SF"}}, "score": 95},
        ]

        protos = python_values_to_proto_values([test_list], ValueType.MAP_LIST)
        converted = feast_value_type_to_python_type(protos[0])

        assert len(converted) == 2
        assert converted[0]["user"]["name"] == "John"
        assert converted[0]["user"]["details"]["city"] == "NYC"
        assert converted[1]["user"]["name"] == "Jane"
        assert converted[1]["user"]["details"]["city"] == "SF"

    def test_map_list_with_lists_in_maps(self):
        """Test MAP_LIST where maps contain lists."""
        test_list = [
            {"name": "John", "hobbies": ["reading", "swimming"]},
            {"name": "Jane", "scores": [95, 87, 92]},
        ]

        protos = python_values_to_proto_values([test_list], ValueType.MAP_LIST)
        converted = feast_value_type_to_python_type(protos[0])

        assert converted[0]["name"] == "John"
        assert converted[0]["hobbies"] == ["reading", "swimming"]
        assert converted[1]["name"] == "Jane"
        assert converted[1]["scores"] == [95, 87, 92]

    def test_empty_map_list(self):
        """Test empty MAP_LIST conversion."""
        test_list = []

        protos = python_values_to_proto_values([test_list], ValueType.MAP_LIST)
        converted = feast_value_type_to_python_type(protos[0])

        assert isinstance(converted, list)
        assert len(converted) == 0

    def test_null_map_list(self):
        """Test None MAP_LIST conversion."""
        protos = python_values_to_proto_values([None], ValueType.MAP_LIST)
        converted = feast_value_type_to_python_type(protos[0])

        assert converted is None

    def test_map_list_with_empty_maps(self):
        """Test MAP_LIST containing empty maps."""
        test_list = [{}, {"key": "value"}, {}]

        protos = python_values_to_proto_values([test_list], ValueType.MAP_LIST)
        converted = feast_value_type_to_python_type(protos[0])

        assert len(converted) == 3
        assert len(converted[0]) == 0
        assert converted[1]["key"] == "value"
        assert len(converted[2]) == 0

    def test_python_type_inference_for_map(self):
        """Test that dictionaries are correctly inferred as MAP type."""
        test_dict = {"key1": "value1", "key2": 123}

        inferred_type = python_type_to_feast_value_type("test_field", test_dict)

        assert inferred_type == ValueType.MAP

    def test_python_type_inference_for_map_list(self):
        """Test that list of dictionaries is correctly inferred as MAP_LIST type."""
        test_list = [{"key1": "value1"}, {"key2": "value2"}]

        inferred_type = python_type_to_feast_value_type("test_field", test_list)

        assert inferred_type == ValueType.MAP_LIST

    def test_multiple_map_values(self):
        """Test conversion of multiple MAP values."""
        test_dicts = [
            {"name": "Alice", "age": 30},
            {"name": "Bob", "age": 25},
            {"name": "Charlie", "city": "NYC"},
        ]

        protos = python_values_to_proto_values(test_dicts, ValueType.MAP)
        converted_values = [feast_value_type_to_python_type(proto) for proto in protos]

        assert len(converted_values) == 3
        assert converted_values[0]["name"] == "Alice"
        assert converted_values[1]["name"] == "Bob"
        assert converted_values[2]["city"] == "NYC"

    def test_multiple_map_list_values(self):
        """Test conversion of multiple MAP_LIST values."""
        test_lists = [[{"id": 1}, {"id": 2}], [{"id": 3}, {"id": 4}], []]

        protos = python_values_to_proto_values(test_lists, ValueType.MAP_LIST)
        converted_values = [feast_value_type_to_python_type(proto) for proto in protos]

        assert len(converted_values) == 3
        assert len(converted_values[0]) == 2
        assert converted_values[0][0]["id"] == 1
        assert len(converted_values[2]) == 0

    def test_map_with_map_list_value(self):
        """Test MAP containing MAP_LIST as a value."""
        test_dict = {
            "metadata": {"version": "1.0"},
            "items": [{"name": "item1", "count": 5}, {"name": "item2", "count": 3}],
        }

        protos = python_values_to_proto_values([test_dict], ValueType.MAP)
        converted = feast_value_type_to_python_type(protos[0])

        assert converted["metadata"]["version"] == "1.0"
        assert len(converted["items"]) == 2
        assert converted["items"][0]["name"] == "item1"
        assert converted["items"][1]["count"] == 3

    @pytest.mark.parametrize(
        "invalid_value",
        [
            [{"key": "value"}, "not_a_dict", {"another": "dict"}],
            ["string1", "string2"],
            [1, 2, 3],
        ],
    )
    def test_map_list_with_invalid_items(self, invalid_value):
        """Test that MAP_LIST with non-dict items raises appropriate errors."""
        with pytest.raises((ValueError, TypeError)):
            python_values_to_proto_values([invalid_value], ValueType.MAP_LIST)

    def test_direct_proto_construction(self):
        """Test direct construction of Map and MapList proto messages."""
        # Test Map proto construction
        test_dict = {"key1": "value1", "key2": 42}
        map_proto = _python_dict_to_map_proto(test_dict)

        assert isinstance(map_proto, Map)
        assert len(map_proto.val) == 2

        # Test MapList proto construction
        test_list = [{"a": 1}, {"b": 2}]
        map_list_proto = _python_list_to_map_list_proto(test_list)

        assert isinstance(map_list_proto, MapList)
        assert len(map_list_proto.val) == 2

    def test_roundtrip_conversion_consistency(self):
        """Test that roundtrip conversion maintains data integrity."""
        original_map = {
            "string": "hello",
            "integer": 42,
            "float": 3.14159,
            "boolean": True,
            "nested": {"inner_string": "world", "inner_list": [1, 2, 3]},
            "list_of_maps": [{"item": "first"}, {"item": "second"}],
        }

        # Convert to proto and back
        protos = python_values_to_proto_values([original_map], ValueType.MAP)
        converted = feast_value_type_to_python_type(protos[0])

        # Verify all data is preserved
        assert converted["string"] == original_map["string"]
        assert converted["integer"] == original_map["integer"]
        assert converted["float"] == original_map["float"]
        assert converted["boolean"] == original_map["boolean"]
        assert (
            converted["nested"]["inner_string"]
            == original_map["nested"]["inner_string"]
        )
        assert converted["nested"]["inner_list"] == original_map["nested"]["inner_list"]
        assert len(converted["list_of_maps"]) == len(original_map["list_of_maps"])
        assert converted["list_of_maps"][0]["item"] == "first"
        assert converted["list_of_maps"][1]["item"] == "second"


class TestSetTypes:
    """Test cases for SET value types."""

    def test_simple_set_conversion(self):
        """Test basic SET type conversion from Python set to proto and back."""
        test_set = {1, 2, 3, 4, 5}

        protos = python_values_to_proto_values([test_set], ValueType.INT32_SET)
        converted = feast_value_type_to_python_type(protos[0])

        assert isinstance(converted, set)
        assert converted == test_set

    def test_string_set_conversion(self):
        """Test STRING_SET type conversion."""
        test_set = {"apple", "banana", "cherry"}

        protos = python_values_to_proto_values([test_set], ValueType.STRING_SET)
        converted = feast_value_type_to_python_type(protos[0])

        assert isinstance(converted, set)
        assert converted == test_set

    def test_float_set_conversion(self):
        """Test FLOAT_SET type conversion."""
        test_set = {1.5, 2.5, 3.5}

        protos = python_values_to_proto_values([test_set], ValueType.FLOAT_SET)
        converted = feast_value_type_to_python_type(protos[0])

        assert isinstance(converted, set)
        assert converted == test_set

    def test_bool_set_conversion(self):
        """Test BOOL_SET type conversion."""
        test_set = {True, False}

        protos = python_values_to_proto_values([test_set], ValueType.BOOL_SET)
        converted = feast_value_type_to_python_type(protos[0])

        assert isinstance(converted, set)
        assert converted == test_set

    def test_set_from_list_with_duplicates(self):
        """Test that duplicate values in lists are removed when converted to sets."""
        test_list = [1, 2, 2, 3, 3, 3, 4, 5, 5]

        protos = python_values_to_proto_values([test_list], ValueType.INT32_SET)
        converted = feast_value_type_to_python_type(protos[0])

        assert isinstance(converted, set)
        assert converted == {1, 2, 3, 4, 5}

    def test_empty_set(self):
        """Test empty SET conversion."""
        test_set = set()

        protos = python_values_to_proto_values([test_set], ValueType.STRING_SET)
        converted = feast_value_type_to_python_type(protos[0])

        assert isinstance(converted, set)
        assert len(converted) == 0

    def test_null_set(self):
        """Test None SET conversion."""
        protos = python_values_to_proto_values([None], ValueType.INT32_SET)
        converted = feast_value_type_to_python_type(protos[0])

        assert converted is None

    def test_multiple_set_values(self):
        """Test conversion of multiple set values."""
        test_sets = [{1, 2, 3}, {4, 5}, {6}]

        protos = python_values_to_proto_values(test_sets, ValueType.INT32_SET)

        assert len(protos) == 3
        assert feast_value_type_to_python_type(protos[0]) == {1, 2, 3}
        assert feast_value_type_to_python_type(protos[1]) == {4, 5}
        assert feast_value_type_to_python_type(protos[2]) == {6}


class TestMapArrowTypeSupport:
    """Test cases for MAP and MAP_LIST Arrow type conversions."""

    def test_feast_value_type_to_pa_map(self):
        """Test that ValueType.MAP converts to a PyArrow map type."""
        pa_type = feast_value_type_to_pa(ValueType.MAP)
        assert isinstance(pa_type, pyarrow.MapType)
        assert pa_type.key_type == pyarrow.string()

    def test_feast_value_type_to_pa_map_list(self):
        """Test that ValueType.MAP_LIST converts to a PyArrow list of maps."""
        pa_type = feast_value_type_to_pa(ValueType.MAP_LIST)
        assert isinstance(pa_type, pyarrow.ListType)
        assert isinstance(pa_type.value_type, pyarrow.MapType)

    def test_pa_to_feast_value_type_map(self):
        """Test that PyArrow map type string converts to ValueType.MAP."""
        result = pa_to_feast_value_type("map<string, string>")
        assert result == ValueType.MAP

    def test_pa_to_feast_value_type_map_various_value_types(self):
        """Test that various PyArrow map type strings all convert to MAP."""
        assert pa_to_feast_value_type("map<string, int64>") == ValueType.MAP
        assert pa_to_feast_value_type("map<string, double>") == ValueType.MAP
        assert pa_to_feast_value_type("map<string, binary>") == ValueType.MAP

    def test_from_feast_to_pyarrow_type_map(self):
        """Test that Feast Map type converts to PyArrow map type."""
        pa_type = from_feast_to_pyarrow_type(FeastMap)
        assert isinstance(pa_type, pyarrow.MapType)

    def test_from_feast_to_pyarrow_type_array_map(self):
        """Test that Feast Array(Map) converts to PyArrow list of maps."""
        pa_type = from_feast_to_pyarrow_type(Array(FeastMap))
        assert isinstance(pa_type, pyarrow.ListType)
        assert isinstance(pa_type.value_type, pyarrow.MapType)

    def test_convert_value_type_str_map(self):
        """Test that 'MAP' string converts to ValueType.MAP."""
        assert _convert_value_type_str_to_value_type("MAP") == ValueType.MAP

    def test_convert_value_type_str_map_list(self):
        """Test that 'MAP_LIST' string converts to ValueType.MAP_LIST."""
        assert _convert_value_type_str_to_value_type("MAP_LIST") == ValueType.MAP_LIST

    @pytest.mark.parametrize("value_type", list(ValueType), ids=lambda v: v.name)
    def test_convert_value_type_str_round_trips_every_name(self, value_type):
        """Every ValueType name converts back to that ValueType."""
        assert _convert_value_type_str_to_value_type(value_type.name) == value_type

    @pytest.mark.parametrize(
        "arrow_type, expected",
        [
            (pyarrow.int8(), "smallint"),
            (pyarrow.binary(), "bytea"),
            (pyarrow.large_binary(), "bytea"),
            (pyarrow.null(), "text"),
            (pyarrow.date32(), "date"),
            (pyarrow.date64(), "date"),
            (pyarrow.decimal128(10, 2), "numeric"),
        ],
    )
    def test_arrow_to_pg_type_uses_postgres_type_names(self, arrow_type, expected):
        """Postgres has no tinyint, binary or null type; the entity dataframe
        upload builds CREATE TABLE from these names."""
        assert arrow_to_pg_type(str(arrow_type)) == expected

    def test_arrow_to_pg_type_map(self):
        """Test that Arrow map type converts to Postgres jsonb."""
        assert arrow_to_pg_type("map<string, string>") == "jsonb"
        assert arrow_to_pg_type("map<string, int64>") == "jsonb"

    def test_pa_to_athena_value_type_unsigned_ints_widen(self):
        """Unsigned Arrow ints must widen to a signed Athena type that can
        hold their full range. Athena has no unsigned integer types, so
        mapping every uintN to tinyint (signed -128..127) overflows for any
        value above 127 in the generated CREATE TABLE DDL. Each uintN must map
        to the next-larger signed type, matching arrow_to_pg_type's widening.
        """
        assert pa_to_athena_value_type(pyarrow.uint8()) == "smallint"
        assert pa_to_athena_value_type(pyarrow.uint16()) == "int"
        assert pa_to_athena_value_type(pyarrow.uint32()) == "bigint"
        assert pa_to_athena_value_type(pyarrow.uint64()) == "bigint"

    def test_pa_to_athena_value_type_signed_ints_unchanged(self):
        """Signed Arrow ints keep their same-width Athena type (no regression)."""
        assert pa_to_athena_value_type(pyarrow.int8()) == "tinyint"
        assert pa_to_athena_value_type(pyarrow.int16()) == "smallint"
        assert pa_to_athena_value_type(pyarrow.int32()) == "int"
        assert pa_to_athena_value_type(pyarrow.int64()) == "bigint"

    def test_pg_type_to_feast_value_type_json(self):
        """Test that Postgres json/jsonb types convert to ValueType.MAP."""
        assert pg_type_to_feast_value_type("json") == ValueType.MAP
        assert pg_type_to_feast_value_type("jsonb") == ValueType.MAP

    def test_pg_type_to_feast_value_type_json_array(self):
        """Test that Postgres json[]/jsonb[] types convert to ValueType.MAP_LIST."""
        assert pg_type_to_feast_value_type("json[]") == ValueType.MAP_LIST
        assert pg_type_to_feast_value_type("jsonb[]") == ValueType.MAP_LIST

    def test_pg_type_to_feast_value_type_real(self):
        """Postgres real is single-precision (float4), so it maps to FLOAT, not DOUBLE."""
        assert pg_type_to_feast_value_type("real") == ValueType.FLOAT
        assert pg_type_to_feast_value_type("real[]") == ValueType.FLOAT_LIST

    def test_mssql_to_feast_value_type_numeric_widths(self):
        """SQL Server bigint is a 64-bit integer and float defaults to float(53),
        an 8-byte double, so neither may be narrowed to a 32-bit float."""
        assert mssql_to_feast_value_type("bigint") == ValueType.INT64
        assert mssql_to_feast_value_type("float") == ValueType.DOUBLE
        assert mssql_to_feast_value_type("real") == ValueType.FLOAT
        assert mssql_to_feast_value_type("int") == ValueType.INT32

    def test_mssql_to_feast_value_type_decimal_numeric(self):
        """SQL Server DECIMAL/NUMERIC are exact numeric types, so schema
        inference must map them to ValueType.DECIMAL instead of rejecting any
        table that contains such a column."""
        assert mssql_to_feast_value_type("decimal") == ValueType.DECIMAL
        assert mssql_to_feast_value_type("numeric") == ValueType.DECIMAL

    @pytest.mark.parametrize(
        "sql_type", ["datetime2", "smalldatetime", "datetime", "date", "datetimeoffset"]
    )
    @pytest.mark.parametrize("spelling", [str.lower, str.upper, str.title])
    def test_mssql_to_feast_value_type_temporal_types(
        self, sql_type: str, spelling: Callable[[str], str]
    ) -> None:
        """Temporal feature columns must resolve during SQL Server schema inference."""
        assert mssql_to_feast_value_type(spelling(sql_type)) == ValueType.UNIX_TIMESTAMP

    def test_pa_to_mssql_type_unsigned_ints_widen(self):
        """MSSQL integer types are signed, except tinyint (unsigned 0..255),
        which already covers the full uint8 range. uint16/uint32 must widen to
        the next larger signed type to avoid overflow in the generated DDL."""
        assert pa_to_mssql_type(pyarrow.uint8()) == "tinyint"
        assert pa_to_mssql_type(pyarrow.uint16()) == "int"
        assert pa_to_mssql_type(pyarrow.uint32()) == "bigint"
        assert pa_to_mssql_type(pyarrow.uint64()) == "bigint"

    def test_snowflake_variant_to_map(self):
        """Test that Snowflake VARIANT/OBJECT types convert to ValueType.MAP."""
        assert snowflake_type_to_feast_value_type("VARIANT") == ValueType.MAP
        assert snowflake_type_to_feast_value_type("OBJECT") == ValueType.MAP

    def test_redshift_super_to_map(self):
        """Test that Redshift super type converts to ValueType.MAP."""
        assert redshift_to_feast_value_type("super") == ValueType.MAP

    def test_map_roundtrip_proto_to_arrow_type(self):
        """Test that MAP type survives a full conversion roundtrip."""
        pa_type = feast_value_type_to_pa(ValueType.MAP)
        pa_type_str = str(pa_type)
        roundtrip = pa_to_feast_value_type(pa_type_str)
        assert roundtrip == ValueType.MAP

    def test_spark_map_to_feast(self):
        """Test that Spark map types convert to ValueType.MAP."""
        assert spark_to_feast_value_type("map<string,string>") == ValueType.MAP
        assert spark_to_feast_value_type("map<string,int>") == ValueType.MAP
        assert spark_to_feast_value_type("MAP<STRING,DOUBLE>") == ValueType.MAP

    def test_spark_array_map_to_feast(self):
        """Test that Spark array<map<...>> types convert to ValueType.MAP_LIST."""
        assert (
            spark_to_feast_value_type("array<map<string,string>>") == ValueType.MAP_LIST
        )

    def test_spark_unknown_still_returns_null(self):
        """Test that unrecognized Spark types still return NULL."""
        assert spark_to_feast_value_type("interval") == ValueType.NULL

    def test_spark_struct_to_feast_struct(self):
        """Test that Spark struct types now convert to ValueType.STRUCT."""
        assert spark_to_feast_value_type("struct<a:int>") == ValueType.STRUCT


class TestEnableValidationOnFeatureView:
    """Test that enable_validation is a real parameter on FeatureView."""

    def test_feature_view_has_enable_validation_default_false(self):
        """Test that FeatureView has enable_validation defaulting to False."""
        import inspect

        from feast.feature_view import FeatureView

        sig = inspect.signature(FeatureView.__init__)
        assert "enable_validation" in sig.parameters
        assert sig.parameters["enable_validation"].default is False

    def test_batch_feature_view_has_enable_validation(self):
        """Test that BatchFeatureView has enable_validation parameter."""
        import inspect

        from feast.batch_feature_view import BatchFeatureView

        sig = inspect.signature(BatchFeatureView.__init__)
        assert "enable_validation" in sig.parameters
        assert sig.parameters["enable_validation"].default is False

    def test_stream_feature_view_has_enable_validation(self):
        """Test that StreamFeatureView has enable_validation parameter."""
        import inspect

        from feast.stream_feature_view import StreamFeatureView

        sig = inspect.signature(StreamFeatureView.__init__)
        assert "enable_validation" in sig.parameters
        assert sig.parameters["enable_validation"].default is False


class TestDecimalDdlTypes:
    """Arrow decimals must map to ``decimal(p,s)`` in warehouse DDL."""

    def test_pa_to_redshift_value_type_decimal(self):
        assert pa_to_redshift_value_type(pyarrow.decimal128(10, 2)) == "decimal(10,2)"
        assert pa_to_redshift_value_type(pyarrow.decimal128(38, 37)) == "decimal(38,37)"

    def test_pa_to_athena_value_type_decimal(self):
        assert pa_to_athena_value_type(pyarrow.decimal128(10, 2)) == "decimal(10,2)"

    def test_pa_to_mssql_type_decimal(self):
        assert pa_to_mssql_type(pyarrow.decimal128(10, 2)) == "decimal(10,2)"
        assert pa_to_mssql_type(pyarrow.decimal128(38, 37)) == "decimal(38,37)"


class TestRedshiftDynamoDBMapSupport:
    """Test cases for DynamoDB + Redshift map type round-trips."""

    def test_pa_to_redshift_value_type_map(self):
        """Test that Arrow map type maps to Redshift 'super' type."""
        pa_type = feast_value_type_to_pa(ValueType.MAP)
        assert pa_to_redshift_value_type(pa_type) == "super"

    def test_pa_to_redshift_value_type_map_list(self):
        """Test that Arrow list-of-map type maps to Redshift 'super' type."""
        pa_type = feast_value_type_to_pa(ValueType.MAP_LIST)
        assert pa_to_redshift_value_type(pa_type) == "super"

    def test_json_string_to_map_proto(self):
        """Test that JSON strings are parsed to MAP protos during materialization."""
        json_str = '{"key1": "value1", "key2": "value2"}'
        protos = python_values_to_proto_values([json_str], ValueType.MAP)
        converted = feast_value_type_to_python_type(protos[0])
        assert isinstance(converted, dict)
        assert converted["key1"] == "value1"
        assert converted["key2"] == "value2"

    def test_json_string_to_map_list_proto(self):
        """Test that JSON strings are parsed to MAP_LIST protos during materialization."""
        json_str = '[{"a": "1"}, {"b": "2"}]'
        protos = python_values_to_proto_values([json_str], ValueType.MAP_LIST)
        converted = feast_value_type_to_python_type(protos[0])
        assert isinstance(converted, list)
        assert len(converted) == 2
        assert converted[0]["a"] == "1"

    def test_dict_still_works_for_map(self):
        """Test that regular Python dicts still work for MAP (no regression)."""
        test_dict = {"x": "y", "a": 1}
        protos = python_values_to_proto_values([test_dict], ValueType.MAP)
        converted = feast_value_type_to_python_type(protos[0])
        assert isinstance(converted, dict)
        assert converted["x"] == "y"

    def test_none_map_still_works(self):
        """Test that None MAP values still produce empty proto (no regression)."""
        protos = python_values_to_proto_values([None], ValueType.MAP)
        converted = feast_value_type_to_python_type(protos[0])
        assert converted is None

    def test_redshift_super_roundtrip(self):
        """Test full type conversion roundtrip: Redshift super → Feast MAP → Arrow → Redshift super."""
        feast_type = redshift_to_feast_value_type("super")
        assert feast_type == ValueType.MAP
        pa_type = feast_value_type_to_pa(feast_type)
        redshift_type = pa_to_redshift_value_type(pa_type)
        assert redshift_type == "super"


class TestJsonTypeSupport:
    """Test cases for JSON value type."""

    def test_simple_json_conversion(self):
        """Test basic JSON type conversion: Python dict -> proto (json_val) -> Python."""
        test_data = {"name": "Alice", "age": 30, "active": True}
        protos = python_values_to_proto_values([test_data], ValueType.JSON)
        converted = feast_value_type_to_python_type(protos[0])

        assert isinstance(converted, dict)
        assert converted["name"] == "Alice"
        assert converted["age"] == 30
        assert converted["active"] is True

    def test_json_string_passthrough(self):
        """Test that a raw JSON string is stored and returned correctly."""
        json_str = '{"key": "value", "count": 42}'
        protos = python_values_to_proto_values([json_str], ValueType.JSON)
        converted = feast_value_type_to_python_type(protos[0])

        assert isinstance(converted, dict)
        assert converted["key"] == "value"
        assert converted["count"] == 42

    def test_json_array_value(self):
        """Test JSON type with an array as the top-level value."""
        test_data = [1, 2, 3, "four"]
        protos = python_values_to_proto_values([test_data], ValueType.JSON)
        converted = feast_value_type_to_python_type(protos[0])

        assert isinstance(converted, list)
        assert converted == [1, 2, 3, "four"]

    def test_json_nested(self):
        """Test deeply nested JSON structures."""
        test_data = {
            "level1": {"level2": {"level3": {"value": "deep"}}},
            "array": [{"a": 1}, {"b": 2}],
        }
        protos = python_values_to_proto_values([test_data], ValueType.JSON)
        converted = feast_value_type_to_python_type(protos[0])

        assert converted["level1"]["level2"]["level3"]["value"] == "deep"
        assert converted["array"][0]["a"] == 1

    def test_null_json(self):
        """Test None JSON conversion."""
        protos = python_values_to_proto_values([None], ValueType.JSON)
        converted = feast_value_type_to_python_type(protos[0])
        assert converted is None

    def test_json_list_conversion(self):
        """Test JSON_LIST type conversion."""
        test_data = [
            {"name": "Alice"},
            '{"name": "Bob"}',
            {"count": 42},
        ]
        protos = python_values_to_proto_values([test_data], ValueType.JSON_LIST)
        converted = feast_value_type_to_python_type(protos[0])

        assert isinstance(converted, list)
        assert len(converted) == 3
        assert converted[0] == {"name": "Alice"}
        assert converted[1] == {"name": "Bob"}
        assert converted[2] == {"count": 42}

    def test_null_json_list(self):
        """Test None JSON_LIST conversion."""
        protos = python_values_to_proto_values([None], ValueType.JSON_LIST)
        converted = feast_value_type_to_python_type(protos[0])
        assert converted is None

    def test_multiple_json_values(self):
        """Test conversion of multiple JSON values."""
        test_values = [
            {"x": 1},
            {"y": 2},
            None,
            {"z": 3},
        ]
        protos = python_values_to_proto_values(test_values, ValueType.JSON)
        converted = [feast_value_type_to_python_type(p) for p in protos]

        assert converted[0] == {"x": 1}
        assert converted[1] == {"y": 2}
        assert converted[2] is None
        assert converted[3] == {"z": 3}

    def test_feast_value_type_to_pa_json(self):
        """Test that ValueType.JSON converts to PyArrow large_string."""
        pa_type = feast_value_type_to_pa(ValueType.JSON)
        assert pa_type == pyarrow.large_string()

    def test_feast_value_type_to_pa_json_list(self):
        """Test that ValueType.JSON_LIST converts to PyArrow list of large_string."""
        pa_type = feast_value_type_to_pa(ValueType.JSON_LIST)
        assert isinstance(pa_type, pyarrow.ListType)
        assert pa_type.value_type == pyarrow.large_string()

    def test_convert_value_type_str_json(self):
        """Test that 'JSON' string converts to ValueType.JSON."""
        assert _convert_value_type_str_to_value_type("JSON") == ValueType.JSON
        assert _convert_value_type_str_to_value_type("JSON_LIST") == ValueType.JSON_LIST

    def test_arrow_to_pg_type_json(self):
        """Test that Arrow large_string converts to Postgres jsonb."""
        assert arrow_to_pg_type("large_string") == "jsonb"

    def test_bq_json_to_feast(self):
        """Test that BigQuery JSON type converts to ValueType.JSON."""
        from feast.type_map import bq_to_feast_value_type

        assert bq_to_feast_value_type("JSON") == ValueType.JSON

    def test_spark_struct_not_json(self):
        """Test that Spark struct types map to STRUCT not JSON."""
        assert spark_to_feast_value_type("struct<a:int,b:string>") == ValueType.STRUCT

    def test_snowflake_json_to_feast(self):
        """Test that Snowflake JSON type converts to ValueType.JSON."""
        assert snowflake_type_to_feast_value_type("JSON") == ValueType.JSON

    def test_json_feast_type_aliases(self):
        """Test Json FeastType alias and conversions."""
        from feast.types import Json, from_feast_to_pyarrow_type

        pa_type = from_feast_to_pyarrow_type(Json)
        assert pa_type == pyarrow.large_string()

    def test_json_value_types_mapping(self):
        """Test JSON types in VALUE_TYPES_TO_FEAST_TYPES."""
        from feast.types import VALUE_TYPES_TO_FEAST_TYPES, Json

        assert VALUE_TYPES_TO_FEAST_TYPES[ValueType.JSON] == Json

    def test_pa_to_feast_value_type_large_string(self):
        """Test that large_string arrow type converts to ValueType.JSON."""
        result = pa_to_feast_value_type("large_string")
        assert result == ValueType.JSON


class TestStructTypeSupport:
    """Test cases for STRUCT value type."""

    def test_simple_struct_conversion(self):
        """Test basic STRUCT type conversion: Python dict -> proto (struct_val) -> Python dict."""
        test_data = {"name": "Alice", "age": 30}
        protos = python_values_to_proto_values([test_data], ValueType.STRUCT)
        converted = feast_value_type_to_python_type(protos[0])

        assert isinstance(converted, dict)
        assert converted["name"] == "Alice"
        assert converted["age"] == 30

    def test_nested_struct_conversion(self):
        """Test nested STRUCT type conversion."""
        test_data = {
            "address": {"street": "123 Main St", "city": "NYC"},
            "name": "Alice",
        }
        protos = python_values_to_proto_values([test_data], ValueType.STRUCT)
        converted = feast_value_type_to_python_type(protos[0])

        assert converted["address"]["street"] == "123 Main St"
        assert converted["address"]["city"] == "NYC"
        assert converted["name"] == "Alice"

    def test_null_struct(self):
        """Test None STRUCT conversion."""
        protos = python_values_to_proto_values([None], ValueType.STRUCT)
        converted = feast_value_type_to_python_type(protos[0])
        assert converted is None

    def test_struct_list_conversion(self):
        """Test STRUCT_LIST type conversion."""
        test_data = [
            {"name": "Alice", "age": 30},
            {"name": "Bob", "age": 25},
        ]
        protos = python_values_to_proto_values([test_data], ValueType.STRUCT_LIST)
        converted = feast_value_type_to_python_type(protos[0])

        assert isinstance(converted, list)
        assert len(converted) == 2
        assert converted[0]["name"] == "Alice"
        assert converted[1]["age"] == 25

    def test_null_struct_list(self):
        """Test None STRUCT_LIST conversion."""
        protos = python_values_to_proto_values([None], ValueType.STRUCT_LIST)
        converted = feast_value_type_to_python_type(protos[0])
        assert converted is None

    def test_multiple_struct_values(self):
        """Test conversion of multiple STRUCT values."""
        test_values = [
            {"x": 1},
            None,
            {"y": 2, "z": 3},
        ]
        protos = python_values_to_proto_values(test_values, ValueType.STRUCT)
        converted = [feast_value_type_to_python_type(p) for p in protos]

        assert converted[0] == {"x": 1}
        assert converted[1] is None
        assert converted[2] == {"y": 2, "z": 3}

    def test_struct_class_creation(self):
        """Test Struct FeastType creation and validation."""
        from feast.types import Int32, String, Struct

        struct_type = Struct({"name": String, "age": Int32})
        assert struct_type.to_value_type() == ValueType.STRUCT
        assert "name" in struct_type.fields
        assert struct_type.fields["name"] == String
        assert struct_type.fields["age"] == Int32

    def test_struct_empty_raises(self):
        """Test that empty Struct raises ValueError."""
        from feast.types import Struct

        with pytest.raises(ValueError, match="at least one field"):
            Struct({})

    def test_struct_to_pyarrow(self):
        """Test Struct type converts to PyArrow struct."""
        from feast.types import Int32, String, Struct

        struct_type = Struct({"name": String, "age": Int32})
        pa_type = struct_type.to_pyarrow_type()

        assert pyarrow.types.is_struct(pa_type)
        assert pa_type.get_field_index("name") >= 0
        assert pa_type.get_field_index("age") >= 0

    def test_struct_from_feast_to_pyarrow(self):
        """Test from_feast_to_pyarrow_type handles Struct."""
        from feast.types import Int32, String, Struct

        struct_type = Struct({"name": String, "age": Int32})
        pa_type = from_feast_to_pyarrow_type(struct_type)

        assert pyarrow.types.is_struct(pa_type)

    def test_array_of_struct(self):
        """Test Array(Struct(...)) works."""
        from feast.types import Array, Int32, String, Struct

        struct_type = Struct({"name": String, "value": Int32})
        array_type = Array(struct_type)

        assert array_type.to_value_type() == ValueType.STRUCT_LIST
        pa_type = from_feast_to_pyarrow_type(array_type)
        assert isinstance(pa_type, pyarrow.ListType)
        assert pyarrow.types.is_struct(pa_type.value_type)

    def test_feast_value_type_to_pa_struct(self):
        """Test that ValueType.STRUCT converts to PyArrow struct (empty default)."""
        pa_type = feast_value_type_to_pa(ValueType.STRUCT)
        assert pyarrow.types.is_struct(pa_type)

    def test_feast_value_type_to_pa_struct_list(self):
        """Test that ValueType.STRUCT_LIST converts to PyArrow list of struct."""
        pa_type = feast_value_type_to_pa(ValueType.STRUCT_LIST)
        assert isinstance(pa_type, pyarrow.ListType)
        assert pyarrow.types.is_struct(pa_type.value_type)

    def test_convert_value_type_str_struct(self):
        """Test that 'STRUCT' string converts to ValueType.STRUCT."""
        assert _convert_value_type_str_to_value_type("STRUCT") == ValueType.STRUCT
        assert (
            _convert_value_type_str_to_value_type("STRUCT_LIST")
            == ValueType.STRUCT_LIST
        )

    def test_spark_struct_to_feast(self):
        """Test that Spark struct types convert to ValueType.STRUCT."""
        assert spark_to_feast_value_type("struct<a:int,b:string>") == ValueType.STRUCT
        assert spark_to_feast_value_type("STRUCT<name:string>") == ValueType.STRUCT

    def test_spark_array_struct_to_feast(self):
        """Test that Spark array<struct<...>> types convert to STRUCT_LIST."""
        assert (
            spark_to_feast_value_type("array<struct<a:int>>") == ValueType.STRUCT_LIST
        )

    def test_bq_struct_to_feast(self):
        """Test that BigQuery STRUCT/RECORD types convert to ValueType.STRUCT."""
        from feast.type_map import bq_to_feast_value_type

        assert bq_to_feast_value_type("STRUCT") == ValueType.STRUCT
        assert bq_to_feast_value_type("RECORD") == ValueType.STRUCT

    def test_pa_to_feast_value_type_struct(self):
        """Test that struct arrow type string converts to ValueType.STRUCT."""
        result = pa_to_feast_value_type("struct<name: string, age: int32>")
        assert result == ValueType.STRUCT

    def test_struct_schema_persistence(self):
        """Test that Struct schema is preserved through Field serialization/deserialization."""
        from feast.field import Field
        from feast.types import Int32, String, Struct

        struct_type = Struct({"street": String, "zip": Int32})
        field = Field(name="address", dtype=struct_type)

        proto = field.to_proto()
        restored = Field.from_proto(proto)

        assert isinstance(restored.dtype, Struct)
        assert "street" in restored.dtype.fields
        assert "zip" in restored.dtype.fields
        assert restored.dtype.fields["street"] == String
        assert restored.dtype.fields["zip"] == Int32

    def test_struct_json_string_parsing(self):
        """Test that JSON string input is parsed for STRUCT type."""
        json_str = '{"name": "Alice", "score": 95}'
        protos = python_values_to_proto_values([json_str], ValueType.STRUCT)
        converted = feast_value_type_to_python_type(protos[0])

        assert isinstance(converted, dict)
        assert converted["name"] == "Alice"
        assert converted["score"] == 95

    def test_struct_equality(self):
        """Test Struct type equality."""
        from feast.types import Int32, String, Struct

        s1 = Struct({"name": String, "age": Int32})
        s2 = Struct({"name": String, "age": Int32})
        s3 = Struct({"name": String})

        assert s1 == s2
        assert s1 != s3

    def test_from_feast_type_struct(self):
        """Test from_feast_type works for Struct."""
        from feast.types import Int32, String, Struct, from_feast_type

        struct_type = Struct({"name": String, "age": Int32})
        value_type = from_feast_type(struct_type)
        assert value_type == ValueType.STRUCT

    def test_from_value_type_struct(self):
        """Test from_value_type works for STRUCT (returns placeholder)."""
        from feast.types import Struct, from_value_type

        feast_type = from_value_type(ValueType.STRUCT)
        assert isinstance(feast_type, Struct)

    def test_from_value_type_struct_list(self):
        """Test from_value_type works for STRUCT_LIST (returns placeholder Array(Struct))."""
        from feast.types import Array, Struct, from_value_type

        feast_type = from_value_type(ValueType.STRUCT_LIST)
        assert isinstance(feast_type, Array)
        assert isinstance(feast_type.base_type, Struct)


class TestJsonValidation:
    """Test JSON well-formedness validation."""

    def test_proto_conversion_valid_json_string(self):
        """Valid JSON strings should convert without error."""
        valid_json = '{"key": "value", "num": 42}'
        protos = python_values_to_proto_values([valid_json], ValueType.JSON)
        assert protos[0].json_val == valid_json

    def test_proto_conversion_invalid_json_string_raises(self):
        """Invalid JSON strings should raise ValueError during proto conversion."""
        import pytest

        invalid_json = "this is not json {{"
        with pytest.raises(ValueError, match="Invalid JSON string for JSON type"):
            python_values_to_proto_values([invalid_json], ValueType.JSON)

    def test_proto_conversion_dict_no_validation_needed(self):
        """Python dicts are valid by definition and should not raise."""
        data = {"name": "Alice", "items": [1, 2, 3]}
        protos = python_values_to_proto_values([data], ValueType.JSON)
        converted = feast_value_type_to_python_type(protos[0])
        assert converted == data

    def test_proto_conversion_list_no_validation_needed(self):
        """Python lists are valid by definition and should not raise."""
        data = [1, "two", {"three": 3}]
        protos = python_values_to_proto_values([data], ValueType.JSON)
        converted = feast_value_type_to_python_type(protos[0])
        assert converted == data

    def test_proto_conversion_none_passes(self):
        """None values should pass through without validation."""
        protos = python_values_to_proto_values([None], ValueType.JSON)
        converted = feast_value_type_to_python_type(protos[0])
        assert converted is None

    def test_proto_conversion_json_list_invalid_string_raises(self):
        """Invalid JSON strings in JSON_LIST should raise ValueError."""
        import pytest

        data = ['{"valid": true}', "not-json"]
        with pytest.raises(ValueError, match="Invalid JSON string in JSON_LIST"):
            python_values_to_proto_values([data], ValueType.JSON_LIST)

    def test_proto_conversion_json_list_valid_mixed(self):
        """JSON_LIST with valid strings and dicts should succeed."""
        data = ['{"a": 1}', {"b": 2}]
        protos = python_values_to_proto_values([data], ValueType.JSON_LIST)
        converted = feast_value_type_to_python_type(protos[0])
        assert len(converted) == 2
        assert converted[0] == {"a": 1}
        assert converted[1] == {"b": 2}

    def test_proto_conversion_json_scalar_string(self):
        """JSON scalar values like numbers-as-strings should validate."""
        protos = python_values_to_proto_values(["42"], ValueType.JSON)
        converted = feast_value_type_to_python_type(protos[0])
        assert converted == 42

    def test_proto_conversion_json_null_string(self):
        """The JSON string 'null' is valid JSON."""
        protos = python_values_to_proto_values(["null"], ValueType.JSON)
        converted = feast_value_type_to_python_type(protos[0])
        assert converted is None

    def test_proto_conversion_json_empty_string_raises(self):
        """An empty string is not valid JSON."""
        import pytest

        with pytest.raises(ValueError, match="Invalid JSON string for JSON type"):
            python_values_to_proto_values([""], ValueType.JSON)

    def test_local_validation_node_valid_json(self):
        """LocalValidationNode should accept valid JSON strings."""
        from feast.infra.compute_engines.local.nodes import LocalValidationNode

        table = pyarrow.table(
            {"config": ['{"a": 1}', '{"b": 2}', "null"]},
            schema=pyarrow.schema([pyarrow.field("config", pyarrow.string())]),
        )

        node = LocalValidationNode(
            name="test_validate",
            validation_config={
                "columns": {"config": pyarrow.large_string()},
                "json_columns": {"config"},
            },
            backend=None,
        )
        # Should not raise
        node._validate_schema(table)

    def test_local_validation_node_invalid_json(self):
        """LocalValidationNode should reject invalid JSON strings."""
        import pytest

        from feast.infra.compute_engines.local.nodes import LocalValidationNode

        table = pyarrow.table(
            {"config": ['{"valid": true}', "not-json-at-all", '{"ok": 1}']},
            schema=pyarrow.schema([pyarrow.field("config", pyarrow.string())]),
        )

        node = LocalValidationNode(
            name="test_validate",
            validation_config={
                "columns": {"config": pyarrow.large_string()},
                "json_columns": {"config"},
            },
            backend=None,
        )
        with pytest.raises(ValueError, match="invalid JSON value"):
            node._validate_schema(table)

    def test_local_validation_node_skips_nulls(self):
        """LocalValidationNode should skip null values in JSON columns."""
        from feast.infra.compute_engines.local.nodes import LocalValidationNode

        table = pyarrow.table(
            {"config": ['{"a": 1}', None, '{"b": 2}']},
            schema=pyarrow.schema([pyarrow.field("config", pyarrow.string())]),
        )

        node = LocalValidationNode(
            name="test_validate",
            validation_config={
                "columns": {"config": pyarrow.large_string()},
                "json_columns": {"config"},
            },
            backend=None,
        )
        # Should not raise
        node._validate_schema(table)

    def test_local_validation_node_no_json_columns(self):
        """LocalValidationNode should skip JSON validation if no json_columns."""
        from feast.infra.compute_engines.local.nodes import LocalValidationNode

        table = pyarrow.table(
            {"data": ["not-json"]},
            schema=pyarrow.schema([pyarrow.field("data", pyarrow.string())]),
        )

        node = LocalValidationNode(
            name="test_validate",
            validation_config={
                "columns": {"data": pyarrow.string()},
            },
            backend=None,
        )
        # Should not raise — no json_columns configured
        node._validate_schema(table)

    def test_local_validation_node_error_message_shows_row_and_detail(self):
        """Error message should include the row number and parse error."""
        import pytest

        from feast.infra.compute_engines.local.nodes import LocalValidationNode

        table = pyarrow.table(
            {"config": ['{"ok": 1}', '{"ok": 2}', "{bad}"]},
            schema=pyarrow.schema([pyarrow.field("config", pyarrow.string())]),
        )

        node = LocalValidationNode(
            name="test_validate",
            validation_config={
                "columns": {"config": pyarrow.large_string()},
                "json_columns": {"config"},
            },
            backend=None,
        )
        with pytest.raises(ValueError, match="row 2"):
            node._validate_schema(table)


class TestSparkNativeTypeValidation:
    """Test Spark-native type mapping and compatibility checking."""

    def test_feast_string_to_spark_string(self):
        from pyspark.sql.types import StringType

        from feast.infra.compute_engines.spark.nodes import from_feast_to_spark_type
        from feast.types import String

        assert from_feast_to_spark_type(String) == StringType()

    def test_feast_uuid_to_spark_string(self):
        from pyspark.sql.types import StringType

        from feast.infra.compute_engines.spark.nodes import from_feast_to_spark_type
        from feast.types import Uuid

        assert from_feast_to_spark_type(Uuid) == StringType()

    def test_feast_time_uuid_to_spark_string(self):
        from pyspark.sql.types import StringType

        from feast.infra.compute_engines.spark.nodes import from_feast_to_spark_type
        from feast.types import TimeUuid

        assert from_feast_to_spark_type(TimeUuid) == StringType()

    def test_feast_int32_to_spark_integer(self):
        from pyspark.sql.types import IntegerType

        from feast.infra.compute_engines.spark.nodes import from_feast_to_spark_type
        from feast.types import Int32

        assert from_feast_to_spark_type(Int32) == IntegerType()

    def test_feast_int64_to_spark_long(self):
        from pyspark.sql.types import LongType

        from feast.infra.compute_engines.spark.nodes import from_feast_to_spark_type
        from feast.types import Int64

        assert from_feast_to_spark_type(Int64) == LongType()

    def test_feast_float32_to_spark_float(self):
        from pyspark.sql.types import FloatType

        from feast.infra.compute_engines.spark.nodes import from_feast_to_spark_type
        from feast.types import Float32

        assert from_feast_to_spark_type(Float32) == FloatType()

    def test_feast_float64_to_spark_double(self):
        from pyspark.sql.types import DoubleType

        from feast.infra.compute_engines.spark.nodes import from_feast_to_spark_type
        from feast.types import Float64

        assert from_feast_to_spark_type(Float64) == DoubleType()

    def test_feast_bool_to_spark_boolean(self):
        from pyspark.sql.types import BooleanType

        from feast.infra.compute_engines.spark.nodes import from_feast_to_spark_type
        from feast.types import Bool

        assert from_feast_to_spark_type(Bool) == BooleanType()

    def test_feast_bytes_to_spark_binary(self):
        from pyspark.sql.types import BinaryType

        from feast.infra.compute_engines.spark.nodes import from_feast_to_spark_type
        from feast.types import Bytes

        assert from_feast_to_spark_type(Bytes) == BinaryType()

    def test_feast_pdf_bytes_to_spark_binary(self):
        from pyspark.sql.types import BinaryType

        from feast.infra.compute_engines.spark.nodes import from_feast_to_spark_type
        from feast.types import PdfBytes

        assert from_feast_to_spark_type(PdfBytes) == BinaryType()

    def test_feast_image_bytes_to_spark_binary(self):
        from pyspark.sql.types import BinaryType

        from feast.infra.compute_engines.spark.nodes import from_feast_to_spark_type
        from feast.types import ImageBytes

        assert from_feast_to_spark_type(ImageBytes) == BinaryType()

    def test_feast_timestamp_to_spark_timestamp(self):
        from pyspark.sql.types import TimestampType

        from feast.infra.compute_engines.spark.nodes import from_feast_to_spark_type
        from feast.types import UnixTimestamp

        assert from_feast_to_spark_type(UnixTimestamp) == TimestampType()

    def test_feast_zoned_timestamp_to_spark_timestamp(self):
        from pyspark.sql.types import TimestampType

        from feast.infra.compute_engines.spark.nodes import from_feast_to_spark_type
        from feast.types import ZonedTimestamp

        assert from_feast_to_spark_type(ZonedTimestamp) == TimestampType()

    def test_feast_map_to_spark_map(self):
        from pyspark.sql.types import MapType, StringType

        from feast.infra.compute_engines.spark.nodes import from_feast_to_spark_type
        from feast.types import Map

        assert from_feast_to_spark_type(Map) == MapType(StringType(), StringType())

    def test_feast_json_to_spark_string(self):
        from pyspark.sql.types import StringType

        from feast.infra.compute_engines.spark.nodes import from_feast_to_spark_type
        from feast.types import Json

        assert from_feast_to_spark_type(Json) == StringType()

    def test_feast_array_int_to_spark_array(self):
        from pyspark.sql.types import ArrayType, IntegerType

        from feast.infra.compute_engines.spark.nodes import from_feast_to_spark_type
        from feast.types import Array, Int32

        assert from_feast_to_spark_type(Array(Int32)) == ArrayType(IntegerType())

    def test_feast_array_map_to_spark_array(self):
        from pyspark.sql.types import ArrayType, MapType, StringType

        from feast.infra.compute_engines.spark.nodes import from_feast_to_spark_type
        from feast.types import Array, Map

        assert from_feast_to_spark_type(Array(Map)) == ArrayType(
            MapType(StringType(), StringType())
        )

    def test_feast_struct_to_spark_struct(self):
        from pyspark.sql.types import IntegerType, StringType, StructField, StructType

        from feast.infra.compute_engines.spark.nodes import from_feast_to_spark_type
        from feast.types import Int32, String, Struct

        struct = Struct({"name": String, "age": Int32})
        expected = StructType(
            [
                StructField("name", StringType(), True),
                StructField("age", IntegerType(), True),
            ]
        )
        assert from_feast_to_spark_type(struct) == expected

    def test_feast_array_struct_to_spark_array_struct(self):
        from pyspark.sql.types import (
            ArrayType,
            IntegerType,
            StringType,
            StructField,
            StructType,
        )

        from feast.infra.compute_engines.spark.nodes import from_feast_to_spark_type
        from feast.types import Array, Int32, String, Struct

        struct = Struct({"name": String, "age": Int32})
        expected = ArrayType(
            StructType(
                [
                    StructField("name", StringType(), True),
                    StructField("age", IntegerType(), True),
                ]
            )
        )
        assert from_feast_to_spark_type(Array(struct)) == expected

    def test_unsupported_type_returns_none(self):
        from feast.infra.compute_engines.spark.nodes import from_feast_to_spark_type
        from feast.types import Invalid

        assert from_feast_to_spark_type(Invalid) is None

    # Compatibility tests

    def test_exact_match_compatible(self):
        from pyspark.sql.types import StringType

        from feast.infra.compute_engines.spark.nodes import _spark_types_compatible

        assert _spark_types_compatible(StringType(), StringType())

    def test_map_struct_compatible(self):
        from pyspark.sql.types import MapType, StringType, StructType

        from feast.infra.compute_engines.spark.nodes import _spark_types_compatible

        assert _spark_types_compatible(
            MapType(StringType(), StringType()), StructType([])
        )

    def test_struct_map_compatible(self):
        from pyspark.sql.types import MapType, StringType, StructType

        from feast.infra.compute_engines.spark.nodes import _spark_types_compatible

        assert _spark_types_compatible(
            StructType([]), MapType(StringType(), StringType())
        )

    def test_integer_long_widening_compatible(self):
        from pyspark.sql.types import IntegerType, LongType

        from feast.infra.compute_engines.spark.nodes import _spark_types_compatible

        assert _spark_types_compatible(IntegerType(), LongType())
        assert _spark_types_compatible(LongType(), IntegerType())

    def test_float_double_widening_compatible(self):
        from pyspark.sql.types import DoubleType, FloatType

        from feast.infra.compute_engines.spark.nodes import _spark_types_compatible

        assert _spark_types_compatible(FloatType(), DoubleType())
        assert _spark_types_compatible(DoubleType(), FloatType())

    def test_string_vs_integer_incompatible(self):
        from pyspark.sql.types import IntegerType, StringType

        from feast.infra.compute_engines.spark.nodes import _spark_types_compatible

        assert not _spark_types_compatible(StringType(), IntegerType())

    def test_bool_vs_double_incompatible(self):
        from pyspark.sql.types import BooleanType, DoubleType

        from feast.infra.compute_engines.spark.nodes import _spark_types_compatible

        assert not _spark_types_compatible(BooleanType(), DoubleType())

    def test_array_element_compatibility(self):
        from pyspark.sql.types import ArrayType, IntegerType, LongType

        from feast.infra.compute_engines.spark.nodes import _spark_types_compatible

        assert _spark_types_compatible(ArrayType(IntegerType()), ArrayType(LongType()))

    def test_array_element_incompatibility(self):
        from pyspark.sql.types import ArrayType, IntegerType, StringType

        from feast.infra.compute_engines.spark.nodes import _spark_types_compatible

        assert not _spark_types_compatible(
            ArrayType(StringType()), ArrayType(IntegerType())
        )


class TestUuidTypes:
    """Test cases for UUID and TIME_UUID value types."""

    def test_uuid_string_roundtrip(self):
        """UUID string -> proto -> uuid.UUID object roundtrip."""
        test_uuid = uuid.uuid4()
        protos = python_values_to_proto_values([str(test_uuid)], ValueType.UUID)
        assert protos[0].uuid_val == str(test_uuid)

        result = feast_value_type_to_python_type(protos[0])
        assert isinstance(result, uuid.UUID)
        assert result == test_uuid

    def test_uuid_object_serialization(self):
        """uuid.UUID object -> proto serialization (str conversion automatic)."""
        test_uuid = uuid.uuid4()
        protos = python_values_to_proto_values([test_uuid], ValueType.UUID)
        assert protos[0].uuid_val == str(test_uuid)

    def test_time_uuid_roundtrip(self):
        """TIME_UUID string -> proto -> uuid.UUID object roundtrip."""
        test_uuid = uuid.uuid1()
        protos = python_values_to_proto_values([str(test_uuid)], ValueType.TIME_UUID)
        assert protos[0].time_uuid_val == str(test_uuid)

        result = feast_value_type_to_python_type(protos[0])
        assert isinstance(result, uuid.UUID)
        assert result == test_uuid

    def test_uuid_without_feature_type_returns_uuid(self):
        """With dedicated uuid_val proto field, UUID is identified without feature_type hint."""
        test_uuid = uuid.uuid4()
        protos = python_values_to_proto_values([str(test_uuid)], ValueType.UUID)

        # No feature_type hint needed — uuid_val field identifies the type
        result = feast_value_type_to_python_type(protos[0])
        assert isinstance(result, uuid.UUID)
        assert result == test_uuid

    def test_uuid_backward_compat_string_val(self):
        """UUIDs stored as string_val (old format) still work with feature_type hint."""
        from feast.protos.feast.types.Value_pb2 import Value as ProtoValue

        test_uuid = uuid.uuid4()
        # Simulate old-format proto with string_val
        proto = ProtoValue(string_val=str(test_uuid))

        # Without feature_type, returns plain string
        result = feast_value_type_to_python_type(proto)
        assert isinstance(result, str)

        # With feature_type hint, returns uuid.UUID
        result = feast_value_type_to_python_type(proto, ValueType.UUID)
        assert isinstance(result, uuid.UUID)
        assert result == test_uuid

    def test_uuid_list_roundtrip(self):
        """UUID list -> proto -> list of uuid.UUID objects roundtrip."""
        test_uuids = [uuid.uuid4(), uuid.uuid4()]
        test_uuid_strs = [str(u) for u in test_uuids]
        protos = python_values_to_proto_values([test_uuid_strs], ValueType.UUID_LIST)
        result = feast_value_type_to_python_type(protos[0])
        assert all(isinstance(r, uuid.UUID) for r in result)
        assert result == test_uuids

    def test_uuid_object_list_roundtrip(self):
        """uuid.UUID objects in list -> proto -> list of uuid.UUID roundtrip."""
        test_uuids = [uuid.uuid4(), uuid.uuid4(), uuid.uuid4()]
        protos = python_values_to_proto_values([test_uuids], ValueType.UUID_LIST)
        result = feast_value_type_to_python_type(protos[0])
        assert all(isinstance(r, uuid.UUID) for r in result)
        assert result == test_uuids

    def test_time_uuid_object_list_roundtrip(self):
        """uuid.UUID objects in TIME_UUID list -> proto -> roundtrip."""
        test_uuids = [uuid.uuid1(), uuid.uuid1()]
        protos = python_values_to_proto_values([test_uuids], ValueType.TIME_UUID_LIST)
        result = feast_value_type_to_python_type(protos[0])
        assert all(isinstance(r, uuid.UUID) for r in result)
        assert result == test_uuids

    def test_uuid_list_with_none_roundtrip(self):
        """None elements in a UUID list are read back as None."""
        test_uuid = uuid.uuid4()
        protos = python_values_to_proto_values(
            [[None, test_uuid, None]], ValueType.UUID_LIST
        )
        result = feast_value_type_to_python_type(protos[0])
        assert result == [None, test_uuid, None]

    def test_time_uuid_list_with_none_roundtrip(self):
        """None elements in a TIME_UUID list are read back as None."""
        test_uuid = uuid.uuid1()
        protos = python_values_to_proto_values(
            [[test_uuid, None]], ValueType.TIME_UUID_LIST
        )
        result = feast_value_type_to_python_type(protos[0])
        assert result == [test_uuid, None]

    def test_uuid_set_roundtrip(self):
        """UUID set -> proto -> set of uuid.UUID objects roundtrip."""
        test_uuids = {uuid.uuid4(), uuid.uuid4(), uuid.uuid4()}
        protos = python_values_to_proto_values([test_uuids], ValueType.UUID_SET)

        result = feast_value_type_to_python_type(protos[0])
        assert isinstance(result, set)
        assert all(isinstance(r, uuid.UUID) for r in result)
        assert result == test_uuids

    @pytest.mark.parametrize(
        "value_type", [ValueType.UUID_SET, ValueType.TIME_UUID_SET]
    )
    def test_uuid_set_with_none_roundtrip(self, value_type):
        """A None element in a UUID set is read back as None."""
        test_uuid = uuid.uuid4()
        protos = python_values_to_proto_values([{test_uuid, None}], value_type)
        result = feast_value_type_to_python_type(protos[0])
        assert result == {test_uuid, None}

    def test_time_uuid_set_roundtrip(self):
        """TIME_UUID set -> proto -> set of uuid.UUID objects roundtrip."""
        test_uuids = {uuid.uuid1(), uuid.uuid1()}
        protos = python_values_to_proto_values([test_uuids], ValueType.TIME_UUID_SET)

        result = feast_value_type_to_python_type(protos[0])
        assert isinstance(result, set)
        assert all(isinstance(r, uuid.UUID) for r in result)
        assert result == test_uuids

    def test_uuid_object_set_roundtrip(self):
        """uuid.UUID objects in set -> proto -> set of uuid.UUID roundtrip."""
        test_uuids = {uuid.uuid4(), uuid.uuid4()}
        protos = python_values_to_proto_values([test_uuids], ValueType.UUID_SET)

        result = feast_value_type_to_python_type(protos[0])
        assert isinstance(result, set)
        assert result == test_uuids

    def test_uuid_set_backward_compat_string_set_val(self):
        """UUIDs stored as string_set_val (old format) still work with feature_type hint."""
        from feast.protos.feast.types.Value_pb2 import StringSet
        from feast.protos.feast.types.Value_pb2 import Value as ProtoValue

        test_uuids = {uuid.uuid4(), uuid.uuid4()}
        # Simulate old-format proto with string_set_val
        proto = ProtoValue(string_set_val=StringSet(val=[str(u) for u in test_uuids]))

        # Without feature_type, returns set of strings
        result = feast_value_type_to_python_type(proto)
        assert isinstance(result, set)
        assert all(isinstance(r, str) for r in result)

        # With feature_type hint, returns set of uuid.UUID
        result = feast_value_type_to_python_type(proto, ValueType.UUID_SET)
        assert isinstance(result, set)
        assert all(isinstance(r, uuid.UUID) for r in result)
        assert result == test_uuids

    def test_pg_uuid_type_mapping(self):
        """PostgreSQL uuid type maps to ValueType.UUID."""
        assert pg_type_to_feast_value_type("uuid") == ValueType.UUID
        assert pg_type_to_feast_value_type("uuid[]") == ValueType.UUID_LIST


class TestDecimalTypes:
    """Test cases for DECIMAL, DECIMAL_LIST, and DECIMAL_SET value types."""

    def test_decimal_string_roundtrip(self):
        """Decimal string -> proto -> decimal.Decimal object roundtrip."""
        import decimal

        val = decimal.Decimal("3.14159265358979323846")
        protos = python_values_to_proto_values([str(val)], ValueType.DECIMAL)
        assert protos[0].decimal_val == str(val)

        result = feast_value_type_to_python_type(protos[0])
        assert isinstance(result, decimal.Decimal)
        assert result == val

    def test_decimal_object_serialization(self):
        """decimal.Decimal object -> proto serialization (str conversion automatic)."""
        import decimal

        val = decimal.Decimal("99.99")
        protos = python_values_to_proto_values([val], ValueType.DECIMAL)
        assert protos[0].decimal_val == "99.99"

    def test_decimal_preserves_precision(self):
        """High-precision decimal values survive the proto round-trip without loss."""
        import decimal

        high_prec = decimal.Decimal("1.23456789012345678901234567890")
        protos = python_values_to_proto_values([high_prec], ValueType.DECIMAL)
        result = feast_value_type_to_python_type(protos[0])
        assert result == high_prec

    def test_decimal_negative_value(self):
        """Negative decimal values round-trip correctly."""
        import decimal

        val = decimal.Decimal("-9876.543210")
        protos = python_values_to_proto_values([val], ValueType.DECIMAL)
        result = feast_value_type_to_python_type(protos[0])
        assert result == val

    def test_decimal_zero(self):
        """Zero decimal value round-trips correctly."""
        import decimal

        val = decimal.Decimal("0")
        protos = python_values_to_proto_values([val], ValueType.DECIMAL)
        result = feast_value_type_to_python_type(protos[0])
        assert result == val

    def test_decimal_list_roundtrip(self):
        """DECIMAL_LIST string list -> proto -> list of decimal.Decimal roundtrip."""
        import decimal

        vals = [decimal.Decimal("1.1"), decimal.Decimal("2.2"), decimal.Decimal("3.3")]
        val_strs = [str(v) for v in vals]
        protos = python_values_to_proto_values([val_strs], ValueType.DECIMAL_LIST)
        result = feast_value_type_to_python_type(protos[0])
        assert all(isinstance(r, decimal.Decimal) for r in result)
        assert result == vals

    def test_decimal_object_list_roundtrip(self):
        """List of decimal.Decimal objects -> proto -> list of decimal.Decimal roundtrip."""
        import decimal

        vals = [
            decimal.Decimal("10.5"),
            decimal.Decimal("20.75"),
            decimal.Decimal("30.125"),
        ]
        protos = python_values_to_proto_values([vals], ValueType.DECIMAL_LIST)
        result = feast_value_type_to_python_type(protos[0])
        assert all(isinstance(r, decimal.Decimal) for r in result)
        assert result == vals

    def test_decimal_list_with_none_roundtrip(self):
        """None elements in a DECIMAL_LIST are read back as None."""
        import decimal

        val = decimal.Decimal("1.5")
        protos = python_values_to_proto_values(
            [[None, val, None]], ValueType.DECIMAL_LIST
        )
        result = feast_value_type_to_python_type(protos[0])
        assert result == [None, val, None]

    def test_decimal_set_with_none_roundtrip(self):
        """A None element in a DECIMAL_SET is read back as None."""
        import decimal

        val = decimal.Decimal("1.5")
        protos = python_values_to_proto_values([{val, None}], ValueType.DECIMAL_SET)
        result = feast_value_type_to_python_type(protos[0])
        assert result == {val, None}

    def test_decimal_set_roundtrip(self):
        """DECIMAL_SET -> proto -> set of decimal.Decimal roundtrip."""
        import decimal

        vals = {decimal.Decimal("1.1"), decimal.Decimal("2.2"), decimal.Decimal("3.3")}
        protos = python_values_to_proto_values([vals], ValueType.DECIMAL_SET)
        result = feast_value_type_to_python_type(protos[0])
        assert isinstance(result, set)
        assert all(isinstance(r, decimal.Decimal) for r in result)
        assert result == vals

    def test_decimal_set_deduplication(self):
        """Duplicate decimal values in a set are deduplicated."""
        import decimal

        vals = {decimal.Decimal("5.0"), decimal.Decimal("5.0"), decimal.Decimal("6.0")}
        protos = python_values_to_proto_values([vals], ValueType.DECIMAL_SET)
        result = feast_value_type_to_python_type(protos[0])
        assert isinstance(result, set)
        assert len(result) == 2

    def test_decimal_type_inference(self):
        """python_type_to_feast_value_type infers DECIMAL from decimal.Decimal values."""
        import decimal

        from feast.type_map import python_type_to_feast_value_type

        assert (
            python_type_to_feast_value_type("price", decimal.Decimal("1.5"))
            == ValueType.DECIMAL
        )

    def test_decimal_value_type_string_conversion(self):
        """_convert_value_type_str_to_value_type handles DECIMAL strings."""
        from feast.type_map import _convert_value_type_str_to_value_type

        assert _convert_value_type_str_to_value_type("DECIMAL") == ValueType.DECIMAL
        assert (
            _convert_value_type_str_to_value_type("DECIMAL_LIST")
            == ValueType.DECIMAL_LIST
        )
        assert (
            _convert_value_type_str_to_value_type("DECIMAL_SET")
            == ValueType.DECIMAL_SET
        )

    def test_decimal_proto_field_name_mapping(self):
        """PROTO_VALUE_TO_VALUE_TYPE_MAP and VALUE_TYPE_TO_PROTO_VALUE_MAP include DECIMAL."""
        from feast.type_map import (
            PROTO_VALUE_TO_VALUE_TYPE_MAP,
            VALUE_TYPE_TO_PROTO_VALUE_MAP,
        )

        assert PROTO_VALUE_TO_VALUE_TYPE_MAP["decimal_val"] == ValueType.DECIMAL
        assert (
            PROTO_VALUE_TO_VALUE_TYPE_MAP["decimal_list_val"] == ValueType.DECIMAL_LIST
        )
        assert PROTO_VALUE_TO_VALUE_TYPE_MAP["decimal_set_val"] == ValueType.DECIMAL_SET
        assert VALUE_TYPE_TO_PROTO_VALUE_MAP[ValueType.DECIMAL] == "decimal_val"
        assert (
            VALUE_TYPE_TO_PROTO_VALUE_MAP[ValueType.DECIMAL_LIST] == "decimal_list_val"
        )
        assert VALUE_TYPE_TO_PROTO_VALUE_MAP[ValueType.DECIMAL_SET] == "decimal_set_val"

    def test_decimal_pandas_type(self):
        """feast_value_type_to_pandas_type returns 'object' for DECIMAL."""
        from feast.type_map import feast_value_type_to_pandas_type

        assert feast_value_type_to_pandas_type(ValueType.DECIMAL) == "object"

    def test_decimal_pyarrow_type(self):
        """feast_value_type_to_pa returns pyarrow.string() for DECIMAL scalar/list/set."""
        import pyarrow

        from feast.type_map import feast_value_type_to_pa

        assert feast_value_type_to_pa(ValueType.DECIMAL) == pyarrow.string()
        assert feast_value_type_to_pa(ValueType.DECIMAL_LIST) == pyarrow.list_(
            pyarrow.string()
        )
        assert feast_value_type_to_pa(ValueType.DECIMAL_SET) == pyarrow.list_(
            pyarrow.string()
        )

    def test_decimal_snowflake_udf(self):
        """_convert_value_name_to_snowflake_udf maps DECIMAL types to varchar UDFs."""
        from feast.type_map import _convert_value_name_to_snowflake_udf

        project = "myproject"
        assert _convert_value_name_to_snowflake_udf("DECIMAL", project) == (
            f"FEAST_{project.upper()}_SNOWFLAKE_VARCHAR_TO_STRING_PROTO"
        )
        assert _convert_value_name_to_snowflake_udf("DECIMAL_LIST", project) == (
            f"FEAST_{project.upper()}_SNOWFLAKE_ARRAY_VARCHAR_TO_LIST_STRING_PROTO"
        )
        assert _convert_value_name_to_snowflake_udf("DECIMAL_SET", project) == (
            f"FEAST_{project.upper()}_SNOWFLAKE_ARRAY_VARCHAR_TO_LIST_STRING_PROTO"
        )


class TestNestedCollectionTypes:
    """Tests for nested collection type proto conversion (VALUE_LIST, VALUE_SET)."""

    def test_value_list_proto_roundtrip(self):
        """Test python_values_to_proto_values and feast_value_type_to_python_type for VALUE_LIST."""
        values = [[[1, 2, 3], [4, 5]]]
        protos = python_values_to_proto_values(values, ValueType.VALUE_LIST)
        assert len(protos) == 1
        assert protos[0].WhichOneof("val") == "list_val"
        result = feast_value_type_to_python_type(protos[0])
        assert isinstance(result, list)
        assert len(result) == 2

    def test_value_set_proto_roundtrip(self):
        """Test VALUE_SET proto conversion."""
        values = [[["a", "b"], ["c"]]]
        protos = python_values_to_proto_values(values, ValueType.VALUE_SET)
        assert len(protos) == 1
        assert protos[0].WhichOneof("val") == "set_val"
        result = feast_value_type_to_python_type(protos[0])
        assert isinstance(result, list)
        assert len(result) == 2

    def test_nested_collection_null_handling(self):
        """Test that None values are handled correctly."""
        values = [None]
        protos = python_values_to_proto_values(values, ValueType.VALUE_LIST)
        assert len(protos) == 1
        assert protos[0].WhichOneof("val") is None

    def test_convert_value_type_str_nested(self):
        """Test _convert_value_type_str_to_value_type for nested types."""
        assert (
            _convert_value_type_str_to_value_type("VALUE_LIST") == ValueType.VALUE_LIST
        )
        assert _convert_value_type_str_to_value_type("VALUE_SET") == ValueType.VALUE_SET

    def test_nested_collection_empty_inner_list(self):
        """Test that empty inner collections are handled gracefully."""
        values = [[[], [1, 2]]]
        protos = python_values_to_proto_values(values, ValueType.VALUE_LIST)
        result = feast_value_type_to_python_type(protos[0])
        assert isinstance(result, list)
        assert len(result) == 2
        # Empty inner list should round-trip as None (empty ProtoValue)
        assert result[0] is None
        assert result[1] == [1, 2]

    def test_nested_collection_inner_none(self):
        """Test that None inner elements are handled."""
        values = [[[1, 2], None, [3]]]
        protos = python_values_to_proto_values(values, ValueType.VALUE_LIST)
        result = feast_value_type_to_python_type(protos[0])
        assert len(result) == 3
        assert result[0] == [1, 2]
        assert result[1] is None
        assert result[2] == [3]

    def test_value_list_no_dedup(self):
        """Test that VALUE_LIST does NOT deduplicate (Array semantics)."""
        values = [[[1, 1, 2], [3, 3]]]
        protos = python_values_to_proto_values(values, ValueType.VALUE_LIST)
        result = feast_value_type_to_python_type(protos[0])
        assert result[0] == [1, 1, 2]
        assert result[1] == [3, 3]

    def test_value_list_proto_roundtrip_values(self):
        """Test that VALUE_LIST roundtrip preserves actual inner values."""
        values = [[[1, 2, 3], [4, 5]]]
        protos = python_values_to_proto_values(values, ValueType.VALUE_LIST)
        result = feast_value_type_to_python_type(protos[0])
        assert result[0] == [1, 2, 3]
        assert result[1] == [4, 5]

    def test_value_set_proto_roundtrip_values(self):
        """Test that VALUE_SET roundtrip preserves actual inner values."""
        values = [[["a", "b"], ["c"]]]
        protos = python_values_to_proto_values(values, ValueType.VALUE_SET)
        result = feast_value_type_to_python_type(protos[0])
        assert result[0] == ["a", "b"]
        assert result[1] == ["c"]

    def test_multi_value_batch_nested(self):
        """Test multiple nested collection values in a single batch."""
        values = [[[1, 2], [3]], [[4], [5, 6]]]
        protos = python_values_to_proto_values(values, ValueType.VALUE_LIST)
        assert len(protos) == 2
        r0 = feast_value_type_to_python_type(protos[0])
        r1 = feast_value_type_to_python_type(protos[1])
        assert r0 == [[1, 2], [3]]
        assert r1 == [[4], [5, 6]]

    def test_feast_value_type_to_pa_nested(self):
        """Test feast_value_type_to_pa for nested collection types."""
        for vt in (
            ValueType.VALUE_LIST,
            ValueType.VALUE_SET,
        ):
            pa_type = feast_value_type_to_pa(vt)
            assert pa_type == pyarrow.list_(pyarrow.list_(pyarrow.string()))

    def test_pa_to_feast_value_type_nested(self):
        """Test pa_to_feast_value_type recognizes nested list PyArrow types."""
        assert (
            pa_to_feast_value_type("list<item: list<item: int64>>")
            == ValueType.VALUE_LIST
        )
        assert (
            pa_to_feast_value_type("list<item: list<item: string>>")
            == ValueType.VALUE_LIST
        )
        assert (
            pa_to_feast_value_type("list<item: list<item: double>>")
            == ValueType.VALUE_LIST
        )


class TestPyArrowListTypeStrings:
    """PyArrow spells list types several ways; Parquet round-trips (pyarrow >= 13)
    name the child field ``element`` instead of ``item``. Schema inference and
    ``write_to_offline_store`` used to raise ``KeyError: 'list<element: string>'``.
    """

    @pytest.mark.parametrize(
        "pa_type_str, expected",
        [
            ("list<element: string>", ValueType.STRING_LIST),
            ("list<element: binary>", ValueType.BYTES_LIST),
            ("list<element: int64>", ValueType.INT64_LIST),
            ("list<element: double>", ValueType.DOUBLE_LIST),
            ("list<element: timestamp[us, tz=UTC]>", ValueType.UNIX_TIMESTAMP_LIST),
            ("list<element: struct<a: int64 not null>>", ValueType.STRUCT_LIST),
            ("large_list<item: string>", ValueType.STRING_LIST),
            ("large_list<element: binary>", ValueType.BYTES_LIST),
            ("list<item: int64 not null>", ValueType.INT64_LIST),
            ("list<item: string>", ValueType.STRING_LIST),
            ("list<item: large_string>", ValueType.JSON_LIST),
            ("list<element: list<element: int64>>", ValueType.VALUE_LIST),
            ("list<item: list<item: int64> not null>", ValueType.VALUE_LIST),
            ("large_list<item: list<element: string>>", ValueType.VALUE_LIST),
        ],
    )
    def test_pa_to_feast_value_type_list_spellings(self, pa_type_str, expected):
        assert pa_to_feast_value_type(pa_type_str) == expected

    @pytest.mark.parametrize(
        "pa_type_str, expected",
        [
            (
                "list<element: list<element: int64>>",
                pyarrow.list_(pyarrow.list_(pyarrow.int64())),
            ),
            (
                "list<item: list<item: string not null> not null>",
                pyarrow.list_(pyarrow.list_(pyarrow.string())),
            ),
            (
                "large_list<item: list<element: double>>",
                pyarrow.list_(pyarrow.list_(pyarrow.float64())),
            ),
        ],
    )
    def test_parse_pa_type_str_list_spellings(self, pa_type_str, expected):
        from feast.infra.offline_stores.offline_utils import _parse_pa_type_str

        assert _parse_pa_type_str(pa_type_str) == expected

    def test_file_source_parquet_list_columns(self, tmp_path):
        from feast.infra.offline_stores.file_source import FileSource
        from feast.infra.offline_stores.offline_utils import (
            get_pyarrow_schema_from_batch_source,
        )
        from feast.repo_config import RepoConfig

        path = tmp_path / "features.parquet"
        pd.DataFrame(
            {"tags": [["a", "b"], ["c"]], "nested": [[[1, 2]], [[3]]]}
        ).to_parquet(path)
        source = FileSource(path=str(path), timestamp_field="event_timestamp")
        config = RepoConfig(
            project="test", registry=str(tmp_path / "registry.db"), provider="local"
        )

        column_types = dict(source.get_table_column_names_and_types(config))
        assert column_types["tags"] == "list<element: string>"
        to_value_type = source.source_datatype_to_feast_value_type()
        assert to_value_type(column_types["tags"]) == ValueType.STRING_LIST
        assert to_value_type(column_types["nested"]) == ValueType.VALUE_LIST

        pa_schema, _ = get_pyarrow_schema_from_batch_source(config, source)
        assert pa_schema.field("tags").type == pyarrow.list_(pyarrow.string())
        assert pa_schema.field("nested").type == pyarrow.list_(
            pyarrow.list_(pyarrow.int64())
        )


class TestEmptyArrayAsNull:
    """Regression tests for https://github.com/feast-dev/feast/issues/6255
    Ensure that an empty numpy array in a scalar feature column is treated as
    null rather than raising ``ValueError: The truth value of an empty array is
    ambiguous``.
    """

    def test_empty_numpy_array_treated_as_null_double(self):
        from feast.protos.feast.types.Value_pb2 import Value as ProtoValue

        result = python_values_to_proto_values(
            [np.array([]), 1.0, None], ValueType.DOUBLE
        )
        assert result[0] == ProtoValue(), (
            "empty array should produce an empty ProtoValue"
        )
        assert result[1].double_val == 1.0
        assert result[2] == ProtoValue(), (
            "None should still produce an empty ProtoValue"
        )

    def test_empty_numpy_array_treated_as_null_int64(self):
        from feast.protos.feast.types.Value_pb2 import Value as ProtoValue

        result = python_values_to_proto_values(
            [np.array([]), 42, None], ValueType.INT64
        )
        assert result[0] == ProtoValue(), (
            "empty array should produce an empty ProtoValue"
        )
        assert result[1].int64_val == 42
        assert result[2] == ProtoValue()

    def test_empty_numpy_array_treated_as_null_bool(self):
        from feast.protos.feast.types.Value_pb2 import Value as ProtoValue

        result = python_values_to_proto_values(
            [np.array([]), True, None], ValueType.BOOL
        )
        assert result[0] == ProtoValue(), (
            "empty array should produce an empty ProtoValue"
        )
        assert result[1].bool_val is True
        assert result[2] == ProtoValue()

    def test_array_with_null_element_treated_as_null(self):
        """A non-empty array containing any null element in a scalar column is treated as null."""
        from feast.protos.feast.types.Value_pb2 import Value as ProtoValue

        result = python_values_to_proto_values(
            [np.array([np.nan, 1.0]), 3.0], ValueType.DOUBLE
        )
        assert result[0] == ProtoValue(), (
            "array with null element should produce an empty ProtoValue"
        )
        assert result[1].double_val == 3.0

    def test_non_empty_array_without_nulls_is_treated_as_null(self):
        """A non-empty numpy array in a scalar column is always treated as null.

        A scalar feature column cannot hold an ndarray value (protobuf would
        reject it), so any array-like value – empty or not – is mapped to an
        empty ProtoValue() rather than crashing with ValueError.
        """
        from feast.protos.feast.types.Value_pb2 import Value as ProtoValue

        result = python_values_to_proto_values(
            [np.array([1.0, 2.0]), 3.0, None], ValueType.DOUBLE
        )
        # array-like value in a scalar column → null, not a crash
        assert result[0] == ProtoValue(), (
            "non-empty array in scalar column should be null"
        )
        assert result[1].double_val == 3.0
        assert result[2] == ProtoValue()

    def test_empty_numpy_array_treated_as_null_unix_timestamp(self):
        """Array-like values in a scalar UNIX_TIMESTAMP column must not crash."""
        from datetime import datetime, timezone

        from feast.protos.feast.types.Value_pb2 import Value as ProtoValue

        ts = datetime(2024, 1, 1, tzinfo=timezone.utc)
        result = python_values_to_proto_values(
            [np.array([]), ts, None], ValueType.UNIX_TIMESTAMP
        )
        assert result[0] == ProtoValue(), (
            "empty array in UNIX_TIMESTAMP scalar column should produce null"
        )
        assert result[1].unix_timestamp_val == int(ts.timestamp())
        assert result[2] == ProtoValue()

    def test_non_empty_array_treated_as_null_unix_timestamp(self):
        """Non-empty array in a UNIX_TIMESTAMP scalar column should produce null, not crash."""
        from datetime import datetime, timezone

        from feast.protos.feast.types.Value_pb2 import Value as ProtoValue

        ts = datetime(2024, 6, 15, tzinfo=timezone.utc)
        result = python_values_to_proto_values(
            [np.array([1, 2, 3]), ts], ValueType.UNIX_TIMESTAMP
        )
        assert result[0] == ProtoValue(), (
            "non-empty array in UNIX_TIMESTAMP scalar column should produce null"
        )
        assert result[1].unix_timestamp_val == int(ts.timestamp())


class TestValueMapTypes:
    """Tests for SCALAR_MAP: maps with non-string keys encoded via ScalarMap proto."""

    def test_int_key_roundtrip(self):
        """Int keys are encoded as int64_key and round-trip back as int."""
        data = {1: "one", 2: "two", 3: "three"}

        protos = python_values_to_proto_values([data], ValueType.SCALAR_MAP)
        assert protos[0].WhichOneof("val") == "scalar_map_val"
        result = feast_value_type_to_python_type(protos[0])

        assert result == {1: "one", 2: "two", 3: "three"}

    def test_long_key_roundtrip(self):
        """Large int keys (simulating int64/Long) round-trip correctly."""
        data = {1513185957000: {"svacct_id": 123, "amount": 99.5}}

        protos = python_values_to_proto_values([data], ValueType.SCALAR_MAP)
        result = feast_value_type_to_python_type(protos[0])

        assert result[1513185957000]["svacct_id"] == 123
        assert result[1513185957000]["amount"] == 99.5

    def test_uuid_key_roundtrip(self):
        """UUID keys are encoded as uuid_key strings and decoded back to uuid.UUID."""
        key1 = uuid.UUID("12345678-1234-5678-1234-567812345678")
        key2 = uuid.UUID("87654321-4321-8765-4321-876543218765")
        data = {key1: "first", key2: "second"}

        protos = python_values_to_proto_values([data], ValueType.SCALAR_MAP)
        result = feast_value_type_to_python_type(protos[0])

        assert result[key1] == "first"
        assert result[key2] == "second"

    def test_type_inference_non_string_keys_returns_scalar_map(self):
        """python_type_to_feast_value_type infers SCALAR_MAP for non-string-keyed dicts."""
        assert python_type_to_feast_value_type("f", {1: "a"}) == ValueType.SCALAR_MAP
        assert (
            python_type_to_feast_value_type("f", {uuid.uuid4(): "x"})
            == ValueType.SCALAR_MAP
        )

    def test_type_inference_string_keys_returns_map(self):
        """python_type_to_feast_value_type still infers MAP for string-keyed dicts."""
        assert python_type_to_feast_value_type("f", {"k": "v"}) == ValueType.MAP

    def test_type_inference_empty_dict_returns_map(self):
        """Empty dict infers MAP (no key to inspect)."""
        assert python_type_to_feast_value_type("f", {}) == ValueType.MAP

    def test_none_value_roundtrip(self):
        """None values in SCALAR_MAP are preserved as None."""
        data = {10: "present", 20: None}

        protos = python_values_to_proto_values([data], ValueType.SCALAR_MAP)
        result = feast_value_type_to_python_type(protos[0])

        assert result[10] == "present"
        assert result[20] is None

    def test_null_value_map(self):
        """None SCALAR_MAP encodes to empty ProtoValue and decodes to None."""
        protos = python_values_to_proto_values([None], ValueType.SCALAR_MAP)
        assert protos[0] == ProtoValue()
        assert feast_value_type_to_python_type(protos[0]) is None

    def test_empty_value_map(self):
        """Empty dict encodes and decodes as empty SCALAR_MAP."""
        protos = python_values_to_proto_values([{}], ValueType.SCALAR_MAP)
        # empty dict has no non-string key to trigger SCALAR_MAP via inference,
        # but explicit type forces the path
        result = feast_value_type_to_python_type(protos[0])
        assert isinstance(result, dict)

    def test_multiple_value_maps_in_batch(self):
        """Batch of SCALAR_MAP values all encode correctly."""
        batch = [{1: "a", 2: "b"}, {10: "x"}, None]

        protos = python_values_to_proto_values(batch, ValueType.SCALAR_MAP)
        assert feast_value_type_to_python_type(protos[0]) == {1: "a", 2: "b"}
        assert feast_value_type_to_python_type(protos[1]) == {10: "x"}
        assert feast_value_type_to_python_type(protos[2]) is None

    def test_nested_map_value_in_value_map(self):
        """SCALAR_MAP can hold nested dicts as values (encoded as MAP vals)."""
        inner = {"name": "alice", "score": 42}
        data = {100: inner}

        protos = python_values_to_proto_values([data], ValueType.SCALAR_MAP)
        result = feast_value_type_to_python_type(protos[0])

        assert result[100]["name"] == "alice"
        assert result[100]["score"] == 42

    def test_invalid_key_type_raises(self):
        """Passing an unsupported key type raises TypeError."""

        class Unsupported:
            pass

        with pytest.raises(TypeError, match="Unsupported key type for SCALAR_MAP"):
            python_values_to_proto_values([{Unsupported(): "v"}], ValueType.SCALAR_MAP)

    def test_proto_field_name_in_map(self):
        """scalar_map_val maps to ValueType.SCALAR_MAP in PROTO_VALUE_TO_VALUE_TYPE_MAP."""
        from feast.type_map import PROTO_VALUE_TO_VALUE_TYPE_MAP

        assert PROTO_VALUE_TO_VALUE_TYPE_MAP["scalar_map_val"] == ValueType.SCALAR_MAP


class TestArrowArrayStringListMaterialization:
    """Regression tests for Array(String) columns from Arrow/Athena materialization.

    Arrow/Athena deserializes Array(String) feature columns as numpy.ndarray with
    object dtype. Two bugs were triggered:

    1. ValueError: "The truth value of an empty array is ambiguous"
       — when an empty ndarray reached the scalar null-check `elif not pd.isnull(value)`.

    2. TypeError: "bad argument type for built-in operation"
       — when proto_type(val=<ndarray>) was called; protobuf rejects ndarrays.

    Both are fixed by _sanitize_list_value, which converts ndarrays to plain Python
    lists and replaces None elements with a type-appropriate zero/empty default
    (see _LIST_NONE_DEFAULTS).
    """

    def test_sanitize_list_value_ndarray(self):
        """ndarray is converted to a plain Python list."""
        from feast.type_map import _sanitize_list_value

        arr = np.array(["foo", "bar"], dtype=object)
        result = _sanitize_list_value(arr, ValueType.STRING_LIST)
        assert result == ["foo", "bar"]
        assert isinstance(result, list)

    def test_sanitize_list_value_empty_ndarray(self):
        """Empty ndarray is converted to an empty Python list."""
        from feast.type_map import _sanitize_list_value

        arr = np.array([], dtype=object)
        result = _sanitize_list_value(arr, ValueType.STRING_LIST)
        assert result == []

    def test_sanitize_list_value_ndarray_with_none(self):
        """None elements inside a STRING_LIST ndarray are replaced with empty string."""
        from feast.type_map import _sanitize_list_value

        arr = np.array(["foo", None, "baz"], dtype=object)
        result = _sanitize_list_value(arr, ValueType.STRING_LIST)
        assert result == ["foo", "", "baz"]

    def test_sanitize_list_value_plain_list(self):
        """Plain Python lists without None pass through unchanged."""
        from feast.type_map import _sanitize_list_value

        lst = ["foo", "bar"]
        result = _sanitize_list_value(lst, ValueType.STRING_LIST)
        assert result == ["foo", "bar"]

    def test_sanitize_list_value_plain_list_with_none(self):
        """None elements in a STRING_LIST plain list are replaced with empty string."""
        from feast.type_map import _sanitize_list_value

        lst = ["foo", None]
        result = _sanitize_list_value(lst, ValueType.STRING_LIST)
        assert result == ["foo", ""]

    def test_sanitize_list_value_numeric_none_replaced(self):
        """None elements in numeric lists are replaced with a type-appropriate default."""
        from feast.type_map import _sanitize_list_value

        assert _sanitize_list_value([1, None, 2], ValueType.INT32_LIST) == [1, 0, 2]
        assert _sanitize_list_value([1, None, 2], ValueType.INT64_LIST) == [1, 0, 2]
        assert _sanitize_list_value([1.0, None, 2.0], ValueType.FLOAT_LIST) == [
            1.0,
            0.0,
            2.0,
        ]
        assert _sanitize_list_value([1.0, None, 2.0], ValueType.DOUBLE_LIST) == [
            1.0,
            0.0,
            2.0,
        ]
        assert _sanitize_list_value([True, None, False], ValueType.BOOL_LIST) == [
            True,
            False,
            False,
        ]

    def test_sanitize_list_value_bytes_none_replaced(self):
        """None elements in BYTES_LIST are replaced with b''."""
        from feast.type_map import _sanitize_list_value

        result = _sanitize_list_value([b"x", None], ValueType.BYTES_LIST)
        assert result == [b"x", b""]

    def test_sanitize_list_value_scalar_passthrough(self):
        """Non-list, non-ndarray values are returned unchanged."""
        from feast.type_map import _sanitize_list_value

        assert _sanitize_list_value("hello", ValueType.STRING_LIST) == "hello"
        assert _sanitize_list_value(42, ValueType.INT32_LIST) == 42

    def test_string_list_from_ndarray(self):
        """STRING_LIST column with ndarray values materializes without TypeError."""
        values = [
            np.array(["foo", "bar"], dtype=object),
            np.array(["baz"], dtype=object),
        ]
        protos = python_values_to_proto_values(values, ValueType.STRING_LIST)
        assert len(protos) == 2
        assert list(protos[0].string_list_val.val) == ["foo", "bar"]
        assert list(protos[1].string_list_val.val) == ["baz"]

    def test_string_list_from_empty_ndarray(self):
        """Empty ndarray in a STRING_LIST column must not raise ValueError."""
        values = [
            np.array([], dtype=object),
            np.array(["foo"], dtype=object),
        ]
        protos = python_values_to_proto_values(values, ValueType.STRING_LIST)
        assert list(protos[0].string_list_val.val) == []
        assert list(protos[1].string_list_val.val) == ["foo"]

    def test_string_list_from_ndarray_with_none_elements(self):
        """None elements inside an ndarray must not cause TypeError in protobuf."""
        values = [
            np.array(["foo", None, "baz"], dtype=object),
        ]
        protos = python_values_to_proto_values(values, ValueType.STRING_LIST)
        # None is replaced with empty string
        assert list(protos[0].string_list_val.val) == ["foo", "", "baz"]

    def test_string_list_null_row_produces_empty_proto(self):
        """A None row (missing user) produces an empty ProtoValue."""
        from feast.protos.feast.types.Value_pb2 import Value as ProtoValue

        values = [
            None,
            np.array(["foo"], dtype=object),
        ]
        protos = python_values_to_proto_values(values, ValueType.STRING_LIST)
        assert protos[0] == ProtoValue()
        assert list(protos[1].string_list_val.val) == ["foo"]

    def test_mixed_batch_simulating_athena_chunk(self):
        """Simulate a real Athena chunk: mix of ndarray, empty ndarray, and None rows.

        This is the exact scenario that triggered the TypeError during
        string_list_features materialization.
        """
        from feast.protos.feast.types.Value_pb2 import Value as ProtoValue

        # tags / labels column from Athena
        values = [
            np.array(["foo", "bar"], dtype=object),  # normal entity
            np.array([], dtype=object),  # entity with no values set
            None,  # missing entity (NULL row)
            np.array(["baz"], dtype=object),  # normal entity
            np.array(["qux", None], dtype=object),  # entity with partial null
        ]
        protos = python_values_to_proto_values(values, ValueType.STRING_LIST)

        assert list(protos[0].string_list_val.val) == ["foo", "bar"]
        assert list(protos[1].string_list_val.val) == []
        assert protos[2] == ProtoValue()
        assert list(protos[3].string_list_val.val) == ["baz"]
        assert list(protos[4].string_list_val.val) == ["qux", ""]


class TestZonedTimestamp:
    def test_round_trip_preserves_zone(self):
        from datetime import datetime
        from zoneinfo import ZoneInfo

        dt = datetime(2026, 6, 17, 9, 0, 0, tzinfo=ZoneInfo("America/Los_Angeles"))
        protos = python_values_to_proto_values([dt], ValueType.ZONED_TIMESTAMP)
        assert protos[0].WhichOneof("val") == "zoned_timestamp_val"
        assert protos[0].zoned_timestamp_val.zone == "America/Los_Angeles"

        converted = feast_value_type_to_python_type(protos[0])
        # Same instant AND same wall-clock zone (unlike UNIX_TIMESTAMP, which is UTC).
        assert converted == dt
        assert str(converted.tzinfo) == "America/Los_Angeles"
        assert converted.hour == 9

    def test_distinct_zones_same_instant_are_not_collapsed(self):
        from datetime import datetime, timezone
        from zoneinfo import ZoneInfo

        la = datetime(2026, 6, 17, 9, 0, 0, tzinfo=ZoneInfo("America/Los_Angeles"))
        utc = datetime(2026, 6, 17, 16, 0, 0, tzinfo=timezone.utc)  # same instant
        protos = python_values_to_proto_values([la, utc], ValueType.ZONED_TIMESTAMP)
        # Same epoch, different zone preserved.
        assert (
            protos[0].zoned_timestamp_val.unix_timestamp
            == protos[1].zoned_timestamp_val.unix_timestamp
        )
        assert protos[0].zoned_timestamp_val.zone == "America/Los_Angeles"
        assert protos[1].zoned_timestamp_val.zone == "UTC"

    def test_naive_datetime_treated_as_utc(self):
        from datetime import datetime, timezone

        dt = datetime(2026, 6, 17, 12, 0, 0)  # naive
        protos = python_values_to_proto_values([dt], ValueType.ZONED_TIMESTAMP)
        assert protos[0].zoned_timestamp_val.zone == ""
        converted = feast_value_type_to_python_type(protos[0])
        assert converted == dt.replace(tzinfo=timezone.utc)

    def test_null_values(self):
        protos = python_values_to_proto_values([None], ValueType.ZONED_TIMESTAMP)
        assert protos[0] == ProtoValue()
        assert feast_value_type_to_python_type(protos[0]) is None

    def test_value_type_round_trips_to_feast_type(self):
        from feast.types import ZonedTimestamp, from_value_type

        assert from_value_type(ValueType.ZONED_TIMESTAMP) == ZonedTimestamp
        assert ZonedTimestamp.to_value_type() == ValueType.ZONED_TIMESTAMP

    def test_fixed_offset_zone_round_trips(self):
        from datetime import datetime, timedelta, timezone

        # A fixed-offset tzinfo has no IANA key, so _zone_name stores it as an
        # offset string. Decode must preserve the offset rather than dropping to UTC.
        offset = timezone(timedelta(hours=-7))
        dt = datetime(2026, 6, 17, 9, 0, 0, tzinfo=offset)
        protos = python_values_to_proto_values([dt], ValueType.ZONED_TIMESTAMP)

        converted = feast_value_type_to_python_type(protos[0])
        # Same instant AND same wall-clock offset preserved.
        assert converted == dt
        assert converted.utcoffset() == timedelta(hours=-7)
        assert converted.hour == 9

    def test_str_to_value_type_resolves_zoned_timestamp(self):
        from feast.type_map import _convert_value_type_str_to_value_type

        # Must not silently fall back to STRING.
        assert (
            _convert_value_type_str_to_value_type("ZONED_TIMESTAMP")
            == ValueType.ZONED_TIMESTAMP
        )

    def test_not_supported_as_collection_base_type(self):
        # ZonedTimestamp has no ZONED_TIMESTAMP_LIST/_SET ValueType, so it must be
        # rejected as an Array/Set base type rather than KeyError-ing later.
        from feast.types import Array, Set, ZonedTimestamp

        with pytest.raises(ValueError):
            Array(ZonedTimestamp)
        with pytest.raises(ValueError):
            Set(ZonedTimestamp)

    def test_pytz_fixed_offset_round_trips(self):
        # pyarrow hands back pytz.FixedOffset for an offset-zoned column; its str()
        # is "pytz.FixedOffset(330)", which used to be stored and decoded as UTC.
        pytz = pytest.importorskip("pytz")
        dt = datetime(2026, 6, 17, 9, tzinfo=pytz.FixedOffset(330))
        protos = python_values_to_proto_values([dt], ValueType.ZONED_TIMESTAMP)
        assert protos[0].zoned_timestamp_val.zone == "UTC+05:30"
        converted = feast_value_type_to_python_type(protos[0])
        assert converted == dt
        assert converted.utcoffset() == timedelta(hours=5, minutes=30)
        assert converted.hour == 9

    @staticmethod
    def _arrow_rows(event_time: pyarrow.Array) -> list:
        # The conversion materialize and write_to_online_store run on each batch.
        from feast import Entity, FeatureView, Field, FileSource
        from feast.types import Int64, ZonedTimestamp
        from feast.utils import _convert_arrow_to_proto

        driver = Entity(name="driver_id", join_keys=["driver_id"])
        feature_view = FeatureView(
            name="driver_events",
            entities=[driver],
            schema=[
                Field(name="driver_id", dtype=Int64),
                Field(name="event_time", dtype=ZonedTimestamp),
            ],
            source=FileSource(path="unused.parquet", timestamp_field="ts"),
        )
        table = pyarrow.table(
            {
                "driver_id": pyarrow.array(range(len(event_time)), pyarrow.int64()),
                "event_time": event_time,
                "ts": pyarrow.array(
                    [datetime(2026, 6, 17, tzinfo=timezone.utc)] * len(event_time)
                ),
            }
        )
        rows = _convert_arrow_to_proto(
            table, feature_view, {"driver_id": ValueType.INT64}
        )
        return [features["event_time"] for _, features, _, _ in rows]

    def test_arrow_column_keeps_its_zone(self):
        from zoneinfo import ZoneInfo

        la = ZoneInfo("America/Los_Angeles")
        nine, ten = (
            datetime(2026, 6, 17, 9, tzinfo=la),
            datetime(2026, 6, 17, 10, tzinfo=la),
        )
        values = self._arrow_rows(
            pyarrow.array(
                [nine, None, ten],
                type=pyarrow.timestamp("us", tz="America/Los_Angeles"),
            )
        )
        assert [v.zoned_timestamp_val.zone for v in values] == [
            "America/Los_Angeles",
            "",
            "America/Los_Angeles",
        ]
        assert values[1] == ProtoValue()
        decoded = [feast_value_type_to_python_type(v) for v in values]
        assert decoded == [nine, None, ten]
        assert decoded[0].hour == 9 and str(decoded[0].tzinfo) == "America/Los_Angeles"

    def test_arrow_column_from_dataframe(self):
        # A pandas column of datetimes in one zone, as a FileSource or
        # write_to_online_store DataFrame carries it.
        ist = timezone(timedelta(hours=5, minutes=30))
        column = pd.Series([datetime(2026, 6, 17, 9, tzinfo=ist)] * 2)
        values = self._arrow_rows(pyarrow.Array.from_pandas(column))
        decoded = [feast_value_type_to_python_type(v) for v in values]
        assert decoded == list(column)
        assert decoded[0].utcoffset() == timedelta(hours=5, minutes=30)

    def test_arrow_column_without_zone_is_utc(self):
        values = self._arrow_rows(
            pyarrow.array([datetime(2026, 6, 17, 12)], type=pyarrow.timestamp("ns"))
        )
        assert values[0].zoned_timestamp_val.zone == ""
        assert feast_value_type_to_python_type(values[0]) == datetime(
            2026, 6, 17, 12, tzinfo=timezone.utc
        )


def test_import_does_not_emit_numpy_deprecation_warning():
    # A unit-less np.datetime64("NaT") uses NumPy's deprecated "generic" unit,
    # which would make importing feast fail under -W error::DeprecationWarning.
    result = subprocess.run(
        [
            sys.executable,
            "-W",
            "error::DeprecationWarning:feast.type_map",
            "-c",
            "import feast.type_map",
        ],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr


def test_null_timestamp_int_value():
    from feast.type_map import NULL_TIMESTAMP_INT_VALUE

    assert NULL_TIMESTAMP_INT_VALUE == np.iinfo(np.int64).min


def test_pa_to_feast_value_type_fixed_size_list():
    """A fixed-width vector decodes to the same list type as a variable-width one.

    ``fixed_size_list`` is how Arrow-native stores spell an embedding column, and
    is the type ``Field.vector_length`` validation reads a width from. Feast value
    types carry no width, so the two spellings must agree.
    """
    assert pa_to_feast_value_type("fixed_size_list<item: float>[8]") == (
        ValueType.FLOAT_LIST
    )
    assert pa_to_feast_value_type("fixed_size_list<item: double>[1536]") == (
        ValueType.DOUBLE_LIST
    )
    assert pa_to_feast_value_type("fixed_size_list<item: int64>[4]") == (
        ValueType.INT64_LIST
    )
    assert pa_to_feast_value_type("fixed_size_list<item: int32>[4]") == (
        ValueType.INT32_LIST
    )
    assert pa_to_feast_value_type("fixed_size_list<item: string>[2]") == (
        ValueType.STRING_LIST
    )
    assert pa_to_feast_value_type("fixed_size_list<item: bool>[2]") == (
        ValueType.BOOL_LIST
    )


def test_pa_to_feast_value_type_fixed_size_list_matches_variable_width():
    for fixed, variable in [
        ("fixed_size_list<item: float>[8]", "list<item: float>"),
        ("fixed_size_list<item: double>[1536]", "list<item: double>"),
        ("fixed_size_list<item: int64>[4]", "list<item: int64>"),
        ("fixed_size_list<item: bool>[2]", "list<item: bool>"),
    ]:
        assert pa_to_feast_value_type(fixed) == pa_to_feast_value_type(variable)


def test_pa_to_feast_value_type_nested_fixed_size_list():
    assert pa_to_feast_value_type("fixed_size_list<item: list<item: float>>[8]") == (
        ValueType.VALUE_LIST
    )


def test_pa_to_feast_value_type_fixed_size_list_width_is_not_encoded():
    """The width is carried by Field.vector_length, not by the value type."""
    assert pa_to_feast_value_type("fixed_size_list<item: float>[8]") == (
        pa_to_feast_value_type("fixed_size_list<item: float>[1536]")
    )


def test_pa_to_feast_value_type_decodes_a_real_arrow_vector_type():
    """Guard the parser against the exact string PyArrow produces."""
    pa_type = pyarrow.list_(pyarrow.float32(), 8)
    assert str(pa_type) == "fixed_size_list<item: float>[8]"
    assert pa_to_feast_value_type(str(pa_type)) == ValueType.FLOAT_LIST


@pytest.mark.parametrize(
    "spark_type, expected",
    [
        ("smallint", ValueType.INT32),
        ("tinyint", ValueType.INT32),
        ("array<smallint>", ValueType.INT32_LIST),
        ("array<tinyint>", ValueType.INT32_LIST),
    ],
)
def test_spark_to_feast_value_type_small_ints(spark_type, expected):
    """SparkSource passes ``DataType.simpleString()``, which spells ShortType and
    ByteType as ``smallint`` and ``tinyint``."""
    assert spark_to_feast_value_type(spark_type) == expected


@pytest.mark.parametrize(
    "pa_type, expected",
    [
        (pyarrow.int8(), ValueType.INT32),
        (pyarrow.int16(), ValueType.INT32),
        (pyarrow.uint8(), ValueType.INT32),
        (pyarrow.uint16(), ValueType.INT32),
        (pyarrow.uint32(), ValueType.INT64),
        (pyarrow.uint64(), ValueType.INT64),
        (pyarrow.list_(pyarrow.int16()), ValueType.INT32_LIST),
        (pyarrow.list_(pyarrow.uint32()), ValueType.INT64_LIST),
    ],
)
def test_pa_to_feast_value_type_small_and_unsigned_ints(pa_type, expected):
    """Narrow and unsigned Arrow integers, e.g. Parquet int16 columns, widen to
    the smallest Feast integer type that holds every value."""
    assert pa_to_feast_value_type(str(pa_type)) == expected


@pytest.mark.parametrize(
    "dtype", ["int8", "int16", "uint8", "uint16", "uint32", "uint64"]
)
def test_pandas_and_arrow_int_inference_agree(dtype):
    """A column infers the same Feast type from its pandas dtype and its Arrow type."""
    values = pd.Series([1, 2], dtype=dtype)
    from_pandas = python_type_to_feast_value_type(
        "f", value=values.iloc[0], type_name=str(values.dtype)
    )
    from_arrow = pa_to_feast_value_type(str(pyarrow.array(values).type))
    assert from_pandas == from_arrow


@pytest.mark.parametrize(
    "value_type,expected_field",
    [
        (ValueType.FLOAT_LIST, "float_list_val"),
        (ValueType.DOUBLE_LIST, "double_list_val"),
        (ValueType.FLOAT_SET, "float_set_val"),
        (ValueType.DOUBLE_SET, "double_set_val"),
    ],
)
@pytest.mark.parametrize(
    "values",
    [
        [1, 2],
        [np.int64(1), np.int64(2)],
        [np.int32(1), np.int32(2)],
    ],
    ids=["python-ints", "numpy-int64", "numpy-int32"],
)
def test_float_collections_accept_integers(value_type, expected_field, values):
    """Whole numbers are valid for float and double collections.

    The scalar FLOAT and DOUBLE paths already accept ints, and the online store
    write path converts Python values with this function, so a float list whose
    data arrives as whole numbers must not fail.
    """
    protos = python_values_to_proto_values([values], value_type)

    assert len(protos) == 1
    assert protos[0].WhichOneof("val") == expected_field
    assert sorted(getattr(protos[0], expected_field).val) == [1.0, 2.0]


_UTC_TIME = datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc)


@pytest.mark.parametrize(
    "value_type,value",
    [
        (ValueType.INT32, 1),
        (ValueType.INT64, 1),
        (ValueType.FLOAT, 1.5),
        (ValueType.DOUBLE, 1.5),
        (ValueType.STRING, "a"),
        (ValueType.BYTES, b"a"),
        (ValueType.BOOL, False),
        (ValueType.UNIX_TIMESTAMP, _UTC_TIME),
        (ValueType.ZONED_TIMESTAMP, _UTC_TIME),
        (ValueType.UUID, uuid.UUID(int=1)),
        (ValueType.DECIMAL, decimal.Decimal("1.5")),
        (ValueType.MAP, {"a": 1}),
        (ValueType.JSON, {"a": 1}),
        (ValueType.STRUCT, {"a": 1}),
        (ValueType.SCALAR_MAP, {1: "a"}),
        (ValueType.INT64_LIST, [1, 2]),
        (ValueType.FLOAT_LIST, [1.5, 2.5]),
        (ValueType.STRING_LIST, ["a", "b"]),
        (ValueType.BOOL_LIST, [True, False]),
        (ValueType.UNIX_TIMESTAMP_LIST, [_UTC_TIME]),
        (ValueType.MAP_LIST, [{"a": 1}]),
        (ValueType.STRING_SET, {"a"}),
        (ValueType.VALUE_LIST, [[1], [2]]),
    ],
    ids=lambda arg: arg.name if isinstance(arg, ValueType) else "",
)
@pytest.mark.parametrize("declared", [True, False], ids=["declared", "inferred"])
def test_proto_values_pass_through(value_type, value, declared):
    """Values that are already protos, as the gRPC server passes them, are kept."""
    proto = python_values_to_proto_values([value], value_type)[0]
    assert proto.WhichOneof("val") is not None

    result = python_values_to_proto_values(
        [ProtoValue(), proto, None],
        value_type if declared else ValueType.UNKNOWN,
    )

    assert result == [ProtoValue(), proto, ProtoValue()]


def test_native_values_after_a_proto_value_use_its_type():
    result = python_values_to_proto_values([ProtoValue(int32_val=1), 2])

    assert result == [ProtoValue(int32_val=1), ProtoValue(int32_val=2)]


@pytest.mark.parametrize(
    "pa_type, expected",
    [
        ("date32[day]", ValueType.UNIX_TIMESTAMP),
        ("date64[ms]", ValueType.UNIX_TIMESTAMP),
        ("decimal128(3, 2)", ValueType.DECIMAL),
        ("decimal256(10, 4)", ValueType.DECIMAL),
        (
            "dictionary<values=string, indices=int8, ordered=0>",
            ValueType.STRING,
        ),
        ("halffloat", ValueType.FLOAT),
        ("large_binary", ValueType.BYTES),
    ],
)
def test_pa_to_feast_value_type_pandas_written_parquet_types(pa_type, expected):
    """Arrow types written by pandas to Parquet infer the same Feast type the
    DataFrame inference path produces (issue #7040)."""
    assert pa_to_feast_value_type(pa_type) == expected


def test_pa_to_feast_value_type_unsupported_type_raises_descriptive_error():
    """An unmapped Arrow type raises a descriptive error, not a bare KeyError."""
    with pytest.raises(ValueError, match=r"time32\[s\]"):
        pa_to_feast_value_type("time32[s]")


def test_date_list_serializes_as_unix_timestamp_list():
    """A date32 list infers UNIX_TIMESTAMP_LIST and must serialize, not raise.

    Arrow date32 columns reach Feast as ``datetime.date`` objects, which carry no
    time of day; the timestamp conversion reads them as midnight UTC.
    """
    assert pa_to_feast_value_type("list<item: date32[day]>") == (
        ValueType.UNIX_TIMESTAMP_LIST
    )

    values = [[date(2026, 12, 24)], [date(2026, 12, 25)], None, []]
    proto_values = python_values_to_proto_values(values, ValueType.UNIX_TIMESTAMP_LIST)

    day_one = int(datetime(2026, 12, 24, tzinfo=timezone.utc).timestamp())
    day_two = int(datetime(2026, 12, 25, tzinfo=timezone.utc).timestamp())
    assert list(proto_values[0].unix_timestamp_list_val.val) == [day_one]
    assert list(proto_values[1].unix_timestamp_list_val.val) == [day_two]
    assert proto_values[2] == ProtoValue()
    assert list(proto_values[3].unix_timestamp_list_val.val) == []


def test_scalar_date_serializes_as_unix_timestamp():
    """The same date handling covers a scalar date column, which shares the helper."""
    day = date(2026, 12, 24)
    proto_value = python_values_to_proto_values([day], ValueType.UNIX_TIMESTAMP)
    assert proto_value[0].unix_timestamp_val == int(
        datetime(2026, 12, 24, tzinfo=timezone.utc).timestamp()
    )


def test_convert_scalar_column_keeps_bytes_unchanged():
    values = [b"ab\x00\x00", b"\xff\x00\x01", None, b"", b"a longer value"]
    series = pd.Series(values, dtype=object)

    result = convert_scalar_column(
        series, ValueType.BYTES, feast_value_type_to_pandas_type(ValueType.BYTES)
    )

    assert result.tolist() == values
