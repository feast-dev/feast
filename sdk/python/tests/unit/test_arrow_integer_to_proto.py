import pyarrow as pa
import pytest

from feast.type_map import python_values_to_proto_values
from feast.utils import _columns_to_proto_values
from feast.value_type import ValueType

# 2**53 + 1 is the first integer a float64 cannot hold.
LARGE = 2**53 + 1
LARGEST = 2**63 - 1


def _int64_values(batch_type, values):
    data = batch_type.from_pydict({"value": pa.array(values, pa.int64())})
    protos = _columns_to_proto_values(data, [("value", ValueType.INT64)])["value"]
    return [p.int64_val if p.HasField("int64_val") else None for p in protos]


@pytest.mark.parametrize("batch_type", [pa.RecordBatch, pa.Table])
def test_nullable_int64_column_keeps_values_above_2_53_exact(batch_type):
    assert _int64_values(batch_type, [LARGE, None, -LARGE, 7]) == [
        LARGE,
        None,
        -LARGE,
        7,
    ]


@pytest.mark.parametrize("batch_type", [pa.RecordBatch, pa.Table])
def test_nullable_int64_column_accepts_the_largest_value(batch_type):
    assert _int64_values(batch_type, [LARGEST, None]) == [LARGEST, None]


def test_nullable_int32_column_keeps_values_and_nulls():
    data = pa.RecordBatch.from_pydict(
        {"value": pa.array([2**31 - 1, None, -(2**31)], pa.int32())}
    )

    protos = _columns_to_proto_values(data, [("value", ValueType.INT32)])["value"]

    assert [p.int32_val if p.HasField("int32_val") else None for p in protos] == [
        2**31 - 1,
        None,
        -(2**31),
    ]


def test_int64_column_without_nulls_is_unchanged():
    data = pa.RecordBatch.from_pydict({"value": pa.array([LARGE, 7], pa.int64())})

    protos = _columns_to_proto_values(data, [("value", ValueType.INT64)])["value"]

    assert [p.int64_val for p in protos] == [LARGE, 7]


@pytest.mark.parametrize("batch_type", [pa.RecordBatch, pa.Table])
@pytest.mark.parametrize(
    ("arrow_type", "value_type", "field"),
    [
        (pa.list_(pa.int64()), ValueType.INT64_LIST, "int64_list_val"),
        (pa.large_list(pa.int64()), ValueType.INT64_LIST, "int64_list_val"),
        (pa.list_(pa.int32()), ValueType.INT32_LIST, "int32_list_val"),
    ],
)
def test_integer_list_column_with_a_null_element(
    batch_type, arrow_type, value_type, field
):
    data = batch_type.from_pydict({"value": pa.array([[1, None, 2], [3]], arrow_type)})

    protos = _columns_to_proto_values(data, [("value", value_type)])["value"]

    # A null element becomes 0, as when the same list is written from Python
    assert [list(getattr(p, field).val) for p in protos] == [[1, 0, 2], [3]]


def test_int64_list_column_with_a_null_element_keeps_values_above_2_53_exact():
    data = pa.RecordBatch.from_pydict(
        {"value": pa.array([[LARGE, None]], pa.list_(pa.int64()))}
    )

    protos = _columns_to_proto_values(data, [("value", ValueType.INT64_LIST)])["value"]

    assert list(protos[0].int64_list_val.val) == [LARGE, 0]


@pytest.mark.parametrize(
    ("arrow_type", "value_type", "field"),
    [
        (pa.int64(), ValueType.INT64_LIST, "int64_list_val"),
        (pa.int32(), ValueType.INT32_LIST, "int32_list_val"),
    ],
)
def test_integer_list_column_with_a_null_element_read_through_pandas(
    arrow_type, value_type, field
):
    # The file offline store reads Parquet through pandas, which turns the
    # integers of a list with a null into floats.
    lists = [[1, None, 2], [3], None, [None], []]
    column = pa.array(lists, pa.list_(arrow_type)).to_pandas()
    data = pa.RecordBatch.from_pandas(column.to_frame("value"))
    assert pa.types.is_floating(data.schema.field("value").type.value_type)

    protos = _columns_to_proto_values(data, [("value", value_type)])["value"]

    assert [
        list(getattr(p, field).val) if p.HasField(field) else None for p in protos
    ] == [[1, 0, 2], [3], None, [0], []]


@pytest.mark.parametrize("value", [1.5, float("inf")])
def test_integer_list_rejects_floats_that_are_not_integers(value):
    with pytest.raises(TypeError):
        python_values_to_proto_values([[value, 1.0]], ValueType.INT64_LIST)
