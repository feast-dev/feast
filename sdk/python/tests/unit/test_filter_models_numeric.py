import pytest

from feast.filter_models import (
    ComparisonFilter,
    CompoundFilter,
    filters_contain_numeric_comparison,
)


@pytest.mark.parametrize(
    "op, value, expected",
    [
        ("eq", 1, True),
        ("eq", "a", False),
        ("eq", True, False),
        ("in", [1, 2], True),
        ("nin", [1.5], True),
        ("in", ["a", "b"], False),
        ("in", [True], False),
        ("in", [], False),
    ],
)
def test_filters_contain_numeric_comparison(op, value, expected):
    leaf = ComparisonFilter(type=op, key="k", value=value)
    assert filters_contain_numeric_comparison(leaf) is expected
    nested = CompoundFilter(type="and", filters=[leaf])
    assert filters_contain_numeric_comparison(nested) is expected
