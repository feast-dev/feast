from types import FunctionType
from typing import Any, Dict, Optional, cast

import pyarrow

from feast.field import Field, from_value_type
from feast.protos.feast.core.Transformation_pb2 import (
    UserDefinedFunctionV2 as UserDefinedFunctionProto,
)
from feast.transformation.base import Transformation
from feast.transformation.mode import TransformationMode
from feast.type_map import (
    python_type_to_feast_value_type,
)


class PythonTransformation(Transformation):
    udf: FunctionType

    def __new__(
        cls,
        udf: FunctionType,
        udf_string: Optional[str] = None,
        singleton: bool = False,
        name: Optional[str] = None,
        tags: Optional[Dict[str, str]] = None,
        description: str = "",
        owner: str = "",
    ) -> "PythonTransformation":
        instance = super(PythonTransformation, cls).__new__(
            cls,
            mode=TransformationMode.PYTHON,
            singleton=singleton,
            udf=udf,
            udf_string=udf_string,
            name=name,
            tags=tags,
            description=description,
            owner=owner,
        )
        return cast(PythonTransformation, instance)

    def __init__(
        self,
        udf: FunctionType,
        udf_string: Optional[str] = None,
        singleton: bool = False,
        name: Optional[str] = None,
        tags: Optional[Dict[str, str]] = None,
        description: str = "",
        owner: str = "",
        *args,
        **kwargs,
    ):
        """
        Creates a PythonTransformation object.

        Args:
            udf: The user-defined transformation function, which must take pandas
                dataframes as inputs.
            name: The name of the transformation.
            udf_string: The source code version of the UDF (for diffing and displaying in Web UI).
            tags: Metadata tags for the transformation.
            description: A description of the transformation.
            owner: The owner of the transformation.
        """
        super().__init__(
            mode=TransformationMode.PYTHON,
            udf=udf,
            name=name,
            udf_string=udf_string,
            tags=tags,
            description=description,
            owner=owner,
        )
        self.singleton = singleton

    def transform_arrow(
        self,
        pa_table: pyarrow.Table,
        features: list[Field],
    ) -> pyarrow.Table:
        return pyarrow.Table.from_pydict(self.udf(pa_table.to_pydict()))

    def transform(self, input_dict: dict) -> dict:
        # Ensuring that the inputs are included as well
        output_dict = self.udf.__call__(input_dict)
        return {**input_dict, **output_dict}

    def transform_singleton(self, input_dict: dict) -> dict:
        # Each value in input_dict is a list with one entry per entity row.
        # A singleton UDF takes a single row, so with more than one row it is
        # called once per row and the results are collected back into lists.
        if any(len(v) > 1 for v in input_dict.values()):
            num_rows = max(len(v) for v in input_dict.values())
            results = []
            for i in range(num_rows):
                row = {k: v[i] for k, v in input_dict.items()}
                output_row = self.udf.__call__(row)
                results.append({**row, **output_row})
            columns = dict.fromkeys(k for result in results for k in result)
            return {k: [result.get(k) for result in results] for k in columns}

        # This flattens the list of elements to extract the first one
        # in the case of a singleton element, it takes the value directly
        # in the case of a list of lists, it takes the first list
        input_dict = {k: v[0] for k, v in input_dict.items()}
        output_dict = self.udf.__call__(input_dict)
        return {**input_dict, **output_dict}

    def infer_features(
        self, random_input: dict[str, Any], singleton: Optional[bool] = False
    ) -> list[Field]:
        output_dict: dict[str, Any] = self.transform(random_input)

        fields = []
        for feature_name, feature_value in output_dict.items():
            if isinstance(feature_value, list):
                if len(feature_value) <= 0:
                    raise TypeError(
                        f"Failed to infer type for feature '{feature_name}' with value "
                        + f"'{feature_value}' since no items were returned by the UDF."
                    )
                inferred_value = feature_value[0]
                if singleton and isinstance(inferred_value, list):
                    # If we have a nested list like [[0.5, 0.5, ...]]
                    if len(inferred_value) > 0:
                        # Get the actual element type from the inner list
                        inferred_type = type(inferred_value[0])
                    else:
                        raise TypeError(
                            f"Failed to infer type for nested feature '{feature_name}' - inner list is empty"
                        )
                else:
                    # For non-nested lists or when singleton is False
                    inferred_type = type(inferred_value)

            else:
                inferred_type = type(feature_value)
                inferred_value = feature_value

            fields.append(
                Field(
                    name=feature_name,
                    dtype=from_value_type(
                        python_type_to_feast_value_type(
                            feature_name,
                            value=inferred_value,
                            type_name=inferred_type.__name__ if inferred_type else None,
                        )
                    ),
                )
            )
        return fields

    def __eq__(self, other):
        if not isinstance(other, PythonTransformation):
            return False

        # udf_string is the canonical diff identity. Source-first from_proto
        # rebuilds a new callable (strip+exec) whose bytecode differs from the
        # live repo function even when the source is unchanged — do not require
        # co_code equality when both sides have source text.
        left = self.udf_string or ""
        right = other.udf_string or ""
        if left and right:
            return left == right

        return self.udf.__code__.co_code == other.udf.__code__.co_code

    def __reduce__(self):
        """Support for pickle/dill serialization."""
        return (
            self.__class__,
            (self.udf, self.udf_string, self.singleton),
        )

    @classmethod
    def from_proto(cls, user_defined_function_proto: UserDefinedFunctionProto):
        from feast.transformation.udf_rehydrate import resolve_udf

        udf_string = user_defined_function_proto.body_text or ""
        udf = resolve_udf(
            udf_string=udf_string,
            body=user_defined_function_proto.body or None,
            preferred_name=user_defined_function_proto.name or None,
        )
        return PythonTransformation(
            udf=cast(FunctionType, udf),
            udf_string=udf_string,
        )
