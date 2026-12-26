# Copyright 2020 The Feast Authors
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

import uuid as uuid_module
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Union

import pandas as pd
import pyarrow as pa

from feast.feature_view import DUMMY_ENTITY_ID
from feast.protos.feast.serving.ServingService_pb2 import GetOnlineFeaturesResponse
from feast.torch_wrapper import get_torch
from feast.type_map import feast_value_type_to_python_type
from feast.value_type import ValueType

if TYPE_CHECKING:
    from torch import Tensor as TorchTensor
else:
    TorchTensor = Any

TIMESTAMP_POSTFIX: str = "__ts"

# The Arrow type to_arrow() infers for a feature's values when some are present,
# used when every value is missing so the column type does not depend on the batch.
_ALL_MISSING_ARROW_TYPES: Dict[Optional[ValueType], pa.DataType] = {
    ValueType.INT32: pa.int64(),
    ValueType.INT64: pa.int64(),
    ValueType.FLOAT: pa.float64(),
    ValueType.DOUBLE: pa.float64(),
    ValueType.STRING: pa.string(),
    ValueType.BYTES: pa.binary(),
    ValueType.PDF_BYTES: pa.binary(),
    ValueType.IMAGE_BYTES: pa.binary(),
    ValueType.BOOL: pa.bool_(),
    ValueType.UNIX_TIMESTAMP: pa.timestamp("us", tz="UTC"),
    ValueType.UUID: pa.string(),
    ValueType.TIME_UUID: pa.string(),
    ValueType.INT32_LIST: pa.list_(pa.int64()),
    ValueType.INT64_LIST: pa.list_(pa.int64()),
    ValueType.FLOAT_LIST: pa.list_(pa.float64()),
    ValueType.DOUBLE_LIST: pa.list_(pa.float64()),
    ValueType.STRING_LIST: pa.list_(pa.string()),
    ValueType.BYTES_LIST: pa.list_(pa.binary()),
    ValueType.BOOL_LIST: pa.list_(pa.bool_()),
    ValueType.UNIX_TIMESTAMP_LIST: pa.list_(pa.timestamp("us", tz="UTC")),
    ValueType.UUID_LIST: pa.list_(pa.string()),
    ValueType.TIME_UUID_LIST: pa.list_(pa.string()),
}


class OnlineResponse:
    """
    Defines an online response in feast.
    """

    def __init__(
        self,
        online_response_proto: GetOnlineFeaturesResponse,
        feature_types: Optional[Dict[str, ValueType]] = None,
    ):
        """
        Construct a native online response from its protobuf version.

        Args:
        online_response_proto: GetOnlineResponse proto object to construct from.
        feature_types: Optional mapping of feature names to ValueType for type-aware deserialization.
        """
        self.proto = online_response_proto
        self._feature_types = feature_types or {}
        # Delete DUMMY_ENTITY_ID from proto if it exists
        for idx, val in enumerate(self.proto.metadata.feature_names.val):
            if val == DUMMY_ENTITY_ID:
                del self.proto.metadata.feature_names.val[idx]
                del self.proto.results[idx]

                break

    def to_dict(self, include_event_timestamps: bool = False) -> Dict[str, Any]:
        """
        Converts GetOnlineFeaturesResponse features into a dictionary form.

        Args:
        include_event_timestamps: bool Optionally include feature timestamps in the dictionary

        Raises:
            ValueError: If an event timestamp column conflicts with a response column.
        """
        response: Dict[str, List[Any]] = {}
        feature_names = self.proto.metadata.feature_names.val
        if include_event_timestamps:
            # Report name collisions before decoding any values, in either column order.
            feature_name_set = set(feature_names)
            for feature_ref in feature_names:
                timestamp_ref = feature_ref + TIMESTAMP_POSTFIX
                if timestamp_ref in feature_name_set:
                    raise ValueError(
                        f"Event timestamp column '{timestamp_ref}' for '{feature_ref}' "
                        "conflicts with an existing response column. "
                        "Set include_event_timestamps=False to omit event timestamps."
                    )

        for feature_ref, feature_vector in zip(feature_names, self.proto.results):
            feature_type = self._feature_types.get(feature_ref)
            response[feature_ref] = [
                feast_value_type_to_python_type(v, feature_type)
                for v in feature_vector.values
            ]

            if include_event_timestamps:
                timestamp_ref = feature_ref + TIMESTAMP_POSTFIX
                response[timestamp_ref] = [
                    ts.seconds for ts in feature_vector.event_timestamps
                ]

        return response

    def to_df(self, include_event_timestamps: bool = False) -> pd.DataFrame:
        """
        Converts GetOnlineFeaturesResponse features into Panda dataframe form.

        Args:
        include_event_timestamps: bool Optionally include feature timestamps in the dataframe

        Raises:
            ValueError: If an event timestamp column conflicts with a response column.
        """

        result = self.to_dict(include_event_timestamps)
        for name, values in result.items():
            # Pandas infers float64 for integers mixed with None. Build the
            # nullable array before that conversion can round large integers.
            # JSON features can mix types or contain integers outside int64.
            if (
                None in values
                and any(isinstance(v, int) and abs(v) > 2**53 for v in values)
                and all(
                    v is None or (type(v) is int and -(2**63) <= v < 2**63)
                    for v in values
                )
            ):
                result[name] = pd.array(values, dtype="Int64")
        return pd.DataFrame(result)

    def to_arrow(self, include_event_timestamps: bool = False) -> pa.Table:
        """
        Converts GetOnlineFeaturesResponse features into pyarrow Table.

        Args:
        include_event_timestamps: bool Optionally include feature timestamps in the table

        Raises:
            ValueError: If an event timestamp column conflicts with a response column.
        """
        return self._to_arrow(include_event_timestamps, type_missing=True)

    def _to_arrow(
        self, include_event_timestamps: bool = False, type_missing: bool = False
    ) -> pa.Table:
        # On demand transformations read this table through pandas, where a typed
        # all-missing column becomes NaN/NaT instead of None, so they keep the null type.
        result = self.to_dict(include_event_timestamps)
        result = _convert_uuids_for_arrow(result)
        if type_missing:
            for name, values in result.items():
                arrow_type = _ALL_MISSING_ARROW_TYPES.get(self._feature_types.get(name))
                if arrow_type is not None and all(v is None for v in values):
                    result[name] = pa.nulls(len(values), type=arrow_type)
        return pa.Table.from_pydict(result)

    def to_tensor(
        self,
        kind: str = "torch",
        default_value: Any = float("nan"),
    ) -> Dict[str, Union[TorchTensor, List[Any]]]:
        """
        Converts GetOnlineFeaturesResponse features into a dictionary of tensors or lists.

        - Numeric features (int, float, bool) -> torch.Tensor
        - Non-numeric features (e.g., strings) -> list[Any]

        Args:
            kind: Backend tensor type. Currently only "torch" is supported.
            default_value: Value to substitute for missing (None) entries.

        Returns:
            Dict[str, Union[torch.Tensor, List[Any]]]: Mapping of feature names to tensors or lists.
        """
        if kind != "torch":
            raise ValueError(
                f"Unsupported tensor kind: {kind}. Only 'torch' is supported currently."
            )
        torch = get_torch()
        feature_dict = self.to_dict(include_event_timestamps=False)
        feature_keys = set(self.proto.metadata.feature_names.val)
        tensor_dict: Dict[str, Union[TorchTensor, List[Any]]] = {}
        for key in feature_keys:
            raw_values = feature_dict[key]
            # Infer the feature type from the retrieved values, not from the
            # substituted ones: default_value is a stand-in for a missing entity
            # and says nothing about the feature's actual type.
            first_valid = next((v for v in raw_values if v is not None), default_value)
            values = [v if v is not None else default_value for v in raw_values]
            if isinstance(first_valid, (int, float, bool)):
                try:
                    device = "cuda" if torch.cuda.is_available() else "cpu"
                    tensor_dict[key] = torch.tensor(values, device=device)
                except Exception as e:
                    raise ValueError(
                        f"Failed to convert values for '{key}' to tensor: {e}"
                    )
            else:
                tensor_dict[key] = (
                    values  # Return as-is for strings or unsupported types
                )
        return tensor_dict


def _first_collection_item(values: List[Any]) -> Any:
    """Return the first non-None element of any list or set in ``values``."""
    return next(
        (e for v in values if isinstance(v, (list, set)) for e in v if e is not None),
        None,
    )


def _convert_uuids_for_arrow(result: Dict[str, List[Any]]) -> Dict[str, List[Any]]:
    """Convert uuid.UUID objects and sets to Arrow-compatible types."""
    for key, values in result.items():
        first_valid = next((v for v in values if v is not None), None)
        if isinstance(first_valid, uuid_module.UUID):
            result[key] = [
                str(v) if isinstance(v, uuid_module.UUID) else v for v in values
            ]
        elif isinstance(first_valid, list):
            # The first list may be empty, so look past it for an element.
            inner = _first_collection_item(values)
            if isinstance(inner, uuid_module.UUID):
                result[key] = [
                    [str(e) if isinstance(e, uuid_module.UUID) else e for e in v]
                    if isinstance(v, list)
                    else v
                    for v in values
                ]
        elif isinstance(first_valid, set):
            inner = _first_collection_item(values)
            if isinstance(inner, uuid_module.UUID):
                result[key] = [
                    [str(e) for e in v] if isinstance(v, set) else v for v in values
                ]
            else:
                result[key] = [list(v) if isinstance(v, set) else v for v in values]
    return result
