import copy
import functools
import warnings
from datetime import datetime, timedelta
from types import CodeType
from typing import Any, Callable, Dict, List, Optional, Tuple, Union, cast

import dill
import numpy as np

from feast import flags_helper
from feast.aggregation import Aggregation
from feast.base_feature_view import BaseFeatureView
from feast.data_source import DataSource
from feast.entity import Entity
from feast.feature_view import FeatureView
from feast.field import Field
from feast.online_config import OnlineConfig
from feast.protos.feast.core.DataSource_pb2 import DataSource as DataSourceProto
from feast.transformation.base import Transformation
from feast.transformation.mode import TransformationMode

warnings.simplefilter("once", RuntimeWarning)

SUPPORTED_BATCH_SOURCES = {
    "BigQuerySource",
    "FileSource",
    "RedshiftSource",
    "SnowflakeSource",
    "SparkSource",
    "TrinoSource",
    "AthenaSource",
}


class BatchFeatureView(FeatureView):
    """
    A batch feature view defines a logical group of features that has only a batch data source.

    Attributes:
        name: The unique name of the batch feature view.
        mode: The transformation mode to use for the batch feature view. This can be one of TransformationMode
        entities: List of entities or entity join keys.
        ttl: The amount of time this group of features lives. A ttl of 0 indicates that
            this group of features lives forever. Note that large ttl's or a ttl of 0
            can result in extremely computationally intensive queries.
        schema: The schema of the feature view, including feature, timestamp, and entity
            columns. If not specified, can be inferred from the underlying data source.
        source: The batch source of data where this group of features is stored.
        online: A boolean indicating whether online retrieval and write to online store is enabled for this feature view.
        online_config: Optional online retention and write semantics.
        offline: A boolean indicating whether offline retrieval and write to offline store is enabled for this feature view.
        description: A human-readable description.
        tags: A dictionary of key-value pairs to store arbitrary metadata.
        owner: The owner of the batch feature view, typically the email of the primary maintainer.
        udf: A user-defined function that applies transformations to the data in the batch feature view.
        udf_string: A string representation of the user-defined function.
        feature_transformation: A transformation object that defines how features are transformed.
                Note, feature_transformation has precedence over udf and udf_string.
        batch_engine: A dictionary containing configuration for the batch engine used to process the feature view.
                Note, it will override the repo-level default batch engine config defined in the yaml file.
        aggregations: A list of aggregations to be applied to the features in the batch feature view.
    """

    name: str
    entities: List[str]
    ttl: Optional[timedelta]
    source: DataSource
    sink_source: Optional[DataSource] = None
    schema: List[Field]
    entity_columns: List[Field]
    features: List[Field]
    online: bool
    offline: bool
    description: str
    tags: Dict[str, str]
    owner: str
    timestamp_field: str
    materialization_intervals: List[Tuple[datetime, datetime]]
    udf: Optional[Callable[[Any], Any]]
    udf_string: Optional[str]
    feature_transformation: Optional[Transformation]
    batch_engine: Optional[Dict[str, Any]]
    aggregations: Optional[List[Aggregation]]

    def __init__(
        self,
        *,
        name: str,
        mode: Union[TransformationMode, str] = TransformationMode.PYTHON,
        source: Optional[
            Union[DataSource, "BatchFeatureView", List["BatchFeatureView"]]
        ] = None,
        sink_source: Optional[DataSource] = None,
        entities: Optional[List[Entity]] = None,
        ttl: Optional[timedelta] = None,
        tags: Optional[Dict[str, str]] = None,
        online: bool = False,
        online_config: Optional[OnlineConfig] = None,
        offline: bool = False,
        description: str = "",
        owner: str = "",
        org: str = "",
        schema: Optional[List[Field]] = None,
        udf: Optional[Callable[[Any], Any]] = None,
        udf_string: Optional[str] = "",
        feature_transformation: Optional[Transformation] = None,
        batch_engine: Optional[Dict[str, Any]] = None,
        aggregations: Optional[List[Aggregation]] = None,
        enable_validation: bool = False,
        version: str = "latest",
    ):
        if not flags_helper.is_test():
            warnings.warn(
                "Batch feature views are experimental features in alpha development. "
                "Some functionality may still be unstable so functionality can change in the future.",
                RuntimeWarning,
            )

        if isinstance(source, DataSource) and (
            type(source).__name__ not in SUPPORTED_BATCH_SOURCES
            and source.to_proto().type != DataSourceProto.SourceType.CUSTOM_SOURCE
        ):
            raise ValueError(
                f"Batch feature views need a batch source, expected one of {SUPPORTED_BATCH_SOURCES} "
                f"or CUSTOM_SOURCE, got {type(source).__name__}: {source.name} instead "
            )

        if source is None and aggregations:
            raise ValueError(
                "BatchFeatureView with aggregations requires a source to aggregate from."
            )

        if (
            source is None
            and not udf
            and not feature_transformation
            and not aggregations
        ):
            raise ValueError(
                "BatchFeatureView requires at least one of: source, udf, feature_transformation, or aggregations."
            )

        self.mode = mode
        self.udf = udf
        self.udf_string = udf_string
        self.feature_transformation = (
            feature_transformation or self.get_feature_transformation()
        )
        self.batch_engine = batch_engine
        self.aggregations = aggregations or []

        super().__init__(
            name=name,
            entities=entities,
            ttl=ttl,
            tags=tags,
            online=online,
            online_config=online_config,
            offline=offline,
            description=description,
            owner=owner,
            org=org,
            schema=schema,
            source=source,  # type: ignore[arg-type]
            sink_source=sink_source,
            mode=mode,
            enable_validation=enable_validation,
            version=version,
        )

    def __copy__(self) -> "BatchFeatureView":
        fv = BatchFeatureView(
            name=self.name,
            mode=cast(Union[TransformationMode, str], self.mode),
            source=cast(List["BatchFeatureView"], self.source_views)
            if self.source_views
            else self.batch_source,
            sink_source=self.batch_source if self.source_views else None,
            schema=self.schema,
            ttl=self.ttl,
            tags=self.tags,
            online=self.online,
            offline=self.offline,
            description=self.description,
            owner=self.owner,
            org=self.org,
            udf=self.udf,
            udf_string=self.udf_string,
            feature_transformation=self.feature_transformation,
            batch_engine=self.batch_engine,
            aggregations=self.aggregations,
            enable_validation=self.enable_validation,
            version=self.version,
            online_config=self.online_config,
        )
        fv.enabled = self.enabled
        fv.state = self.state
        fv.current_version_number = self.current_version_number
        fv.entities = self.entities
        fv.features = copy.copy(self.features)
        fv.entity_columns = copy.copy(self.entity_columns)
        fv.projection = copy.copy(self.projection)
        fv._raw_feature_transformation_proto = self._raw_feature_transformation_proto
        return fv

    def __eq__(self, other):
        if not super().__eq__(other):
            return False

        # FeatureView.__eq__ does not compare the transformation, so without
        # this a view with a changed UDF equals the stored one.
        raw = self._raw_feature_transformation_proto
        other_raw = getattr(other, "_raw_feature_transformation_proto", None)
        if raw is not None or other_raw is not None:
            # Loaded with skip_udf=True: only the proto is available.
            return raw == other_raw
        return not _transformation_changed(
            self.feature_transformation,
            getattr(other, "feature_transformation", None),
        )

    def __hash__(self) -> int:
        return super().__hash__()

    def _schema_or_udf_changed(self, other: BaseFeatureView) -> bool:
        """Check for BatchFeatureView schema/UDF changes."""
        if super()._schema_or_udf_changed(other):
            return True

        if not isinstance(other, BatchFeatureView):
            return True

        # A changed UDF must be stored, not treated as a metadata-only update.
        return _transformation_changed(
            self.feature_transformation, other.feature_transformation
        )

    def get_feature_transformation(self) -> Optional[Transformation]:
        if not self.udf:
            return None
        if self.mode in (
            TransformationMode.PANDAS,
            TransformationMode.PYTHON,
            TransformationMode.SQL,
            TransformationMode.RAY,
            TransformationMode.FLINK,
        ) or self.mode in ("pandas", "python", "sql", "ray", "flink"):
            return Transformation(
                mode=self.mode, udf=self.udf, udf_string=self.udf_string or ""
            )
        else:
            raise ValueError(
                f"Unsupported transformation mode: {self.mode} for BatchFeatureView"
            )


def _transformation_changed(
    new: Optional[Transformation], old: Optional[Transformation]
) -> bool:
    if new is None or old is None:
        return new is not old
    if type(new) is not type(old):
        return True
    # Some types compare extra state, e.g. a Substrait plan.
    if type(new).__eq__ is not object.__eq__ and new != old:
        return True
    if new.udf_string and old.udf_string:
        return new.udf_string != old.udf_string
    return _udf_changed(new.udf, old.udf)


def _udf_changed(new_udf: Callable, old_udf: Callable) -> bool:
    """Compare two UDFs that have no source text.

    Bytecode alone misses constants: ``lambda _: "SELECT 1"`` and
    ``lambda _: "SELECT 2"`` share it. The code object also holds the
    constants, so compare it whole, plus the default arguments and the values
    captured in the closure. Source positions are left out, so a UDF that only
    moved within its file is not a change.
    """

    def state(udf: Callable) -> tuple:
        closure = tuple(cell.cell_contents for cell in udf.__closure__ or ())  # type: ignore[attr-defined]
        return (
            _without_positions(udf.__code__),  # type: ignore[attr-defined]
            udf.__defaults__,  # type: ignore[attr-defined]
            udf.__kwdefaults__,  # type: ignore[attr-defined]
            closure,
        )

    try:
        return not _same_value(state(new_udf), state(old_udf))
    except Exception:
        # Values that cannot be compared count as a change, so the new UDF is stored.
        return True


def _without_positions(code: CodeType) -> CodeType:
    """Clear the source positions of a code object and the code nested in it."""
    consts = tuple(
        _without_positions(const) if isinstance(const, CodeType) else const
        for const in code.co_consts
    )
    return code.replace(co_firstlineno=1, co_linetable=b"", co_consts=consts)


def _same_value(a: Any, b: Any) -> bool:
    """Compare like ``==``, but compare NumPy arrays by shape, dtype and contents.

    ``==`` on two arrays gives an array, which has no single truth value, and a
    UDF loaded back from the registry holds its own copy of each captured array.
    """
    if a is b:
        return True
    if isinstance(a, np.ndarray) or isinstance(b, np.ndarray):
        return (
            type(a) is type(b)
            and a.shape == b.shape
            and a.dtype == b.dtype
            and bool(np.array_equal(a, b, equal_nan=a.dtype.kind in "fc"))
        )
    if isinstance(a, (tuple, list)) and type(a) is type(b):
        return len(a) == len(b) and all(map(_same_value, a, b))
    if isinstance(a, dict) and type(a) is type(b):
        return a.keys() == b.keys() and all(_same_value(a[k], b[k]) for k in a)
    return bool(a == b)


def batch_feature_view(
    *,
    name: Optional[str] = None,
    mode: Union[TransformationMode, str] = TransformationMode.PYTHON,
    entities: Optional[List[str]] = None,
    ttl: Optional[timedelta] = None,
    source: Optional[DataSource] = None,
    tags: Optional[Dict[str, str]] = None,
    online: bool = True,
    online_config: Optional[OnlineConfig] = None,
    offline: bool = True,
    description: str = "",
    owner: str = "",
    org: str = "",
    schema: Optional[List[Field]] = None,
    enable_validation: bool = False,
    version: str = "latest",
):
    """
    Creates a BatchFeatureView object with the given user-defined function (UDF) as the transformation.
    Please make sure that the udf contains all non-built in imports within the function to ensure that the execution
    of a deserialized function does not miss imports.
    """

    def mainify(obj):
        # Needed to allow dill to properly serialize the udf. Otherwise, clients will need to have a file with the same
        # name as the original file defining the sfv.
        if obj.__module__ != "__main__":
            obj.__module__ = "__main__"

    def decorator(user_function):
        udf_string = dill.source.getsource(user_function)
        mainify(user_function)
        batch_feature_view_obj = BatchFeatureView(
            name=name or user_function.__name__,
            mode=mode,
            entities=entities,
            ttl=ttl,
            source=source,
            tags=tags,
            online=online,
            online_config=online_config,
            offline=offline,
            description=description,
            owner=owner,
            org=org,
            schema=schema,
            udf=user_function,
            udf_string=udf_string,
            enable_validation=enable_validation,
            version=version,
        )
        functools.update_wrapper(wrapper=batch_feature_view_obj, wrapped=user_function)
        return batch_feature_view_obj

    return decorator
