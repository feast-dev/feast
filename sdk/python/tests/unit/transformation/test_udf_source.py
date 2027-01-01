import functools
from datetime import timedelta
from unittest.mock import patch

import dill
import pandas as pd
import pytest

from feast.batch_feature_view import BatchFeatureView, batch_feature_view
from feast.data_format import AvroFormat
from feast.data_source import KafkaSource, RequestSource
from feast.entity import Entity
from feast.field import Field
from feast.infra.offline_stores.file_source import FileSource
from feast.on_demand_feature_view import OnDemandFeatureView, on_demand_feature_view
from feast.protos.feast.core.Transformation_pb2 import (
    UserDefinedFunctionV2 as UserDefinedFunctionProto,
)
from feast.stream_feature_view import StreamFeatureView, stream_feature_view
from feast.transformation.base import Transformation, get_udf_source, transformation
from feast.transformation.flink_transformation import FlinkTransformation
from feast.transformation.mode import TransformationMode
from feast.transformation.pandas_transformation import PandasTransformation
from feast.transformation.python_transformation import PythonTransformation
from feast.transformation.ray_transformation import RayTransformation
from feast.transformation.sql_transformation import SQLTransformation
from feast.transformation.trino_transformation import TrinoTransformation
from feast.transformation.udf_rehydrate import resolve_udf
from feast.types import Float64, Int64
from feast.value_type import ValueType


def _sample_pandas_udf(features_df: pd.DataFrame) -> pd.DataFrame:
    df = pd.DataFrame()
    df["doubled"] = features_df["x"] * 2
    return df


def _sample_python_udf(inputs: dict) -> dict:
    return {"doubled": [x * 2 for x in inputs["x"]]}


def _sample_ray_udf(ds):
    return ds


def _sample_sql_udf(table_name: str) -> str:
    return f"SELECT * FROM {table_name}"


def _scale(value, factor=2):
    return value * factor


class _Scaler:
    def __init__(self, factor):
        self.factor = factor

    def __call__(self, value):
        return value * self.factor


def _plus_one(fn):
    @functools.wraps(fn)
    def wrapper(value):
        return fn(value) + 1

    return wrapper


@_plus_one
def _wrapped_scale(value):
    return value * 2


def test_get_udf_source_regular_function():
    src = get_udf_source(_sample_pandas_udf)
    assert "def _sample_pandas_udf" in src
    assert 'features_df["x"] * 2' in src


def test_get_udf_source_mainified_local_and_module_level_functions():
    def _mainified_local(df: pd.DataFrame) -> pd.DataFrame:
        return df

    for fn, expected_name in (
        (_mainified_local, "def _mainified_local"),
        (_sample_pandas_udf, "def _sample_pandas_udf"),
    ):
        original_module = fn.__module__
        try:
            fn.__module__ = "__main__"
            src = get_udf_source(fn)
            assert expected_name in src
        finally:
            fn.__module__ = original_module


def test_get_udf_source_lambda():
    fn = lambda x: x + 1  # noqa: E731
    src = get_udf_source(fn)
    assert "lambda x: x + 1" in src


def test_get_udf_source_builtin_returns_empty_string():
    assert get_udf_source(len) == ""
    assert get_udf_source(sum) == ""


@pytest.mark.parametrize(
    "udf, expected",
    [
        (functools.partial(_scale, factor=7), 7),
        (functools.partial(functools.partial(_scale, factor=7)), 7),
        (_Scaler(7), 7),
        (_wrapped_scale, 3),
    ],
    ids=["partial", "nested_partial", "callable_instance", "wraps"],
)
def test_udf_not_reproducible_from_source_keeps_its_behavior(udf, expected):
    tx = PythonTransformation(udf=udf, name="scale")
    assert tx.udf_string == ""

    resolved = resolve_udf(udf_string=tx.udf_string, fallback_udf=tx.udf)
    assert resolved(1) == expected


def test_feature_view_keeps_wrapped_udf_behavior():
    bfv = BatchFeatureView(
        name="wrapped_bfv",
        mode="python",
        source=FileSource(path="test.parquet", timestamp_field="ts"),
        schema=[Field(name="x", dtype=Int64)],
        udf=_wrapped_scale,
    )
    tx = bfv.feature_transformation
    assert resolve_udf(udf_string=tx.udf_string, fallback_udf=tx.udf)(1) == 3


def test_get_udf_source_exec_function_returns_empty_string():
    namespace: dict = {}
    exec("def _dynamic_udf(df):\n    return df\n", namespace)
    assert get_udf_source(namespace["_dynamic_udf"]) == ""


def test_get_udf_source_string_and_none():
    assert get_udf_source("SELECT 1") == "SELECT 1"
    assert get_udf_source(None) == ""


@pytest.mark.parametrize(
    "exc",
    [OSError("no file"), TypeError("unsupported"), SyntaxError("invalid syntax")],
)
def test_get_udf_source_falls_back_to_dill_when_inspect_fails(exc):
    with (
        patch(
            "feast.transformation.base.inspect.getsource",
            side_effect=exc,
        ),
        patch(
            "feast.transformation.base.dill.source.getsource",
            return_value="def fallback(): pass\n",
        ) as mock_dill,
    ):
        assert get_udf_source(_sample_pandas_udf) == "def fallback(): pass\n"
        mock_dill.assert_called_once_with(_sample_pandas_udf)


def test_transformation_classes_infer_udf_string_when_omitted():
    base_tx = Transformation(mode=TransformationMode.PANDAS, udf=_sample_pandas_udf)
    assert "def _sample_pandas_udf" in base_tx.udf_string

    pandas_tx = PandasTransformation(udf=_sample_pandas_udf)
    assert "def _sample_pandas_udf" in pandas_tx.udf_string

    python_tx = PythonTransformation(udf=_sample_python_udf)
    assert "def _sample_python_udf" in python_tx.udf_string

    flink_tx = FlinkTransformation(udf=_sample_pandas_udf)
    assert "def _sample_pandas_udf" in flink_tx.udf_string

    ray_tx = RayTransformation(udf=_sample_ray_udf)
    assert "def _sample_ray_udf" in ray_tx.udf_string

    sql_tx = SQLTransformation(mode=TransformationMode.SQL, udf=_sample_sql_udf)
    assert "def _sample_sql_udf" in sql_tx.udf_string

    trino_callable_tx = TrinoTransformation(udf=_sample_sql_udf)
    assert "def _sample_sql_udf" in trino_callable_tx.udf_string

    trino_str_tx = TrinoTransformation(udf="SELECT 1")
    assert trino_str_tx.udf_string == "SELECT 1"

    trino_default_tx = TrinoTransformation()
    assert trino_default_tx.udf_string == ""

    trino_empty_tx = TrinoTransformation(udf=_sample_sql_udf, udf_string="")
    assert trino_empty_tx.udf_string == ""


def test_transformation_infers_udf_source_once_per_instantiation():
    cases = [
        (PandasTransformation, _sample_pandas_udf),
        (FlinkTransformation, _sample_pandas_udf),
        (RayTransformation, _sample_ray_udf),
    ]
    for cls, udf in cases:
        with patch(
            "feast.transformation.base.get_udf_source",
            wraps=get_udf_source,
        ) as spy:
            tx = cls(udf=udf)
            assert tx.udf_string
            spy.assert_called_once_with(udf)


def test_transformation_preserves_explicit_udf_string_and_from_proto_empty():
    tx = PandasTransformation(udf=_sample_pandas_udf, udf_string="custom source")
    assert tx.udf_string == "custom source"

    empty_tx = PandasTransformation(udf=_sample_pandas_udf, udf_string="")
    assert empty_tx.udf_string == ""

    proto = UserDefinedFunctionProto(
        name="_sample_pandas_udf",
        body=dill.dumps(_sample_pandas_udf),
        body_text="",
    )
    restored = PandasTransformation.from_proto(proto)
    assert restored.udf_string == ""


def test_transformation_deserialization_and_none_udf_validation():
    for cls in (PandasTransformation, FlinkTransformation, RayTransformation):
        bare = cls()
        assert isinstance(bare, cls)
        with pytest.raises(ValueError, match="udf parameter cannot be None"):
            cls(udf=None, udf_string="some_source")


def test_transformation_decorator_handles_mainified_function():
    def _decorated(df: pd.DataFrame) -> pd.DataFrame:
        return df

    _decorated.__module__ = "__main__"
    tx = transformation(mode=TransformationMode.PANDAS)(_decorated)
    assert "def _decorated" in tx.udf_string


def test_on_demand_feature_view_udf_string_inference_and_overrides():
    req_source = RequestSource(
        name="vals_to_add",
        schema=[Field(name="x", dtype=Int64)],
    )
    odfv = OnDemandFeatureView(
        name="test_odfv_inferred",
        sources=[req_source],
        schema=[Field(name="doubled", dtype=Int64)],
        udf=_sample_pandas_udf,
    )
    assert "def _sample_pandas_udf" in (odfv.udf_string or "")
    assert odfv.feature_transformation.udf_string == odfv.udf_string

    explicit_odfv = OnDemandFeatureView(
        name="test_odfv_explicit",
        sources=[req_source],
        schema=[Field(name="doubled", dtype=Int64)],
        udf=_sample_pandas_udf,
        udf_string="explicit_udf_str",
    )
    assert explicit_odfv.udf_string == "explicit_udf_str"

    empty_odfv = OnDemandFeatureView(
        name="test_odfv_empty",
        sources=[req_source],
        schema=[Field(name="doubled", dtype=Int64)],
        udf=_sample_pandas_udf,
        udf_string="",
    )
    assert empty_odfv.udf_string == ""


def test_batch_feature_view_udf_string_inference_and_overrides():
    entity = Entity(name="driver", value_type=ValueType.INT64, join_keys=["driver_id"])
    source = FileSource(path="data.parquet", timestamp_field="event_timestamp")
    bfv = BatchFeatureView(
        name="test_bfv_inferred",
        entities=[entity],
        ttl=timedelta(days=1),
        source=source,
        schema=[Field(name="doubled", dtype=Float64)],
        udf=_sample_pandas_udf,
        mode="pandas",
    )
    assert "def _sample_pandas_udf" in (bfv.udf_string or "")
    assert bfv.feature_transformation is not None
    assert bfv.feature_transformation.udf_string == bfv.udf_string

    explicit_bfv = BatchFeatureView(
        name="test_bfv_explicit",
        entities=[entity],
        ttl=timedelta(days=1),
        source=source,
        schema=[Field(name="doubled", dtype=Float64)],
        udf=_sample_pandas_udf,
        udf_string="explicit_bfv_str",
        mode="pandas",
    )
    assert explicit_bfv.udf_string == "explicit_bfv_str"

    empty_bfv = BatchFeatureView(
        name="test_bfv_empty",
        entities=[entity],
        ttl=timedelta(days=1),
        source=source,
        schema=[Field(name="doubled", dtype=Float64)],
        udf=_sample_pandas_udf,
        udf_string="",
        mode="pandas",
    )
    assert empty_bfv.udf_string == ""


def test_stream_feature_view_udf_string_inference_and_overrides():
    entity = Entity(name="driver", value_type=ValueType.INT64, join_keys=["driver_id"])
    batch_source = FileSource(path="data.parquet", timestamp_field="event_timestamp")
    stream_source = KafkaSource(
        name="kafka_source",
        kafka_bootstrap_servers="localhost:9092",
        topic="test_topic",
        timestamp_field="event_timestamp",
        batch_source=batch_source,
        message_format=AvroFormat("schema"),
    )
    sfv = StreamFeatureView(
        name="test_sfv_inferred",
        entities=[entity],
        ttl=timedelta(days=1),
        source=stream_source,
        schema=[Field(name="doubled", dtype=Float64)],
        udf=_sample_pandas_udf,
        mode="pandas",
    )
    assert "def _sample_pandas_udf" in (sfv.udf_string or "")
    assert sfv.feature_transformation is not None
    assert sfv.feature_transformation.udf_string == sfv.udf_string

    explicit_sfv = StreamFeatureView(
        name="test_sfv_explicit",
        entities=[entity],
        ttl=timedelta(days=1),
        source=stream_source,
        schema=[Field(name="doubled", dtype=Float64)],
        udf=_sample_pandas_udf,
        udf_string="explicit_sfv_str",
        mode="pandas",
    )
    assert explicit_sfv.udf_string == "explicit_sfv_str"

    empty_sfv = StreamFeatureView(
        name="test_sfv_empty",
        entities=[entity],
        ttl=timedelta(days=1),
        source=stream_source,
        schema=[Field(name="doubled", dtype=Float64)],
        udf=_sample_pandas_udf,
        udf_string="",
        mode="pandas",
    )
    assert empty_sfv.udf_string == ""


def test_feature_view_decorators_handle_mainified_function():
    req_source = RequestSource(
        name="vals_to_add",
        schema=[Field(name="x", dtype=Int64)],
    )

    def _mainified_odfv(df: pd.DataFrame) -> pd.DataFrame:
        return df

    _mainified_odfv.__module__ = "__main__"
    odfv = on_demand_feature_view(
        sources=[req_source],
        schema=[Field(name="x", dtype=Int64)],
    )(_mainified_odfv)
    assert "def _mainified_odfv" in (odfv.udf_string or "")

    entity = Entity(name="driver", value_type=ValueType.INT64, join_keys=["driver_id"])
    batch_source = FileSource(path="data.parquet", timestamp_field="event_timestamp")

    def _mainified_bfv(df: pd.DataFrame) -> pd.DataFrame:
        return df

    _mainified_bfv.__module__ = "__main__"
    bfv = batch_feature_view(
        entities=[entity],
        ttl=timedelta(days=1),
        source=batch_source,
        schema=[Field(name="x", dtype=Int64)],
        mode="pandas",
    )(_mainified_bfv)
    assert "def _mainified_bfv" in (bfv.udf_string or "")

    stream_source = KafkaSource(
        name="kafka_source",
        kafka_bootstrap_servers="localhost:9092",
        topic="test_topic",
        timestamp_field="event_timestamp",
        batch_source=batch_source,
        message_format=AvroFormat("schema"),
    )

    def _mainified_sfv(df: pd.DataFrame) -> pd.DataFrame:
        return df

    _mainified_sfv.__module__ = "__main__"
    sfv = stream_feature_view(
        entities=[entity],
        ttl=timedelta(days=1),
        source=stream_source,
        schema=[Field(name="x", dtype=Int64)],
        mode="pandas",
    )(_mainified_sfv)
    assert "def _mainified_sfv" in (sfv.udf_string or "")
