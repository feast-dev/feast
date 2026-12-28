import copy
from datetime import timedelta

import pandas as pd
import pytest
from typeguard import TypeCheckError

from feast.aggregation import Aggregation
from feast.batch_feature_view import BatchFeatureView
from feast.data_format import AvroFormat
from feast.data_source import KafkaSource
from feast.entity import Entity
from feast.feature_view import FeatureView
from feast.field import Field
from feast.infra.offline_stores.file_source import FileSource
from feast.online_config import OnlineConfig
from feast.protos.feast.core.FeatureView_pb2 import FeatureView as FeatureViewProto
from feast.protos.feast.core.FeatureView_pb2 import (
    FeatureViewMeta as FeatureViewMetaProto,
)
from feast.protos.feast.core.FeatureView_pb2 import (
    FeatureViewSpec as FeatureViewSpecProto,
)
from feast.protos.feast.types.Value_pb2 import ValueType
from feast.types import Float32, Int64, String
from feast.utils import _utc_now, make_tzaware


def test_create_feature_view_without_source():
    fv = FeatureView(name="test_no_source", ttl=timedelta(days=1))
    assert fv.batch_source is None
    assert fv.stream_source is None

    proto = fv.to_proto()
    assert not proto.spec.HasField("batch_source")

    fv_roundtrip = FeatureView.from_proto(proto)
    assert fv_roundtrip.batch_source is None


def test_create_feature_view_with_conflicting_entities():
    user1 = Entity(name="user1", join_keys=["user_id"])
    user2 = Entity(name="user2", join_keys=["user_id"])
    batch_source = FileSource(path="some path")

    with pytest.raises(ValueError):
        _ = FeatureView(
            name="test",
            entities=[user1, user2],
            ttl=timedelta(days=30),
            source=batch_source,
        )


def test_create_batch_feature_view():
    batch_source = FileSource(path="some path")
    BatchFeatureView(
        name="test batch feature view",
        entities=[],
        ttl=timedelta(days=30),
        source=batch_source,
        mode="python",
        udf=lambda x: x,
    )

    with pytest.raises(ValueError):
        BatchFeatureView(
            name="test batch feature view", entities=[], ttl=timedelta(days=30)
        )

    stream_source = KafkaSource(
        name="kafka",
        timestamp_field="event_timestamp",
        kafka_bootstrap_servers="",
        message_format=AvroFormat(""),
        topic="topic",
        batch_source=FileSource(path="some path"),
    )
    with pytest.raises(ValueError):
        BatchFeatureView(
            name="test batch feature view",
            mode="python",
            udf=lambda x: x,
            entities=[],
            ttl=timedelta(days=30),
            source=stream_source,
        )


def simple_udf(x: int):
    return x + 3


def test_hash():
    file_source = FileSource(name="my-file-source", path="test.parquet")
    feature_view_1 = FeatureView(
        name="my-feature-view",
        entities=[],
        schema=[
            Field(name="feature1", dtype=Float32),
            Field(name="feature2", dtype=Float32),
        ],
        source=file_source,
    )

    feature_view_2 = FeatureView(
        name="my-feature-view",
        entities=[],
        schema=[
            Field(name="feature1", dtype=Float32),
            Field(name="feature2", dtype=Float32),
        ],
        source=file_source,
    )
    feature_view_3 = FeatureView(
        name="my-feature-view",
        entities=[],
        schema=[Field(name="feature1", dtype=Float32)],
        source=file_source,
    )
    feature_view_4 = FeatureView(
        name="my-feature-view",
        entities=[],
        schema=[Field(name="feature1", dtype=Float32)],
        source=file_source,
        description="test",
    )

    s1 = {feature_view_1, feature_view_2}
    assert len(s1) == 1

    s2 = {feature_view_1, feature_view_3}
    assert len(s2) == 2

    s3 = {feature_view_3, feature_view_4}
    assert len(s3) == 2

    s4 = {feature_view_1, feature_view_2, feature_view_3, feature_view_4}
    assert len(s4) == 3


def test_proto_conversion():
    file_source = FileSource(name="my-file-source", path="test.parquet")
    feature_view_1 = FeatureView(
        name="my-feature-view",
        entities=[],
        schema=[
            Field(name="feature1", dtype=Float32),
            Field(name="feature2", dtype=Float32),
        ],
        source=file_source,
    )

    feature_view_proto = feature_view_1.to_proto()
    assert (
        feature_view_proto.spec.name == "my-feature-view"
        and feature_view_proto.spec.batch_source.file_options.uri == "test.parquet"
        and feature_view_proto.spec.batch_source.name == "my-file-source"
        and feature_view_proto.spec.batch_source.type == 1
    )


def test_online_config_feature_view_round_trip() -> None:
    file_source = FileSource(name="events-source", path="events.parquet")
    online_config = OnlineConfig(
        mode="sequence",
        max_length=50,
        max_age=timedelta(days=90),
        write_mode="append",
    )
    feature_view = FeatureView(
        name="events",
        entities=[],
        schema=[Field(name="value", dtype=Float32)],
        source=file_source,
        online_config=online_config,
    )

    proto = feature_view.to_proto()
    assert proto.spec.HasField("online_config")
    assert proto.spec.online_config.mode == proto.spec.online_config.SEQUENCE
    assert proto.spec.online_config.max_length == 50
    assert proto.spec.online_config.max_age_seconds == 90 * 24 * 60 * 60
    assert proto.spec.online_config.write_mode == proto.spec.online_config.APPEND

    round_tripped = FeatureView.from_proto(proto)
    assert round_tripped.online_config == online_config
    assert round_tripped == feature_view


def test_online_config_is_absent_by_default() -> None:
    feature_view = FeatureView(name="events")

    assert not feature_view.to_proto().spec.HasField("online_config")
    assert FeatureView.from_proto(feature_view.to_proto()).online_config is None


# TODO(felixwang9817): Add tests for field mapping logic.


def test_field_types():
    with pytest.raises(TypeCheckError):
        Field(name="name", dtype=ValueType.INT32)


def test_update_materialization_intervals():
    batch_source = FileSource(path="some path")
    entity = Entity(name="entity_1", description="Some entity")
    # Create a feature view that is already present in the SQL registry
    stored_feature_view = FeatureView(
        name="my-feature-view",
        entities=[entity],
        ttl=timedelta(days=1),
        source=batch_source,
    )

    # Update the Feature View without modifying anything
    updated_feature_view = FeatureView(
        name="my-feature-view",
        entities=[entity],
        ttl=timedelta(days=1),
        source=batch_source,
    )
    updated_feature_view.update_materialization_intervals(
        stored_feature_view.materialization_intervals
    )
    assert len(updated_feature_view.materialization_intervals) == 0

    current_time = _utc_now()
    start_date = make_tzaware(current_time - timedelta(days=1))
    end_date = make_tzaware(current_time)
    updated_feature_view.materialization_intervals.append((start_date, end_date))

    # Update the Feature View, i.e. simply update the name
    second_updated_feature_view = FeatureView(
        name="my-feature-view-1",
        entities=[entity],
        ttl=timedelta(days=1),
        source=batch_source,
    )

    second_updated_feature_view.update_materialization_intervals(
        updated_feature_view.materialization_intervals
    )
    assert len(second_updated_feature_view.materialization_intervals) == 1
    assert (
        second_updated_feature_view.materialization_intervals[0][0]
        == updated_feature_view.materialization_intervals[0][0]
    )
    assert (
        second_updated_feature_view.materialization_intervals[0][1]
        == updated_feature_view.materialization_intervals[0][1]
    )


def _fv() -> FeatureView:
    return FeatureView(
        name="fv",
        entities=[Entity(name="entity_1", description="Some entity")],
        ttl=timedelta(days=1),
        source=FileSource(path="some path"),
    )


def test_add_materialization_interval_keep_all_is_default():
    fv = _fv()
    base = make_tzaware(_utc_now())
    # Default mode preserves the historical append-every-run behavior.
    for i in range(5):
        fv.add_materialization_interval(
            base + timedelta(minutes=5 * i),
            base + timedelta(minutes=5 * (i + 1)),
        )
    assert len(fv.materialization_intervals) == 5
    assert fv.most_recent_end_time == base + timedelta(minutes=5 * 5)


def test_add_materialization_interval_coalesce_contiguous():
    fv = _fv()
    base = make_tzaware(_utc_now())
    # 48 back-to-back 5-minute windows, like incremental materialization.
    for i in range(48):
        fv.add_materialization_interval(
            base + timedelta(minutes=5 * i),
            base + timedelta(minutes=5 * (i + 1)),
            "coalesce",
        )

    # Contiguous windows collapse to a single [first_start, last_end] entry.
    assert len(fv.materialization_intervals) == 1
    assert fv.materialization_intervals[0][0] == base
    assert fv.materialization_intervals[0][1] == base + timedelta(minutes=5 * 48)
    # The materialization cursor is unchanged by coalescing.
    assert fv.most_recent_end_time == base + timedelta(minutes=5 * 48)


def test_add_materialization_interval_coalesce_keeps_gaps_and_merges_overlap():
    fv = _fv()
    base = make_tzaware(_utc_now())
    day = timedelta(days=1)

    # Two windows with a gap between them stay separate.
    fv.add_materialization_interval(base, base + day, "coalesce")
    fv.add_materialization_interval(base + 3 * day, base + 4 * day, "coalesce")
    assert len(fv.materialization_intervals) == 2

    # A window overlapping the first extends it rather than adding a row.
    fv.add_materialization_interval(
        base + timedelta(hours=12), base + 2 * day, "coalesce"
    )
    assert len(fv.materialization_intervals) == 2
    assert fv.materialization_intervals[0] == (base, base + 2 * day)
    assert fv.most_recent_end_time == base + 4 * day


def test_add_materialization_interval_max_count():
    fv = _fv()
    base = make_tzaware(_utc_now())
    for i in range(10):
        fv.add_materialization_interval(
            base + timedelta(minutes=5 * i),
            base + timedelta(minutes=5 * (i + 1)),
            "max_count",
            3,
        )
    # Only the 3 most recent windows are kept, and the cursor is preserved.
    assert len(fv.materialization_intervals) == 3
    assert fv.materialization_intervals[-1][1] == base + timedelta(minutes=5 * 10)
    assert fv.most_recent_end_time == base + timedelta(minutes=5 * 10)


def test_add_materialization_interval_max_age_days():
    fv = _fv()
    base = make_tzaware(_utc_now())
    day = timedelta(days=1)
    # Windows on 10 consecutive days; keep only those within 3 days of the
    # latest end. End times run base+1d .. base+10d, cutoff = base+10d - 3d.
    for i in range(10):
        fv.add_materialization_interval(
            base + i * day, base + (i + 1) * day, "max_age_days", 3
        )
    ends = [interval[1] for interval in fv.materialization_intervals]
    cutoff = base + 10 * day - 3 * day
    assert all(end >= cutoff for end in ends)
    assert fv.most_recent_end_time == base + 10 * day
    # Ends base+7d, +8d, +9d, +10d satisfy the inclusive cutoff.
    assert len(fv.materialization_intervals) == 4


def test_create_feature_view_with_chained_views():
    file_source = FileSource(name="my-file-source", path="test.parquet")
    sink_source = FileSource(name="my-sink-source", path="sink.parquet")
    feature_view_1 = FeatureView(
        name="my-feature-view-1",
        entities=[],
        schema=[Field(name="feature1", dtype=Float32)],
        source=file_source,
    )
    feature_view_2 = FeatureView(
        name="my-feature-view-2",
        entities=[],
        schema=[Field(name="feature2", dtype=Float32)],
        source=feature_view_1,
        sink_source=sink_source,
    )
    feature_view_3 = FeatureView(
        name="my-feature-view-3",
        entities=[],
        schema=[Field(name="feature3", dtype=Float32)],
        source=[feature_view_1, feature_view_2],
        sink_source=sink_source,
    )

    assert feature_view_2.name == "my-feature-view-2"
    assert feature_view_2.schema == [Field(name="feature2", dtype=Float32)]
    assert feature_view_2.batch_source == sink_source
    assert feature_view_2.source_views == [feature_view_1]

    assert feature_view_3.name == "my-feature-view-3"
    assert feature_view_3.schema == [Field(name="feature3", dtype=Float32)]
    assert feature_view_3.batch_source == sink_source
    assert feature_view_3.source_views == [feature_view_1, feature_view_2]


def test_feature_view_to_proto_with_cycle():
    fv_a = FeatureView(
        name="fv_a",
        schema=[Field(name="feature1", dtype=Float32)],
        source=FileSource(name="source_a", path="source_a.parquet"),
        ttl=timedelta(days=1),
        entities=[],
    )

    fv_b = FeatureView(
        name="fv_b",
        schema=[Field(name="feature1", dtype=Float32)],
        source=[fv_a],
        ttl=timedelta(days=1),
        entities=[],
        sink_source=FileSource(name="sink_source_b", path="sink_b.parquet"),
    )

    fv_a = FeatureView(
        name="fv_a",
        schema=[Field(name="feature1", dtype=Float32)],
        source=[fv_b],
        ttl=timedelta(days=1),
        entities=[],
        sink_source=FileSource(name="sink_source_a", path="sink_a.parquet"),
    )
    with pytest.raises(
        ValueError, match="Cycle detected during serialization of FeatureView: fv_a"
    ):
        fv_a.to_proto()


def test_feature_view_from_proto_with_cycle():
    # Create spec_a
    spec_a = FeatureViewSpecProto()
    spec_a.name = "fv_a"
    spec_a.entities.append("entity_id")
    spec_a.features.append(Field(name="a", dtype=Float32).to_proto())
    spec_a.batch_source.CopyFrom(
        FileSource(name="source_a", path="source_a.parquet").to_proto()
    )

    # Create spec_b
    spec_b = FeatureViewSpecProto()
    spec_b.name = "fv_b"
    spec_b.entities.append("entity_id")
    spec_b.features.append(Field(name="b", dtype=Float32).to_proto())
    spec_b.batch_source.CopyFrom(
        FileSource(name="source_b", path="source_b.parquet").to_proto()
    )

    # Create the cycle: A → B → A
    spec_b.source_views.append(spec_a)
    spec_a.source_views.append(spec_b)

    # Trigger deserialization
    proto_a = FeatureViewProto(spec=spec_a, meta=FeatureViewMetaProto())

    with pytest.raises(
        ValueError, match="Cycle detected while deserializing FeatureView: fv_a"
    ):
        FeatureView.from_proto(proto_a)


def test_batch_feature_view_serialization_deserialization():
    """
    Test that BatchFeatureView with transformations correctly serializes to proto
    and deserializes back preserving both type and transformation.
    """

    def transform_udf(df: pd.DataFrame) -> pd.DataFrame:
        df["output_feature"] = df["input_feature"] * 2 + 10
        return df

    file_source = FileSource(
        name="test-source",
        path="test_data.parquet",
        timestamp_field="event_timestamp",
    )

    entity = Entity(name="test_entity", join_keys=["entity_id"])

    original_bfv = BatchFeatureView(
        name="test_batch_feature_view",
        entities=[entity],
        schema=[
            Field(name="entity_id", dtype=String),
            Field(name="input_feature", dtype=Int64),
            Field(name="output_feature", dtype=Int64),
        ],
        source=file_source,
        ttl=timedelta(days=1),
        online=True,
        description="Test batch feature view with transformation",
        tags={"team": "data_science", "env": "test"},
        owner="test_owner",
        udf=transform_udf,
        mode="python",
    )

    # Verify the original has the transformation
    assert hasattr(original_bfv, "feature_transformation")
    assert original_bfv.feature_transformation is not None
    assert original_bfv.feature_transformation.udf == transform_udf

    # Serialize to proto
    proto = original_bfv.to_proto()

    # Verify proto has the transformation field
    assert proto.spec.HasField("feature_transformation")
    assert proto.spec.feature_transformation.HasField("user_defined_function")
    assert (
        proto.spec.feature_transformation.user_defined_function.name == "transform_udf"
    )
    assert proto.spec.feature_transformation.user_defined_function.body != b""

    # Deserialize from proto using FeatureView.from_proto()
    # This should return a BatchFeatureView, not a generic FeatureView
    deserialized = FeatureView.from_proto(proto)

    # Verify the type is preserved
    assert isinstance(deserialized, BatchFeatureView), (
        f"Expected BatchFeatureView but got {type(deserialized).__name__}. "
        "Type should be preserved during deserialization."
    )

    # Verify basic attributes
    assert deserialized.name == "test_batch_feature_view"
    assert deserialized.description == "Test batch feature view with transformation"
    assert deserialized.tags == {"team": "data_science", "env": "test"}
    assert deserialized.owner == "test_owner"
    assert deserialized.ttl == timedelta(days=1)
    assert deserialized.online is True

    # Verify the transformation is preserved
    assert hasattr(deserialized, "feature_transformation")
    assert deserialized.feature_transformation is not None

    # Verify the UDF is functional by testing it
    test_df = pd.DataFrame({"input_feature": [1, 2, 3]})
    result_df = deserialized.feature_transformation.udf(test_df)
    expected_df = pd.DataFrame(
        {"input_feature": [1, 2, 3], "output_feature": [12, 14, 16]}
    )
    pd.testing.assert_frame_equal(result_df, expected_df)

    # Test round-trip: serialize again and verify consistency
    second_proto = deserialized.to_proto()
    second_deserialized = FeatureView.from_proto(second_proto)

    assert isinstance(second_deserialized, BatchFeatureView)
    assert second_deserialized.name == original_bfv.name
    assert second_deserialized.feature_transformation is not None


def test_batch_feature_view_aggregations_and_tiling_round_trip() -> None:
    """Aggregations and tiling config on a batch feature view survive proto round-trip.

    Before tiling was lifted to the base FeatureView, FeatureViewSpec carried
    neither aggregations nor tiling fields, so a BatchFeatureView lost both on
    to_proto()->from_proto(), and `feast apply` could not persist batch tiling.
    """
    file_source = FileSource(
        name="test-source",
        path="test_data.parquet",
        timestamp_field="event_timestamp",
    )
    aggregations = [
        Aggregation(column="amount", function="sum", time_window=timedelta(hours=1)),
        Aggregation(column="amount", function="avg", time_window=timedelta(hours=2)),
    ]
    original_bfv = BatchFeatureView(
        name="tiled_batch_fv",
        entities=[Entity(name="driver", join_keys=["driver_id"])],
        schema=[
            Field(name="driver_id", dtype=Int64),
            Field(name="amount", dtype=Float32),
        ],
        source=file_source,
        ttl=timedelta(days=1),
        mode="spark",
        aggregations=aggregations,
        enable_tiling=True,
        tiling_hop_size=timedelta(minutes=5),
    )

    proto = original_bfv.to_proto()

    # The FeatureViewSpec proto itself carries the new fields.
    assert len(proto.spec.aggregations) == 2
    assert proto.spec.enable_tiling is True
    assert proto.spec.HasField("tiling_hop_size")
    assert proto.spec.tiling_hop_size.ToTimedelta() == timedelta(minutes=5)

    # The base FeatureView.from_proto (the entrypoint the registry uses) must
    # recover the BatchFeatureView type from the aggregations in the spec, even
    # though this view has no UDF.
    deserialized = FeatureView.from_proto(proto)
    assert isinstance(deserialized, BatchFeatureView)
    assert deserialized.aggregations == aggregations
    assert deserialized.enable_tiling is True
    assert deserialized.tiling_hop_size == timedelta(minutes=5)

    # Round-trip must be equality-stable so `feast apply` sees no spurious diff.
    assert deserialized == original_bfv


def test_batch_feature_view_tiling_defaults_off() -> None:
    """Tiling is disabled by default and does not serialize a hop size."""
    bfv = BatchFeatureView(
        name="plain_batch_fv",
        entities=[Entity(name="driver", join_keys=["driver_id"])],
        schema=[
            Field(name="driver_id", dtype=Int64),
            Field(name="amount", dtype=Float32),
        ],
        source=FileSource(
            name="test-source",
            path="test_data.parquet",
            timestamp_field="event_timestamp",
        ),
        aggregations=[
            Aggregation(column="amount", function="sum", time_window=timedelta(hours=1))
        ],
    )
    assert bfv.enable_tiling is False
    assert bfv.tiling_hop_size is None

    proto = bfv.to_proto()
    assert proto.spec.enable_tiling is False
    assert not proto.spec.HasField("tiling_hop_size")

    deserialized = FeatureView.from_proto(proto)
    assert deserialized.enable_tiling is False
    assert deserialized.tiling_hop_size is None


def test_batch_feature_view_tiling_hop_must_be_smaller_than_window() -> None:
    """A hop that is not smaller than the smallest window is rejected."""
    with pytest.raises(ValueError, match="must be smaller than"):
        BatchFeatureView(
            name="bad_tiling_fv",
            entities=[Entity(name="driver", join_keys=["driver_id"])],
            schema=[
                Field(name="driver_id", dtype=Int64),
                Field(name="amount", dtype=Float32),
            ],
            source=FileSource(
                name="test-source",
                path="test_data.parquet",
                timestamp_field="event_timestamp",
            ),
            aggregations=[
                Aggregation(
                    column="amount",
                    function="sum",
                    time_window=timedelta(minutes=5),
                )
            ],
            enable_tiling=True,
            tiling_hop_size=timedelta(minutes=5),
        )


def test_batch_feature_view_copy() -> None:
    def transform_udf(df: pd.DataFrame) -> pd.DataFrame:
        return df

    bfv = BatchFeatureView(
        name="test_batch_feature_view",
        entities=[Entity(name="test_entity", join_keys=["entity_id"])],
        schema=[
            Field(name="entity_id", dtype=String),
            Field(name="input_feature", dtype=Int64),
        ],
        source=FileSource(
            name="test-source",
            path="test_data.parquet",
            timestamp_field="event_timestamp",
        ),
        udf=transform_udf,
        mode="pandas",
        batch_engine={"spark.sql.shuffle.partitions": "4"},
        aggregations=[
            Aggregation(
                column="input_feature", function="sum", time_window=timedelta(days=1)
            )
        ],
    )

    bfv_copy = copy.copy(bfv)
    assert isinstance(bfv_copy, BatchFeatureView)
    assert bfv_copy == bfv
    assert bfv_copy.mode == "pandas"
    assert bfv_copy.udf is transform_udf
    assert bfv_copy.feature_transformation is bfv.feature_transformation
    assert bfv_copy.batch_engine == {"spark.sql.shuffle.partitions": "4"}
    assert bfv_copy.aggregations == bfv.aggregations

    projected = bfv[["input_feature"]]
    assert isinstance(projected, BatchFeatureView)
    assert projected.to_proto().spec.HasField("feature_transformation")


def test_batch_feature_view_copy_keeps_online_config() -> None:
    online_config = OnlineConfig(mode="sequence", max_length=50, write_mode="append")
    bfv = BatchFeatureView(
        name="events",
        entities=[],
        schema=[Field(name="value", dtype=Float32)],
        source=FileSource(
            name="events-source",
            path="events.parquet",
            timestamp_field="event_timestamp",
        ),
        online_config=online_config,
    )

    assert copy.copy(bfv).online_config == online_config


def test_transformation_mode_serialization():
    """
    Test that transformation mode is properly serialized to proto and deserialized back.
    This verifies the fix for the mode field in Transformation.proto.
    """
    from feast.transformation.mode import TransformationMode
    from feast.transformation.pandas_transformation import PandasTransformation
    from feast.transformation.python_transformation import PythonTransformation

    def simple_udf(df: pd.DataFrame) -> pd.DataFrame:
        df["output"] = df["input"] * 2
        return df

    file_source = FileSource(
        name="test-source",
        path="test_data.parquet",
        timestamp_field="event_timestamp",
    )

    entity = Entity(name="test_entity", join_keys=["entity_id"])

    # Test different transformation modes
    test_cases = [
        ("python", TransformationMode.PYTHON, PythonTransformation),
        ("pandas", TransformationMode.PANDAS, PandasTransformation),
    ]

    for mode_str, mode_enum, transformation_class in test_cases:
        # Create BatchFeatureView with the transformation
        bfv = BatchFeatureView(
            name=f"test_bfv_{mode_str}",
            entities=[entity],
            schema=[
                Field(name="entity_id", dtype=String),
                Field(name="input", dtype=Int64),
                Field(name="output", dtype=Int64),
            ],
            source=file_source,
            ttl=timedelta(days=1),
            mode=mode_str,
            udf=simple_udf,
        )

        # Serialize to proto
        proto = bfv.to_proto()

        # Verify mode is in the proto
        assert proto.spec.HasField("feature_transformation")
        assert proto.spec.feature_transformation.HasField("user_defined_function")
        udf_proto = proto.spec.feature_transformation.user_defined_function
        assert udf_proto.mode == mode_str, (
            f"Expected mode '{mode_str}' in proto, got '{udf_proto.mode}'"
        )

        # Deserialize from proto
        deserialized = FeatureView.from_proto(proto)

        # Verify mode is preserved
        assert isinstance(deserialized, BatchFeatureView)
        # Mode can be either string or enum, so compare values
        deserialized_mode_str = (
            deserialized.mode.value
            if isinstance(deserialized.mode, TransformationMode)
            else deserialized.mode
        )
        assert deserialized_mode_str == mode_str, (
            f"Expected mode '{mode_str}' after deserialization, got '{deserialized_mode_str}'"
        )
        assert deserialized.feature_transformation is not None
        assert deserialized.feature_transformation.mode == mode_enum, (
            f"Expected transformation mode {mode_enum} after deserialization, "
            f"got {deserialized.feature_transformation.mode}"
        )


def test_mode_serialization_without_transformation():
    """
    Test that mode is properly serialized in FeatureViewSpec proto.
    This tests the scenario where mode is set on the FeatureView level,
    ensuring it's stored in the proto independently of the transformation.
    """
    from feast.transformation.mode import TransformationMode

    def simple_udf(df: pd.DataFrame) -> pd.DataFrame:
        df["output"] = df["feature1"] * 2
        return df

    file_source = FileSource(
        name="test-source",
        path="test_data.parquet",
        timestamp_field="event_timestamp",
    )

    entity = Entity(name="test_entity", join_keys=["entity_id"])

    test_modes = ["python", "pandas"]

    for mode_str in test_modes:
        bfv = BatchFeatureView(
            name=f"test_bfv_mode_in_spec_{mode_str}",
            entities=[entity],
            schema=[
                Field(name="entity_id", dtype=String),
                Field(name="feature1", dtype=Int64),
                Field(name="output", dtype=Int64),
            ],
            source=file_source,
            ttl=timedelta(days=1),
            mode=mode_str,
            udf=simple_udf,
        )

        assert bfv.mode == mode_str
        proto = bfv.to_proto()
        assert proto.spec.mode == mode_str, (
            f"Expected mode '{mode_str}' in FeatureViewSpec proto, got '{proto.spec.mode}'"
        )
        deserialized = FeatureView.from_proto(proto)
        assert isinstance(deserialized, FeatureView)

        # With UDF, should deserialize as BatchFeatureView
        assert isinstance(deserialized, BatchFeatureView), (
            f"Expected BatchFeatureView, got {type(deserialized).__name__}"
        )

        # Verify mode is preserved from FeatureViewSpec proto
        deserialized_mode_str = (
            deserialized.mode.value
            if isinstance(deserialized.mode, TransformationMode)
            else deserialized.mode
        )
        assert deserialized_mode_str == mode_str, (
            f"Expected mode '{mode_str}' after deserialization, got '{deserialized_mode_str}'"
        )

        assert deserialized.feature_transformation is not None, (
            "Expected transformation to be present"
        )


def test_feature_view_org_field():
    """Test that the optional `org` field is stored, serialized, and round-trips correctly."""
    file_source = FileSource(name="my-file-source", path="test.parquet")

    # org is optional — defaults to empty string
    fv_no_org = FeatureView(
        name="fv-no-org",
        entities=[],
        schema=[Field(name="feature1", dtype=Float32)],
        source=file_source,
    )
    assert fv_no_org.org == ""

    # org can be set explicitly
    fv_with_org = FeatureView(
        name="fv-with-org",
        entities=[],
        schema=[Field(name="feature1", dtype=Float32)],
        source=file_source,
        org="ads",
    )
    assert fv_with_org.org == "ads"

    # org is serialized to proto
    proto = fv_with_org.to_proto()
    assert proto.spec.org == "ads"

    # org survives a proto round-trip
    roundtripped = FeatureView.from_proto(proto)
    assert roundtripped.org == "ads"

    # a view without org round-trips to empty string
    proto_no_org = fv_no_org.to_proto()
    assert proto_no_org.spec.org == ""
    roundtripped_no_org = FeatureView.from_proto(proto_no_org)
    assert roundtripped_no_org.org == ""

    # equality respects org
    fv_org_a = FeatureView(
        name="fv-eq",
        entities=[],
        schema=[Field(name="feature1", dtype=Float32)],
        source=file_source,
        org="ads",
    )
    fv_org_b = FeatureView(
        name="fv-eq",
        entities=[],
        schema=[Field(name="feature1", dtype=Float32)],
        source=file_source,
        org="search",
    )
    assert fv_org_a != fv_org_b
