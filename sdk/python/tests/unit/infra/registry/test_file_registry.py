import os
import tempfile
import threading
from datetime import timedelta
from unittest.mock import patch

import pandas as pd
import pytest

from feast import Field
from feast.batch_feature_view import BatchFeatureView
from feast.data_source import PushSource
from feast.entity import Entity
from feast.errors import ConflictingFeatureViewNames, FeatureViewPinConflict
from feast.feature_view import FeatureView
from feast.infra.offline_stores.file_source import FileSource
from feast.infra.registry.registry import Registry
from feast.labeling.label_view import LabelView
from feast.on_demand_feature_view import OnDemandFeatureView
from feast.project import Project
from feast.protos.feast.core.Registry_pb2 import Registry as RegistryProto
from feast.repo_config import RegistryConfig
from feast.stream_feature_view import StreamFeatureView
from feast.transformation.pandas_transformation import PandasTransformation
from feast.types import Float32, Float64, String
from feast.utils import _utc_now, make_tzaware
from feast.value_type import ValueType


@pytest.fixture
def file_registry():
    fd, registry_path = tempfile.mkstemp()
    config = RegistryConfig(path=registry_path)
    registry = Registry("test_project", config, None)
    yield registry
    registry.teardown()


def _make_sources():
    file_source = FileSource(
        path="driver_stats.parquet",
        timestamp_field="event_timestamp",
        created_timestamp_column="created",
    )
    push_source = PushSource(name="driver_push", batch_source=file_source)
    return file_source, push_source


@pytest.mark.parametrize("mode", ["pandas", "sql", "flink"])
def test_apply_batch_feature_view_stores_changed_udf(file_registry, mode):
    """Re-applying a BatchFeatureView with a new UDF must store the new UDF."""
    entity = Entity(name="driver", join_keys=["driver_id"])
    file_registry.apply_entity(entity, "test_project")
    file_source, _ = _make_sources()

    def make_view(udf, udf_string):
        return BatchFeatureView(
            name="driver_bfv",
            entities=[entity],
            mode=mode,
            source=file_source,
            schema=[Field(name="out", dtype=Float32)],
            ttl=timedelta(days=1),
            udf=udf,
            udf_string=udf_string,
        )

    def udf_a(df):
        return df

    def udf_b(df):
        return df

    view_a = make_view(udf_a, "udf_a source")
    file_registry.apply_feature_view(view_a, "test_project")

    # Re-applying the same definition works and stays a metadata-only update.
    file_registry.apply_feature_view(make_view(udf_a, "udf_a source"), "test_project")
    stored_a = BatchFeatureView.from_proto(view_a.to_proto())
    assert not view_a._schema_or_udf_changed(stored_a)

    file_registry.apply_feature_view(make_view(udf_b, "udf_b source"), "test_project")

    stored = file_registry.get_feature_view("driver_bfv", "test_project")
    assert type(stored.feature_transformation) is type(view_a.feature_transformation)
    assert stored.feature_transformation.udf_string == "udf_b source"


@pytest.mark.parametrize(
    "mode,value,expected_count",
    [
        ("keep_all", None, 10),
        ("coalesce", None, 1),
        ("max_count", 3, 3),
    ],
)
def test_apply_materialization_respects_retention(mode, value, expected_count):
    """apply_materialization bounds the interval list per the configured policy."""
    fd, registry_path = tempfile.mkstemp()
    config = RegistryConfig(
        path=registry_path,
        materialization_intervals_retention_mode=mode,
        materialization_intervals_retention_value=value,
    )
    registry = Registry("test_project", config, None)
    try:
        entity = Entity(name="driver", join_keys=["driver_id"])
        registry.apply_entity(entity, "test_project")
        file_source, _ = _make_sources()
        fv = FeatureView(
            name="driver_fv",
            entities=[entity],
            source=file_source,
            schema=[Field(name="out", dtype=Float32)],
            ttl=timedelta(days=1),
        )
        registry.apply_feature_view(fv, "test_project")

        base = make_tzaware(_utc_now())
        for i in range(10):
            registry.apply_materialization(
                fv,
                "test_project",
                base + timedelta(minutes=5 * i),
                base + timedelta(minutes=5 * (i + 1)),
            )

        stored = registry.get_feature_view("driver_fv", "test_project")
        assert len(stored.materialization_intervals) == expected_count
        # Every mode preserves the materialization cursor.
        assert stored.most_recent_end_time == base + timedelta(minutes=5 * 10)
    finally:
        registry.teardown()


@pytest.mark.parametrize("change", ["constant", "default", "closure"])
def test_reapply_batch_feature_view_detects_udf_change_without_source(
    file_registry, change
):
    """With an empty udf_string, a UDF change that bytecode alone misses is stored."""
    entity = Entity(name="driver", join_keys=["driver_id"])
    file_registry.apply_entity(entity, "test_project")
    file_source, _ = _make_sources()

    def with_default(query):
        def udf(_, query=query):
            return query

        return udf

    def with_closure(query):
        return lambda _: query

    old_udf, new_udf = {
        "constant": (lambda _: "SELECT 1", lambda _: "SELECT 2"),
        "default": (with_default("SELECT 1"), with_default("SELECT 2")),
        "closure": (with_closure("SELECT 1"), with_closure("SELECT 2")),
    }[change]

    def make_view(udf):
        return BatchFeatureView(
            name="driver_bfv",
            entities=[entity],
            mode="sql",
            source=file_source,
            schema=[Field(name="out", dtype=Float32)],
            ttl=timedelta(days=1),
            udf=udf,
            udf_string="",
        )

    old_view = make_view(old_udf)
    file_registry.apply_feature_view(old_view, "test_project")

    # Re-applying the same UDF works and stays a metadata-only update.
    file_registry.apply_feature_view(make_view(old_udf), "test_project")
    assert not old_view._schema_or_udf_changed(
        BatchFeatureView.from_proto(old_view.to_proto())
    )

    file_registry.apply_feature_view(make_view(new_udf), "test_project")

    stored = file_registry.get_feature_view("driver_bfv", "test_project")
    assert stored.feature_transformation.udf(None) == "SELECT 2"


def test_pin_batch_feature_view_rejects_changed_udf(file_registry):
    """Pinning a version while also changing the UDF raises instead of dropping it."""
    entity = Entity(name="driver", join_keys=["driver_id"])
    file_registry.apply_entity(entity, "test_project")
    file_source, _ = _make_sources()

    def make_view(udf, udf_string, version="latest"):
        return BatchFeatureView(
            name="driver_bfv",
            entities=[entity],
            mode="pandas",
            source=file_source,
            schema=[Field(name="out", dtype=Float32)],
            ttl=timedelta(days=1),
            udf=udf,
            udf_string=udf_string,
            version=version,
        )

    def udf_a(df):
        return df

    def udf_b(df):
        return df

    def udf_c(df):
        return df

    file_registry.apply_feature_view(make_view(udf_a, "udf_a source"), "test_project")
    file_registry.apply_feature_view(make_view(udf_b, "udf_b source"), "test_project")

    with pytest.raises(FeatureViewPinConflict):
        file_registry.apply_feature_view(
            make_view(udf_c, "udf_c source", version="v0"), "test_project"
        )

    # Pinning with the active definition unchanged still restores v0.
    file_registry.apply_feature_view(
        make_view(udf_b, "udf_b source", version="v0"), "test_project"
    )
    stored = file_registry.get_feature_view("driver_bfv", "test_project")
    assert stored.feature_transformation.udf_string == "udf_a source"


_UDF_FACTORIES = """
import numpy as np


def make_query_udf(query):
    def udf(df):
        return " ".join(word for word in query.split())

    return udf


def make_array_udf(values):
    weights = np.array(values)

    def udf(df):
        return df * weights

    return udf
"""


_SOURCE_EDITS = {
    "none": lambda source: source,
    # A line added above the factories moves every UDF down.
    "moved": lambda source: "\n" + source,
    # A blank line inside the UDF body changes only its line table.
    "reformatted": lambda source: source.replace("(df):\n", "(df):\n\n"),
}


def _load_udf(factory, arg, edit="none"):
    """Build a UDF from a module that is not importable, so dill stores it by value."""
    namespace = {"__name__": "feature_definitions_not_importable"}
    source = _SOURCE_EDITS[edit](_UDF_FACTORIES)
    exec(compile(source, "feature_definitions.py", "exec"), namespace)
    return namespace[factory](arg)


@pytest.mark.parametrize(
    "factory, arg, edit, changed",
    [
        ("make_query_udf", "SELECT 1", "moved", False),
        ("make_query_udf", "SELECT 1", "reformatted", False),
        ("make_query_udf", "SELECT 2", "moved", True),
        ("make_array_udf", [1, 2], "none", False),
        ("make_array_udf", [1, 3], "none", True),
    ],
    ids=["moved", "reformatted", "moved_and_edited", "same_array", "edited_array"],
)
def test_pin_batch_feature_view_compares_udf_without_source(
    file_registry, factory, arg, edit, changed
):
    """Without a udf_string, moving the UDF or capturing an array is not an edit."""
    entity = Entity(name="driver", join_keys=["driver_id"])
    file_registry.apply_entity(entity, "test_project")
    file_source, _ = _make_sources()

    def make_view(udf, version="latest"):
        return BatchFeatureView(
            name="driver_bfv",
            entities=[entity],
            mode="pandas",
            source=file_source,
            schema=[Field(name="out", dtype=Float32)],
            ttl=timedelta(days=1),
            udf=udf,
            udf_string="",
            version=version,
        )

    base_arg = {"make_query_udf": "SELECT 1", "make_array_udf": [1, 2]}[factory]
    file_registry.apply_feature_view(
        make_view(_load_udf("make_query_udf", "SELECT 0")), "test_project"
    )
    file_registry.apply_feature_view(
        make_view(_load_udf(factory, base_arg)), "test_project"
    )

    # The version check and the pin check agree on what counts as an edit.
    active = file_registry.get_feature_view("driver_bfv", "test_project")
    candidate = make_view(_load_udf(factory, arg, edit))
    assert candidate._schema_or_udf_changed(active) is changed

    pinned = make_view(_load_udf(factory, arg, edit), version="v0")
    if changed:
        with pytest.raises(FeatureViewPinConflict):
            file_registry.apply_feature_view(pinned, "test_project")
    else:
        file_registry.apply_feature_view(pinned, "test_project")
        stored = file_registry.get_feature_view("driver_bfv", "test_project")
        assert stored.current_version_number == 0
        assert stored.feature_transformation.udf(None) == "SELECT 0"


def test_repeat_pin_batch_feature_view_after_udf_rollback(file_registry):
    """An accepted pin applies again unchanged, but not with a newly edited UDF."""
    entity = Entity(name="driver", join_keys=["driver_id"])
    file_registry.apply_entity(entity, "test_project")
    file_source, _ = _make_sources()

    def make_view(udf, udf_string, version="latest"):
        return BatchFeatureView(
            name="driver_bfv",
            entities=[entity],
            mode="pandas",
            source=file_source,
            schema=[Field(name="out", dtype=Float32)],
            ttl=timedelta(days=1),
            udf=udf,
            udf_string=udf_string,
            version=version,
        )

    def udf_a(df):
        return df

    def udf_b(df):
        return df

    def udf_c(df):
        return df

    def assert_v0_active():
        stored = file_registry.get_feature_view("driver_bfv", "test_project")
        assert stored.current_version_number == 0
        assert stored.feature_transformation.udf_string == "udf_a source"
        versions = file_registry.list_feature_view_versions(
            "driver_bfv", "test_project"
        )
        assert [v["version_number"] for v in versions] == [0, 1]
        return stored

    file_registry.apply_feature_view(make_view(udf_a, "udf_a source"), "test_project")
    file_registry.apply_feature_view(make_view(udf_b, "udf_b source"), "test_project")

    # Roll back by changing only the version, then apply the same repository again.
    file_registry.apply_feature_view(
        make_view(udf_b, "udf_b source", version="v0"), "test_project"
    )
    stored = assert_v0_active()
    file_registry.apply_feature_view(
        make_view(udf_b, "udf_b source", version="v0"), "test_project"
    )
    assert_v0_active()

    # Re-applying the registry's own view, as a state update does, keeps the pin.
    file_registry.apply_feature_view(stored, "test_project")
    file_registry.apply_feature_view(
        make_view(udf_b, "udf_b source", version="v0"), "test_project"
    )
    assert_v0_active()

    with pytest.raises(FeatureViewPinConflict):
        file_registry.apply_feature_view(
            make_view(udf_c, "udf_c source", version="v0"), "test_project"
        )
    assert_v0_active()

    # Changing only the version of the accepted declaration restores v1, while
    # a newly edited UDF is still rejected for that version.
    with pytest.raises(FeatureViewPinConflict):
        file_registry.apply_feature_view(
            make_view(udf_c, "udf_c source", version="v1"), "test_project"
        )
    assert_v0_active()
    file_registry.apply_feature_view(
        make_view(udf_b, "udf_b source", version="v1"), "test_project"
    )
    stored = file_registry.get_feature_view("driver_bfv", "test_project")
    assert stored.current_version_number == 1
    assert stored.feature_transformation.udf_string == "udf_b source"
    versions = file_registry.list_feature_view_versions("driver_bfv", "test_project")
    assert [v["version_number"] for v in versions] == [0, 1]

    # Pinning with the restored definition replaces the accepted declaration,
    # so going back to the v1 UDF is an edit again.
    file_registry.apply_feature_view(
        make_view(udf_b, "udf_b source", version="v0"), "test_project"
    )
    assert_v0_active()
    file_registry.apply_feature_view(
        make_view(udf_a, "udf_a source", version="v0"), "test_project"
    )
    with pytest.raises(FeatureViewPinConflict):
        file_registry.apply_feature_view(
            make_view(udf_b, "udf_b source", version="v0"), "test_project"
        )
    assert_v0_active()


def test_repeat_pin_feature_view_after_schema_rollback(file_registry):
    """The same holds for a FeatureView whose versions differ in schema."""
    entity = Entity(name="driver", join_keys=["driver_id"])
    file_registry.apply_entity(entity, "test_project")
    file_source, _ = _make_sources()

    def make_view(features, version="latest"):
        return FeatureView(
            name="driver_fv",
            entities=[entity],
            ttl=timedelta(days=1),
            schema=[Field(name=name, dtype=Float32) for name in features],
            source=file_source,
            version=version,
        )

    def active_features():
        stored = file_registry.get_feature_view("driver_fv", "test_project")
        assert stored.current_version_number == 0
        return sorted(feature.name for feature in stored.features)

    file_registry.apply_feature_view(make_view(["a"]), "test_project")
    file_registry.apply_feature_view(make_view(["a", "b"]), "test_project")

    for _ in range(2):
        file_registry.apply_feature_view(
            make_view(["a", "b"], version="v0"), "test_project"
        )
        assert active_features() == ["a"]

    with pytest.raises(FeatureViewPinConflict):
        file_registry.apply_feature_view(
            make_view(["a", "c"], version="v0"), "test_project"
        )

    file_registry.apply_feature_view(make_view(["a"], version="v0"), "test_project")
    with pytest.raises(FeatureViewPinConflict):
        file_registry.apply_feature_view(
            make_view(["a", "b"], version="v0"), "test_project"
        )
    assert active_features() == ["a"]


def test_same_project_name_conflict_batch_vs_stream(file_registry):
    """A FeatureView and StreamFeatureView with the same name in the same project must raise ConflictingFeatureViewNames."""
    entity = Entity(name="driver", value_type=ValueType.STRING, join_keys=["driver_id"])
    file_registry.apply_entity(entity, "test_project")

    file_source, push_source = _make_sources()

    batch_view = FeatureView(
        name="driver_activity",
        entities=[entity],
        ttl=timedelta(days=1),
        schema=[Field(name="conv_rate", dtype=Float32)],
        source=file_source,
    )
    file_registry.apply_feature_view(batch_view, "test_project")

    stream_view = StreamFeatureView(
        name="driver_activity",
        source=push_source,
        entities=[entity],
        schema=[Field(name="conv_rate", dtype=Float32)],
        timestamp_field="event_timestamp",
    )
    with pytest.raises(ConflictingFeatureViewNames):
        file_registry.apply_feature_view(stream_view, "test_project")


def test_cross_project_name_does_not_conflict_batch_vs_stream(file_registry):
    """A FeatureView in project_a and a StreamFeatureView with the same name in project_b
    must not raise ConflictingFeatureViewNames.

    Before the fix, _existing_feature_view_names_to_fvs scanned all projects,
    so the type mismatch between the two projects triggered a spurious error.
    """
    entity = Entity(name="driver", value_type=ValueType.STRING, join_keys=["driver_id"])
    file_registry.apply_entity(entity, "project_a")
    file_registry.apply_entity(entity, "project_b")

    file_source, push_source = _make_sources()

    batch_view = FeatureView(
        name="driver_activity",
        entities=[entity],
        ttl=timedelta(days=1),
        schema=[Field(name="conv_rate", dtype=Float32)],
        source=file_source,
    )
    file_registry.apply_feature_view(batch_view, "project_a")

    stream_view = StreamFeatureView(
        name="driver_activity",
        source=push_source,
        entities=[entity],
        schema=[Field(name="conv_rate", dtype=Float32)],
        timestamp_field="event_timestamp",
    )
    # Must not raise — same name, different project, different type.
    file_registry.apply_feature_view(stream_view, "project_b")


def _label_view_and_feature_view_sharing_a_name():
    entity = Entity(name="driver", value_type=ValueType.STRING, join_keys=["driver_id"])
    file_source, _ = _make_sources()
    label_view = LabelView(
        name="driver_activity",
        entities=[entity],
        schema=[Field(name="is_fraud", dtype=String)],
    )
    feature_view = FeatureView(
        name="driver_activity",
        entities=[entity],
        ttl=timedelta(days=1),
        schema=[Field(name="conv_rate", dtype=Float32)],
        source=file_source,
    )
    return entity, label_view, feature_view


def test_cross_project_name_does_not_conflict_label_vs_batch(file_registry):
    """A LabelView in project_a and a FeatureView with the same name in project_b
    must not raise ConflictingFeatureViewNames."""
    entity, label_view, feature_view = _label_view_and_feature_view_sharing_a_name()
    file_registry.apply_entity(entity, "project_a")
    file_registry.apply_entity(entity, "project_b")

    file_registry.apply_feature_view(label_view, "project_a")
    # Must not raise — same name, different project, different type.
    file_registry.apply_feature_view(feature_view, "project_b")


def test_reapply_feature_view_ignores_label_view_in_other_project(file_registry):
    """Re-applying a FeatureView must not be rejected because a LabelView with
    the same name exists in another project."""
    entity, label_view, feature_view = _label_view_and_feature_view_sharing_a_name()
    file_registry.apply_entity(entity, "project_a")
    file_registry.apply_entity(entity, "project_b")

    file_registry.apply_feature_view(feature_view, "project_b")
    file_registry.apply_feature_view(label_view, "project_a")
    # Must not raise — the LabelView lives in a different project.
    file_registry.apply_feature_view(feature_view, "project_b")


def test_same_project_name_still_conflicts_label_vs_batch(file_registry):
    """A LabelView and a FeatureView sharing a name within one project still conflict."""
    entity, label_view, feature_view = _label_view_and_feature_view_sharing_a_name()
    file_registry.apply_entity(entity, "test_project")

    file_registry.apply_feature_view(label_view, "test_project")
    with pytest.raises(ConflictingFeatureViewNames):
        file_registry.apply_feature_view(feature_view, "test_project")


@pytest.mark.parametrize("with_udf", [False, True])
def test_reapply_unchanged_stream_feature_view_is_metadata_only(
    file_registry, with_udf
):
    """Re-applying an unchanged StreamFeatureView must not create a new version,
    and a metadata-only update must still store the tiling configuration."""
    entity = Entity(name="driver", value_type=ValueType.STRING, join_keys=["driver_id"])
    file_registry.apply_entity(entity, "test_project")
    _, push_source = _make_sources()

    def udf(df):
        return df

    def versions():
        return [
            v["version"]
            for v in file_registry.list_feature_view_versions(
                "driver_sfv", "test_project"
            )
        ]

    def make_view(**kwargs):
        udf_kwargs = {"udf": udf, "udf_string": "udf source"} if with_udf else {}
        return StreamFeatureView(
            name="driver_sfv",
            source=push_source,
            entities=[entity],
            schema=[Field(name="conv_rate", dtype=Float32)],
            timestamp_field="event_timestamp",
            **udf_kwargs,
            **kwargs,
        )

    view = make_view()
    file_registry.apply_feature_view(view, "test_project")
    assert not view._schema_or_udf_changed(
        StreamFeatureView.from_proto(view.to_proto())
    )

    file_registry.apply_feature_view(make_view(), "test_project")
    file_registry.apply_feature_view(make_view(), "test_project")
    assert versions() == ["v0"]

    file_registry.apply_feature_view(
        make_view(enable_tiling=True, tiling_hop_size=timedelta(minutes=1)),
        "test_project",
    )
    assert versions() == ["v0"]
    stored = file_registry.get_stream_feature_view("driver_sfv", "test_project")
    assert stored.enable_tiling
    assert stored.tiling_hop_size == timedelta(minutes=1)

    file_registry.apply_feature_view(make_view(), "test_project")
    stored = file_registry.get_stream_feature_view("driver_sfv", "test_project")
    assert not stored.enable_tiling
    assert stored.tiling_hop_size is None


@pytest.mark.parametrize("change", ["constant", "default", "closure"])
def test_reapply_stream_feature_view_stores_udf_change_without_source(
    file_registry, change
):
    """With no udf_string, a UDF change that bytecode alone misses is stored as a
    new version, while re-applying the same UDF stays metadata-only."""
    entity = Entity(name="driver", value_type=ValueType.STRING, join_keys=["driver_id"])
    file_registry.apply_entity(entity, "test_project")
    _, push_source = _make_sources()

    def with_default(offset):
        def udf(df, offset=offset):
            return df + offset

        return udf

    def with_closure(offset):
        return lambda df: df + offset

    old_udf, new_udf = {
        "constant": (lambda df: df + 1, lambda df: df + 2),
        "default": (with_default(1), with_default(2)),
        "closure": (with_closure(1), with_closure(2)),
    }[change]

    def versions():
        return [
            v["version"]
            for v in file_registry.list_feature_view_versions(
                "driver_sfv", "test_project"
            )
        ]

    def make_view(udf):
        return StreamFeatureView(
            name="driver_sfv",
            source=push_source,
            entities=[entity],
            schema=[Field(name="conv_rate", dtype=Float32)],
            timestamp_field="event_timestamp",
            udf=udf,
        )

    file_registry.apply_feature_view(make_view(old_udf), "test_project")
    file_registry.apply_feature_view(make_view(old_udf), "test_project")
    assert versions() == ["v0"]

    file_registry.apply_feature_view(make_view(new_udf), "test_project")
    assert versions() == ["v0", "v1"]
    stored = file_registry.get_stream_feature_view("driver_sfv", "test_project")
    assert stored.udf(10) == 12


def test_cached_read_does_not_wait_for_in_progress_refresh(
    file_registry: Registry,
) -> None:
    """A read the cache can serve must not wait for a refresh in progress."""
    results: list[list[Project]] = []

    def cached_read() -> None:
        results.append(file_registry.list_projects(allow_cache=True))

    thread = threading.Thread(target=cached_read, daemon=True)

    # Hold the lock to simulate a refresh stuck downloading in another thread.
    file_registry._refresh_lock.acquire()
    try:
        thread.start()
        thread.join(timeout=2)
        assert not thread.is_alive(), "cached read waited for the refresh lock"
    finally:
        file_registry._refresh_lock.release()
        thread.join(timeout=5)

    assert results == [[]]


def test_expired_cache_read_fetches_from_store(file_registry: Registry) -> None:
    """Once the TTL has passed, a cached read must download a fresh registry."""
    fresh_proto = RegistryProto()
    fresh_proto.projects.append(Project(name="fresh_project").to_proto())
    file_registry.cached_registry_proto_ttl = timedelta(seconds=1)
    file_registry.cached_registry_proto_created = _utc_now() - timedelta(seconds=5)

    with patch.object(
        file_registry._registry_store,
        "get_registry_proto",
        return_value=fresh_proto,
    ):
        projects = file_registry.list_projects(allow_cache=True)

    assert [p.name for p in projects] == ["fresh_project"]


def test_cached_read_waits_for_reload_of_modified_local_file(
    file_registry: Registry,
) -> None:
    """A cached read during a reload of a changed file must wait for the new snapshot."""
    registry_path = file_registry._file_path
    last_read_mtime = file_registry._file_mtime
    assert registry_path is not None
    assert last_read_mtime is not None

    # Change the registry file and move its mtime past the last read.
    writer = Registry("test_project", RegistryConfig(path=str(registry_path)), None)
    writer.apply_project(Project(name="written_project"), commit=True)
    future_mtime = last_read_mtime + 10
    os.utime(registry_path, (future_mtime, future_mtime))

    reload_started = threading.Event()
    release_reload = threading.Event()
    real_get_registry_proto = file_registry._registry_store.get_registry_proto
    results: dict[str, list[Project]] = {}

    def paused_get_registry_proto() -> RegistryProto:
        reload_started.set()
        release_reload.wait(timeout=10)
        return real_get_registry_proto()

    def cached_read(name: str) -> None:
        results[name] = file_registry.list_projects(allow_cache=True)

    reloading_read = threading.Thread(
        target=cached_read, args=("reloading",), daemon=True
    )
    concurrent_read = threading.Thread(
        target=cached_read, args=("concurrent",), daemon=True
    )

    # Pause the reload inside get_registry_proto and start a second read meanwhile.
    with patch.object(
        file_registry._registry_store,
        "get_registry_proto",
        side_effect=paused_get_registry_proto,
    ):
        reloading_read.start()
        try:
            assert reload_started.wait(timeout=5), "reload did not start"
            concurrent_read.start()
            concurrent_read.join(timeout=0.5)
            assert concurrent_read.is_alive(), "cached read returned during reload"
        finally:
            release_reload.set()
            reloading_read.join(timeout=5)
    concurrent_read.join(timeout=5)

    assert [p.name for p in results["reloading"]] == ["written_project"]
    assert [p.name for p in results["concurrent"]] == ["written_project"]


def test_reapply_label_view_stores_changed_entities(file_registry):
    """Re-applying a LabelView keyed by a different entity must store the new keys."""
    driver = Entity(name="driver", join_keys=["driver_id"])
    customer = Entity(name="customer", join_keys=["customer_id"])
    file_registry.apply_entity(driver, "test_project")
    file_registry.apply_entity(customer, "test_project")

    def make_view(entity):
        return LabelView(
            name="fraud_labels",
            entities=[entity],
            schema=[Field(name="is_fraud", dtype=String)],
        )

    file_registry.apply_feature_view(make_view(driver), "test_project")
    file_registry.apply_feature_view(make_view(customer), "test_project")

    stored = file_registry.get_label_view("fraud_labels", "test_project")
    assert stored.entities == ["customer"]
    assert stored.join_keys == ["customer_id"]


def test_reapply_feature_views_stores_changed_org(file_registry):
    """Re-applying a feature view with only a new org must store the new org."""
    entity = Entity(name="driver", value_type=ValueType.STRING, join_keys=["driver_id"])
    file_registry.apply_entity(entity, "test_project")
    file_source, push_source = _make_sources()

    def udf(features_df: pd.DataFrame) -> pd.DataFrame:
        return pd.DataFrame({"conv_rate_plus_one": features_df["conv_rate"] + 1})

    def make_views(org):
        feature_view = FeatureView(
            name="driver_stats",
            entities=[entity],
            ttl=timedelta(days=1),
            schema=[Field(name="conv_rate", dtype=Float32)],
            source=file_source,
            org=org,
        )
        stream_view = StreamFeatureView(
            name="driver_stream",
            source=push_source,
            entities=[entity],
            schema=[Field(name="conv_rate", dtype=Float32)],
            timestamp_field="event_timestamp",
            org=org,
        )
        on_demand_view = OnDemandFeatureView(
            name="driver_odfv",
            sources=[feature_view],
            schema=[Field(name="conv_rate_plus_one", dtype=Float64)],
            feature_transformation=PandasTransformation(udf, "udf source"),
            org=org,
        )
        return [feature_view, stream_view, on_demand_view]

    for view in make_views("ads"):
        file_registry.apply_feature_view(view, "test_project")
    for view in make_views("search"):
        file_registry.apply_feature_view(view, "test_project")

    feature_view = file_registry.get_feature_view("driver_stats", "test_project")
    stream_view = file_registry.get_stream_feature_view("driver_stream", "test_project")
    on_demand_view = file_registry.get_on_demand_feature_view(
        "driver_odfv", "test_project"
    )
    assert feature_view.org == "search"
    assert stream_view.org == "search"
    assert on_demand_view.org == "search"


@pytest.mark.parametrize(
    "first_track_metrics, second_track_metrics",
    [(True, True), (False, True), (True, False)],
)
def test_reapply_on_demand_feature_view_keeps_track_metrics(
    file_registry, first_track_metrics, second_track_metrics
):
    """Re-applying an OnDemandFeatureView must store its track_metrics setting.

    track_metrics is kept in the proto as an internal tag, so the metadata-only
    update path, which replaces the stored tags, must not drop it.
    """
    entity = Entity(name="driver", value_type=ValueType.STRING, join_keys=["driver_id"])
    file_registry.apply_entity(entity, "test_project")
    file_source, _ = _make_sources()
    feature_view = FeatureView(
        name="driver_stats",
        entities=[entity],
        ttl=timedelta(days=1),
        schema=[Field(name="conv_rate", dtype=Float32)],
        source=file_source,
    )
    file_registry.apply_feature_view(feature_view, "test_project")

    def udf(features_df: pd.DataFrame) -> pd.DataFrame:
        return pd.DataFrame({"conv_rate_plus_one": features_df["conv_rate"] + 1})

    def make_view(track_metrics):
        return OnDemandFeatureView(
            name="driver_odfv",
            sources=[feature_view],
            schema=[Field(name="conv_rate_plus_one", dtype=Float64)],
            feature_transformation=PandasTransformation(udf, "udf source"),
            tags={"team": "ads"},
            track_metrics=track_metrics,
        )

    file_registry.apply_feature_view(make_view(first_track_metrics), "test_project")
    file_registry.apply_feature_view(make_view(second_track_metrics), "test_project")

    on_demand_view = file_registry.get_on_demand_feature_view(
        "driver_odfv", "test_project"
    )
    assert on_demand_view.track_metrics is second_track_metrics
    assert on_demand_view.tags == {"team": "ads"}
    # The re-apply is metadata-only, so no new version is recorded.
    assert on_demand_view.current_version_number is None
