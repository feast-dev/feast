import pytest

from feast.utils import _parse_feature_ref, _strip_version_from_ref
from feast.version_utils import (
    generate_version_id,
    normalize_version_string,
    parse_version,
    version_tag,
)


class TestParseVersion:
    def test_latest_string(self):
        is_latest, num = parse_version("latest")
        assert is_latest is True
        assert num == 0

    def test_empty_string(self):
        is_latest, num = parse_version("")
        assert is_latest is True
        assert num == 0

    def test_latest_case_insensitive(self):
        is_latest, num = parse_version("Latest")
        assert is_latest is True

    def test_v_format(self):
        is_latest, num = parse_version("v2")
        assert is_latest is False
        assert num == 2

    def test_version_format(self):
        is_latest, num = parse_version("version3")
        assert is_latest is False
        assert num == 3

    def test_case_insensitive_v(self):
        is_latest, num = parse_version("V5")
        assert is_latest is False
        assert num == 5

    def test_case_insensitive_version(self):
        is_latest, num = parse_version("Version10")
        assert is_latest is False
        assert num == 10

    def test_v0(self):
        is_latest, num = parse_version("v0")
        assert is_latest is False
        assert num == 0

    def test_invalid_format(self):
        with pytest.raises(ValueError, match="Invalid version string"):
            parse_version("abc")

    def test_invalid_format_no_number(self):
        with pytest.raises(ValueError, match="Invalid version string"):
            parse_version("v")

    def test_invalid_format_negative(self):
        with pytest.raises(ValueError, match="Invalid version string"):
            parse_version("v-1")


class TestNormalizeVersionString:
    def test_empty_to_latest(self):
        assert normalize_version_string("") == "latest"

    def test_latest_unchanged(self):
        assert normalize_version_string("latest") == "latest"

    def test_v2_canonical(self):
        assert normalize_version_string("v2") == "v2"

    def test_version2_to_v2(self):
        assert normalize_version_string("version2") == "v2"

    def test_V3_to_v3(self):
        assert normalize_version_string("V3") == "v3"


class TestVersionTag:
    def test_simple(self):
        assert version_tag(0) == "v0"
        assert version_tag(5) == "v5"
        assert version_tag(100) == "v100"


class TestGenerateVersionId:
    def test_is_uuid(self):
        vid = generate_version_id()
        assert len(vid) == 36
        assert vid.count("-") == 4

    def test_unique(self):
        v1 = generate_version_id()
        v2 = generate_version_id()
        assert v1 != v2


class TestFeatureViewVersionField:
    def test_feature_view_default_version(self):
        from datetime import timedelta

        from feast.entity import Entity
        from feast.feature_view import FeatureView

        entity = Entity(name="entity_id", join_keys=["entity_id"])
        fv = FeatureView(
            name="test_fv",
            entities=[entity],
            ttl=timedelta(days=1),
        )
        assert fv.version == "latest"
        assert fv.current_version_number is None

    def test_feature_view_explicit_version(self):
        from datetime import timedelta

        from feast.entity import Entity
        from feast.feature_view import FeatureView

        entity = Entity(name="entity_id", join_keys=["entity_id"])
        fv = FeatureView(
            name="test_fv",
            entities=[entity],
            ttl=timedelta(days=1),
            version="v2",
        )
        assert fv.version == "v2"

    def test_feature_view_proto_roundtrip(self):
        from datetime import timedelta

        from feast.entity import Entity
        from feast.feature_view import FeatureView

        entity = Entity(name="entity_id", join_keys=["entity_id"])
        fv = FeatureView(
            name="test_fv",
            entities=[entity],
            ttl=timedelta(days=1),
            version="v3",
        )
        fv.current_version_number = 3

        proto = fv.to_proto()
        assert proto.spec.version == "v3"
        assert proto.meta.current_version_number == 3

        fv2 = FeatureView.from_proto(proto)
        assert fv2.version == "v3"
        assert fv2.current_version_number == 3

    def test_feature_view_proto_roundtrip_v0(self):
        from datetime import timedelta

        from feast.entity import Entity
        from feast.feature_view import FeatureView

        entity = Entity(name="entity_id", join_keys=["entity_id"])
        fv = FeatureView(
            name="test_fv",
            entities=[entity],
            ttl=timedelta(days=1),
            version="v0",
        )
        fv.current_version_number = 0

        proto = fv.to_proto()
        assert proto.spec.version == "v0"
        assert proto.meta.current_version_number == 0

        fv2 = FeatureView.from_proto(proto)
        assert fv2.version == "v0"
        assert fv2.current_version_number == 0

    def test_feature_view_proto_roundtrip_latest_zero(self):
        """version='latest' with current_version_number=None is preserved as
        None through proto roundtrip (proto default 0 without spec.version
        is treated as None for backward compatibility)."""
        from datetime import timedelta

        from feast.entity import Entity
        from feast.feature_view import FeatureView

        entity = Entity(name="entity_id", join_keys=["entity_id"])
        fv = FeatureView(
            name="test_fv",
            entities=[entity],
            ttl=timedelta(days=1),
            # default version="latest", current_version_number=None
        )
        assert fv.current_version_number is None

        proto = fv.to_proto()
        fv2 = FeatureView.from_proto(proto)
        assert fv2.version == "latest"
        # Proto default 0 without spec.version is treated as None
        assert fv2.current_version_number is None

    def test_feature_view_equality_with_version(self):
        from datetime import timedelta

        from feast.entity import Entity
        from feast.feature_view import FeatureView

        entity = Entity(name="entity_id", join_keys=["entity_id"])
        fv1 = FeatureView(
            name="test_fv",
            entities=[entity],
            ttl=timedelta(days=1),
            version="v2",
        )
        fv2 = FeatureView(
            name="test_fv",
            entities=[entity],
            ttl=timedelta(days=1),
            version="version2",
        )
        # v2 and version2 should be equivalent
        assert fv1 == fv2

    def test_feature_view_inequality_different_version(self):
        from datetime import timedelta

        from feast.entity import Entity
        from feast.feature_view import FeatureView

        entity = Entity(name="entity_id", join_keys=["entity_id"])
        fv1 = FeatureView(
            name="test_fv",
            entities=[entity],
            ttl=timedelta(days=1),
            version="latest",
        )
        fv2 = FeatureView(
            name="test_fv",
            entities=[entity],
            ttl=timedelta(days=1),
            version="v2",
        )
        assert fv1 != fv2

    def test_feature_view_empty_version_equals_latest(self):
        from datetime import timedelta

        from feast.entity import Entity
        from feast.feature_view import FeatureView

        entity = Entity(name="entity_id", join_keys=["entity_id"])
        fv1 = FeatureView(
            name="test_fv",
            entities=[entity],
            ttl=timedelta(days=1),
        )
        fv2 = FeatureView(
            name="test_fv",
            entities=[entity],
            ttl=timedelta(days=1),
            version="latest",
        )
        assert fv1 == fv2

    def test_feature_view_copy_preserves_version(self):
        import copy
        from datetime import timedelta

        from feast.entity import Entity
        from feast.feature_view import FeatureView

        entity = Entity(name="entity_id", join_keys=["entity_id"])
        fv = FeatureView(
            name="test_fv",
            entities=[entity],
            ttl=timedelta(days=1),
            version="v5",
        )
        fv_copy = copy.copy(fv)
        assert fv_copy.version == "v5"


class TestOnDemandFeatureViewVersionField:
    def test_odfv_default_version(self):
        from feast.data_source import RequestSource
        from feast.field import Field
        from feast.on_demand_feature_view import OnDemandFeatureView
        from feast.types import Float32

        request_source = RequestSource(
            name="vals_to_add",
            schema=[
                Field(name="val_to_add", dtype=Float32),
                Field(name="val_to_add_2", dtype=Float32),
            ],
        )
        odfv = OnDemandFeatureView(
            name="test_odfv",
            sources=[request_source],
            schema=[Field(name="output", dtype=Float32)],
            feature_transformation=_dummy_transformation(),
            mode="python",
        )
        assert odfv.version == "latest"

    def test_odfv_proto_roundtrip(self):
        from feast.data_source import RequestSource
        from feast.field import Field
        from feast.on_demand_feature_view import OnDemandFeatureView
        from feast.types import Float32

        request_source = RequestSource(
            name="vals_to_add",
            schema=[
                Field(name="val_to_add", dtype=Float32),
                Field(name="val_to_add_2", dtype=Float32),
            ],
        )
        odfv = OnDemandFeatureView(
            name="test_odfv",
            sources=[request_source],
            schema=[Field(name="output", dtype=Float32)],
            feature_transformation=_dummy_transformation(),
            mode="python",
            version="v1",
        )
        odfv.current_version_number = 1

        proto = odfv.to_proto()
        assert proto.spec.version == "v1"
        assert proto.meta.current_version_number == 1

        odfv2 = OnDemandFeatureView.from_proto(proto)
        assert odfv2.version == "v1"
        assert odfv2.current_version_number == 1


class TestParseFeatureRef:
    def test_bare_ref(self):
        fv, version, feat = _parse_feature_ref("driver_stats:trips")
        assert fv == "driver_stats"
        assert version is None
        assert feat == "trips"

    def test_versioned_ref(self):
        fv, version, feat = _parse_feature_ref("driver_stats@v2:trips")
        assert fv == "driver_stats"
        assert version == 2
        assert feat == "trips"

    def test_latest_ref(self):
        fv, version, feat = _parse_feature_ref("driver_stats@latest:trips")
        assert fv == "driver_stats"
        assert version is None
        assert feat == "trips"

    def test_v0_ref(self):
        fv, version, feat = _parse_feature_ref("driver_stats@v0:trips")
        assert fv == "driver_stats"
        assert version == 0
        assert feat == "trips"

    def test_uppercase_v(self):
        fv, version, feat = _parse_feature_ref("driver_stats@V3:trips")
        assert fv == "driver_stats"
        assert version == 3
        assert feat == "trips"

    def test_invalid_no_colon(self):
        with pytest.raises(ValueError, match="Invalid feature reference"):
            _parse_feature_ref("driver_stats_trips")

    def test_unrecognized_version_falls_back(self):
        """Unrecognized version format falls back to treating full fv_part as the name."""
        fv, version, feat = _parse_feature_ref("driver_stats@abc:trips")
        assert fv == "driver_stats@abc"
        assert version is None
        assert feat == "trips"

    def test_empty_version(self):
        fv, version, feat = _parse_feature_ref("driver_stats@:trips")
        assert fv == "driver_stats"
        assert version is None
        assert feat == "trips"

    def test_at_sign_in_fv_name_falls_back_gracefully(self):
        """Legacy FV name with @ falls back to treating whole pre-colon string as name."""
        fv, version, feat = _parse_feature_ref("my@weird:feature")
        assert fv == "my@weird"
        assert version is None
        assert feat == "feature"

    def test_at_sign_with_valid_version_still_parses(self):
        """A valid @v<N> suffix still parses as a version."""
        fv, version, feat = _parse_feature_ref("stats@v2:trips")
        assert fv == "stats"
        assert version == 2
        assert feat == "trips"


class TestEnsureValidRejectsReservedChars:
    def test_at_sign_in_name_raises(self):
        from datetime import timedelta

        from feast.entity import Entity
        from feast.feature_view import FeatureView

        entity = Entity(name="entity_id", join_keys=["entity_id"])
        fv = FeatureView(
            name="my@weird_fv",
            entities=[entity],
            ttl=timedelta(days=1),
        )
        with pytest.raises(ValueError, match="must not contain '@'"):
            fv.ensure_valid()

    def test_colon_in_name_raises(self):
        from datetime import timedelta

        from feast.entity import Entity
        from feast.feature_view import FeatureView

        entity = Entity(name="entity_id", join_keys=["entity_id"])
        fv = FeatureView(
            name="my:weird_fv",
            entities=[entity],
            ttl=timedelta(days=1),
        )
        with pytest.raises(ValueError, match="must not contain ':'"):
            fv.ensure_valid()

    def test_valid_name_passes(self):
        from datetime import timedelta

        from feast.entity import Entity
        from feast.feature_view import FeatureView

        entity = Entity(name="entity_id", join_keys=["entity_id"])
        fv = FeatureView(
            name="driver_stats",
            entities=[entity],
            ttl=timedelta(days=1),
        )
        fv.ensure_valid()  # Should not raise


class TestStripVersionFromRef:
    def test_bare_ref(self):
        assert _strip_version_from_ref("driver_stats:trips") == "driver_stats:trips"

    def test_versioned_ref(self):
        assert _strip_version_from_ref("driver_stats@v2:trips") == "driver_stats:trips"

    def test_latest_ref(self):
        assert (
            _strip_version_from_ref("driver_stats@latest:trips") == "driver_stats:trips"
        )


class TestTableId:
    def test_no_version(self):
        from datetime import timedelta

        from feast.entity import Entity
        from feast.feature_view import FeatureView
        from feast.infra.online_stores.sqlite import _table_id

        entity = Entity(name="entity_id", join_keys=["entity_id"])
        fv = FeatureView(
            name="test_fv",
            entities=[entity],
            ttl=timedelta(days=1),
        )
        assert _table_id("my_project", fv) == "my_project_test_fv"

    def test_v0_no_suffix(self):
        from datetime import timedelta

        from feast.entity import Entity
        from feast.feature_view import FeatureView
        from feast.infra.online_stores.sqlite import _table_id

        entity = Entity(name="entity_id", join_keys=["entity_id"])
        fv = FeatureView(
            name="test_fv",
            entities=[entity],
            ttl=timedelta(days=1),
        )
        fv.current_version_number = 0
        assert _table_id("my_project", fv) == "my_project_test_fv"

    def test_v1_with_suffix(self):
        from datetime import timedelta

        from feast.entity import Entity
        from feast.feature_view import FeatureView
        from feast.infra.online_stores.sqlite import _table_id

        entity = Entity(name="entity_id", join_keys=["entity_id"])
        fv = FeatureView(
            name="test_fv",
            entities=[entity],
            ttl=timedelta(days=1),
        )
        fv.current_version_number = 1
        assert (
            _table_id("my_project", fv, enable_versioning=True)
            == "my_project_test_fv_v1"
        )

    def test_v5_with_suffix(self):
        from datetime import timedelta

        from feast.entity import Entity
        from feast.feature_view import FeatureView
        from feast.infra.online_stores.sqlite import _table_id

        entity = Entity(name="entity_id", join_keys=["entity_id"])
        fv = FeatureView(
            name="test_fv",
            entities=[entity],
            ttl=timedelta(days=1),
        )
        fv.current_version_number = 5
        assert (
            _table_id("my_project", fv, enable_versioning=True)
            == "my_project_test_fv_v5"
        )


class TestValidateFeatureRefsVersioned:
    def test_versioned_refs_no_collision_with_full_names(self):
        from feast.utils import _validate_feature_refs

        # Different versions of the same feature should not collide with full names
        refs = ["driver_stats@v1:trips", "driver_stats@v2:trips"]
        _validate_feature_refs(refs, full_feature_names=True)  # Should not raise

    def test_versioned_refs_collision_without_full_names(self):
        from feast.errors import FeatureNameCollisionError
        from feast.utils import _validate_feature_refs

        # Same feature name from different versions collides without full names
        refs = ["driver_stats@v1:trips", "driver_stats@v2:trips"]
        with pytest.raises(FeatureNameCollisionError):
            _validate_feature_refs(refs, full_feature_names=False)


class TestCopyKeepsActiveVersion:
    """Feature services and on demand views read from copies of the stored views."""

    @staticmethod
    def _make_view(kind):
        from feast import BatchFeatureView, FeatureView, FileSource, PushSource
        from feast.field import Field
        from feast.on_demand_feature_view import OnDemandFeatureView
        from feast.stream_feature_view import StreamFeatureView
        from feast.types import Int64

        source = FileSource(name="src", path="x.parquet", timestamp_field="ts")
        schema = [Field(name="trips", dtype=Int64)]
        if kind == "batch":
            return BatchFeatureView(
                name="stats",
                source=source,
                schema=schema,
                mode="python",
                feature_transformation=_dummy_transformation(),
            )
        if kind == "stream":
            return StreamFeatureView(
                name="stats",
                source=PushSource(name="push", batch_source=source),
                schema=schema,
            )
        fv = FeatureView(name="stats", source=source, schema=schema)
        if kind == "feature_view":
            return fv
        return OnDemandFeatureView(
            name="doubled",
            sources=[fv],
            schema=[Field(name="trips_x2", dtype=Int64)],
            mode="python",
            feature_transformation=_dummy_transformation(),
        )

    @pytest.mark.parametrize("kind", ["feature_view", "batch", "stream", "on_demand"])
    def test_projection_keeps_current_version_number(self, kind):
        view = self._make_view(kind)
        view.current_version_number = 3
        assert view.with_projection(view.projection).current_version_number == 3

    def test_online_reads_use_the_active_version(self, tmp_path):
        from datetime import datetime, timezone

        import pandas as pd

        from feast import Entity, FeatureService, FeatureStore, FeatureView, FileSource
        from feast.field import Field
        from feast.infra.online_stores.sqlite import SqliteOnlineStoreConfig
        from feast.on_demand_feature_view import on_demand_feature_view
        from feast.repo_config import RegistryConfig, RepoConfig
        from feast.types import Float64, Int64
        from feast.value_type import ValueType

        store = FeatureStore(
            config=RepoConfig(
                project="test_project",
                provider="local",
                registry=RegistryConfig(
                    path=str(tmp_path / "registry.db"),
                    enable_online_feature_view_versioning=True,
                ),
                online_store=SqliteOnlineStoreConfig(path=str(tmp_path / "online.db")),
                entity_key_serialization_version=3,
            )
        )
        now = datetime.now(timezone.utc)
        path = tmp_path / "stats.parquet"
        pd.DataFrame({"driver_id": [1], "trips": [0], "ts": [now]}).to_parquet(path)
        source = FileSource(name="src", path=str(path), timestamp_field="ts")
        driver = Entity(
            name="driver", join_keys=["driver_id"], value_type=ValueType.INT64
        )
        schema = [
            Field(name="driver_id", dtype=Int64),
            Field(name="trips", dtype=Int64),
        ]

        # The second apply changes the schema, so version 1 becomes active.
        for trips, new_fields in (
            (100, []),
            (200, [Field(name="rating", dtype=Float64)]),
        ):
            fv = FeatureView(
                name="stats",
                entities=[driver],
                schema=schema + new_fields,
                source=source,
            )

            @on_demand_feature_view(
                sources=[fv[["trips"]]],
                schema=[Field(name="trips_x2", dtype=Int64)],
                mode="python",
            )
            def doubled(inputs):
                return {"trips_x2": [value * 2 for value in inputs["trips"]]}

            service = FeatureService(name="service", features=[fv[["trips"]], doubled])
            store.apply([driver, fv, doubled, service])
            row = {"driver_id": [1], "trips": [trips], "ts": [now]}
            row.update({field.name: [1.0] for field in new_fields})
            store.write_to_online_store("stats", pd.DataFrame(row))

        for features in (
            ["stats:trips", "doubled:trips_x2"],
            ["doubled:trips_x2"],
            store.get_feature_service("service"),
        ):
            response = store.get_online_features(
                features=features,
                entity_rows=[{"driver_id": 1}],
                include_feature_view_version_metadata=True,
            )
            values = response.to_dict()
            assert values["trips_x2"] == [400]
            assert values.get("trips", [200]) == [200]
            versions = {
                fv.name: fv.version
                for fv in response.proto.metadata.feature_view_metadata
            }
            assert versions["stats"] == 1


def _dummy_transformation():
    from feast.transformation.python_transformation import PythonTransformation

    def identity(features_df):
        return features_df

    return PythonTransformation(
        udf=identity,
        udf_string="def identity(features_df):\n    return features_df\n",
    )
