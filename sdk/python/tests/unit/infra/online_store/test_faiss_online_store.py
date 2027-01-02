"""Unit tests for the FAISS online store against a real faiss index."""

import json
import subprocess
import sys
from datetime import datetime, timedelta, timezone

import pytest

from feast import Entity, FeatureView, RepoConfig
from feast.field import Field
from feast.protos.feast.types.EntityKey_pb2 import EntityKey as EntityKeyProto
from feast.protos.feast.types.Value_pb2 import Value as ValueProto
from feast.types import Float32, Int64
from feast.value_type import ValueType

pytest.importorskip("faiss")

FAISS_TYPE = "feast.infra.online_stores.faiss_online_store.FaissOnlineStore"


def _config(tmp_path):
    # The online_store block from docs/reference/online-stores/faiss.md.
    return RepoConfig(
        project="test_project",
        registry=str(tmp_path / "registry.db"),
        provider="local",
        online_store={
            "type": FAISS_TYPE,
            "dimension": 3,
            "index_path": str(tmp_path / "faiss_index"),
            "index_type": "IVFFlat",
            "nlist": 4,
        },
        entity_key_serialization_version=3,
    )


def _feature_view(dtypes=None):
    dtypes = dtypes or {"x": Float32, "y": Float32, "n": Int64}
    entity = Entity(
        name="driver_id", join_keys=["driver_id"], value_type=ValueType.INT64
    )
    return FeatureView(
        name="embeddings",
        entities=[entity],
        ttl=timedelta(days=1),
        schema=[Field(name=name, dtype=dtype) for name, dtype in dtypes.items()],
    )


def _entity_key(driver_id):
    return EntityKeyProto(
        join_keys=["driver_id"], entity_values=[ValueProto(int64_val=driver_id)]
    )


def _row(driver_id, x, y):
    values = {
        "x": ValueProto(float_val=x),
        "y": ValueProto(float_val=y),
        "n": ValueProto(int64_val=driver_id * 10),
    }
    return (_entity_key(driver_id), values, datetime.now(timezone.utc), None)


def test_config_accepts_documented_type(tmp_path):
    from feast.infra.online_stores.faiss_online_store import FaissOnlineStoreConfig

    online_store = _config(tmp_path).online_store
    assert isinstance(online_store, FaissOnlineStoreConfig)
    assert online_store.type == FAISS_TYPE


def _round_trip(tmp_path):
    from feast.infra.online_stores.faiss_online_store import FaissOnlineStore

    config = _config(tmp_path)
    fv = _feature_view()
    store = FaissOnlineStore()
    store.update(config, [], [fv], [], [], partial=False)

    store.online_write_batch(
        config, fv, [_row(1, 0.5, 2.5), _row(2, 1.5, 3.5), _row(3, 4.5, 5.5)], None
    )
    # Overwrite one key so the next ids are assigned after a remove.
    store.online_write_batch(config, fv, [_row(1, 9.5, 8.5)], None)
    store.online_write_batch(config, fv, [_row(4, 6.5, 7.5)], None)

    return _read(store, config, fv, [1, 2, 3, 4, 5])


def _partial_update(tmp_path):
    from feast.infra.online_stores.faiss_online_store import FaissOnlineStore

    config = _config(tmp_path)
    fv = _feature_view()
    store = FaissOnlineStore()
    store.update(config, [], [fv], [], [], partial=True)
    store.online_write_batch(config, fv, [_row(1, 0.5, 2.5)], None)

    # FeatureStore.apply() runs a partial update by default.
    store.update(config, [], [fv], [], [], partial=True)
    unchanged = _read(store, config, fv, [1])

    fv = _feature_view({"x": Float32, "n": Int64})
    store.update(config, [], [fv], [], [], partial=True)
    after_change = _read(store, config, fv, [1])
    store.online_write_batch(config, fv, [_row(1, 0.5, 2.5)], None)

    return [unchanged, after_change, _read(store, config, fv, [1])]


def _read(store, config, fv, driver_ids):
    results = store.online_read(config, fv, [_entity_key(i) for i in driver_ids])
    return [
        None
        if values is None
        else [values[name].double_val for name in ("x", "y", "n") if name in values]
        for _, values in results
    ]


# Another test in this process may have loaded torch. On macOS the torch and
# faiss-cpu wheels each ship their own libomp, and faiss train() then aborts with
# "OMP: Error #15". So the scenarios run in a fresh process that keeps torch out.
_CHILD = """
import importlib.util
import json
import sys
from pathlib import Path

sys.modules["torch"] = None
spec = importlib.util.spec_from_file_location("faiss_round_trip", sys.argv[1])
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
tmp_path = Path(sys.argv[2])
scenario = getattr(module, sys.argv[3])
(tmp_path / "read.json").write_text(json.dumps(scenario(tmp_path)))
"""


def _run_in_child(scenario, tmp_path):
    result = subprocess.run(
        [sys.executable, "-c", _CHILD, __file__, str(tmp_path), scenario.__name__],
        capture_output=True,
        text=True,
        timeout=300,
    )
    assert result.returncode == 0, result.stderr

    return json.loads((tmp_path / "read.json").read_text())


def test_online_read_returns_written_values(tmp_path):
    assert _run_in_child(_round_trip, tmp_path) == [
        [9.5, 8.5, 10.0],
        [1.5, 3.5, 20.0],
        [4.5, 5.5, 30.0],
        [6.5, 7.5, 40.0],
        None,
    ]


def test_partial_update_keeps_rows_until_features_change(tmp_path):
    unchanged, after_change, rewritten = _run_in_child(_partial_update, tmp_path)

    assert unchanged == [[0.5, 2.5, 10.0]]
    # The stored vectors have the old features, so they are dropped.
    assert after_change == [None]
    assert rewritten == [[0.5, 10.0]]
