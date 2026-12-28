from __future__ import annotations

import base64
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from feast.infra.key_encoding_utils import serialize_entity_key
from feast.protos.feast.types.EntityKey_pb2 import EntityKey
from feast.protos.feast.types.Value_pb2 import Value

pytest.importorskip("couchbase")

from couchbase.exceptions import DocumentNotFoundException  # noqa: E402

from feast.infra.online_stores.couchbase_online_store.couchbase import (  # noqa: E402
    CouchbaseOnlineStore,
)


@pytest.mark.filterwarnings("ignore::RuntimeWarning")
@pytest.mark.parametrize("requested", [None, ["a", "b"], ["b", "a"], ["b"], []])
def test_read_partial_document(
    monkeypatch: pytest.MonkeyPatch, requested: list[str] | None
) -> None:
    store = CouchbaseOnlineStore()
    config = MagicMock(project="demo", entity_key_serialization_version=3)
    table = MagicMock(features=[SimpleNamespace(name=x) for x in ("a", "b")])
    table.name = "stats"
    key = EntityKey(join_keys=["id"], entity_values=[Value(int64_val=7)])
    missing = EntityKey(join_keys=["id"], entity_values=[Value(int64_val=8)])
    stored_id = f"demo:stats:{serialize_entity_key(key, 3).hex()}:a"
    ts = datetime(2026, 1, 1)
    value = Value(int64_val=42)

    def get(doc_id: str) -> SimpleNamespace:
        if doc_id != stored_id:
            raise DocumentNotFoundException()
        content = {
            "metadata": {"event_ts": ts.isoformat()},
            "value": base64.b64encode(value.SerializeToString()).decode(),
        }
        return SimpleNamespace(content_as={dict: content})

    collection = MagicMock()
    collection.get.side_effect = get
    monkeypatch.setattr(store, "_get_conn", lambda *_: collection)
    expected = (
        (ts, {"a": value}) if requested is None or "a" in requested else (None, None)
    )
    rows = store.online_read(config, table, [key, missing, key], requested)
    assert rows == [expected, (None, None), expected]
