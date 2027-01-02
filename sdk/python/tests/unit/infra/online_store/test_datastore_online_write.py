from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional, Tuple
from unittest.mock import MagicMock, patch

from google.cloud.datastore import Key

from feast.infra.online_stores.datastore import (
    DatastoreOnlineStore,
    DatastoreOnlineStoreConfig,
)
from feast.protos.feast.types.EntityKey_pb2 import EntityKey as EntityKeyProto
from feast.protos.feast.types.Value_pb2 import Value as ValueProto
from feast.repo_config import RepoConfig


def test_online_write_batch_writes_only_the_latest_row_of_each_entity() -> None:
    config = RepoConfig(
        registry="registry.db",
        project="test",
        provider="local",
        entity_key_serialization_version=3,
        # The rows of driver 1 do not fit in one minibatch.
        online_store=DatastoreOnlineStoreConfig(write_batch_size=2),
    )
    client = MagicMock()
    client.key.side_effect = lambda *path: Key(*path, project="test")
    table = MagicMock()
    table.name = "driver_stats"
    noon = datetime(2026, 1, 1, 12, tzinfo=timezone.utc)
    data: List[
        Tuple[EntityKeyProto, Dict[str, ValueProto], datetime, Optional[datetime]]
    ] = [
        (
            EntityKeyProto(
                join_keys=["driver_id"], entity_values=[ValueProto(int64_val=driver)]
            ),
            {"trips": ValueProto(int64_val=trips)},
            noon - timedelta(hours=hours_ago),
            None,
        )
        for driver, hours_ago, trips in [
            (1, 1, 11),
            (1, 0, 12),
            (2, 3, 20),
            # The same event time as above, so the later row replaces it.
            (1, 0, 13),
            (1, 2, 10),
        ]
    ]
    progress: List[int] = []

    store = DatastoreOnlineStore()
    with patch.object(store, "_get_client", return_value=client):
        store.online_write_batch(config, table, data, progress.append)

    written = [
        (row["event_ts"], ValueProto.FromString(row["values"]["trips"]).int64_val)
        for call in client.put_multi.call_args_list
        for row in call.args[0]
    ]
    assert sorted(written) == [(noon - timedelta(hours=3), 20), (noon, 13)]
    assert sum(progress) == len(data)
