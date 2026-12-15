from datetime import datetime
from unittest.mock import MagicMock

from feast import Entity, FeatureStore, FeatureView, Field, FileSource
from feast.protos.feast.types.EntityKey_pb2 import EntityKey as EntityKeyProto
from feast.protos.feast.types.Value_pb2 import Value as ValueProto
from feast.types import Int64, String
from feast.value_type import ValueType


def test_ranked_rows_keep_their_entity_keys() -> None:
    item = Entity(name="item_id", join_keys=["item_id"], value_type=ValueType.INT64)
    table = FeatureView(
        name="documents",
        entities=[item],
        schema=[Field(name="item_id", dtype=Int64), Field(name="title", dtype=String)],
        source=FileSource(path="fake.parquet", timestamp_field="event_timestamp"),
    )
    provider = MagicMock()
    provider.retrieve_online_documents_v2.return_value = [
        (
            datetime(2024, 1, 1),
            EntityKeyProto(
                join_keys=["item_id"], entity_values=[ValueProto(int64_val=item_id)]
            ),
            {
                "title": ValueProto(string_val=f"doc {item_id}"),
                "distance": ValueProto(float_val=distance),
            },
        )
        for item_id, distance in [(3, 0.9), (1, 0.8), (2, 0.7)]
    ]

    response = FeatureStore._retrieve_from_online_store_v2(
        MagicMock(),
        provider,
        table,
        requested_features=["title"],
        query=[0.1],
        top_k=3,
        distance_metric=None,
        query_string=None,
    ).to_dict()

    assert response["item_id"] == [3, 1, 2]
    assert response["title"] == ["doc 3", "doc 1", "doc 2"]
    assert response["distance"] == [
        ValueProto(float_val=d).float_val for d in (0.9, 0.8, 0.7)
    ]
