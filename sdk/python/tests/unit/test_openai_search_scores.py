from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from feast.feature_store import FeatureStore
from feast.infra.online_stores.milvus_online_store.milvus import MilvusOnlineStore
from feast.infra.online_stores.online_store import OnlineStore
from feast.infra.online_stores.qdrant_online_store.qdrant import QdrantOnlineStore
from feast.utils import _distance_to_score


def test_distance_to_score_distance_stores():
    assert _distance_to_score(0.0, "cosine") == pytest.approx(1.0)
    assert _distance_to_score(0.25, "cosine") == pytest.approx(0.75)
    assert _distance_to_score(1.5, "cosine") == pytest.approx(0.0)

    assert _distance_to_score(-0.8, "inner_product") == pytest.approx(0.8)
    assert _distance_to_score(-0.8, "ip") == pytest.approx(0.8)
    assert _distance_to_score(-0.8, "dot") == pytest.approx(0.8)

    assert _distance_to_score(0.0, "L2") == pytest.approx(1.0)
    assert _distance_to_score(1.0, None) == pytest.approx(0.5)


def test_distance_to_score_similarity_stores():
    assert _distance_to_score(1.0, "cosine", is_similarity=True) == pytest.approx(1.0)
    assert _distance_to_score(0.85, "cosine", is_similarity=True) == pytest.approx(0.85)
    assert _distance_to_score(0.0, "cosine", is_similarity=True) == pytest.approx(0.0)
    assert _distance_to_score(1.2, "cosine", is_similarity=True) == pytest.approx(1.0)
    assert _distance_to_score(-0.1, "cosine", is_similarity=True) == pytest.approx(0.0)

    assert _distance_to_score(
        0.9, "inner_product", is_similarity=True
    ) == pytest.approx(0.9)
    assert _distance_to_score(0.9, "dot", is_similarity=True) == pytest.approx(0.9)

    assert _distance_to_score(1.0, "L2", is_similarity=True) == pytest.approx(0.5)


def test_online_store_returns_similarity_score_property():
    assert OnlineStore.returns_similarity_score.fget(None) is False
    assert MilvusOnlineStore().returns_similarity_score is True
    assert QdrantOnlineStore().returns_similarity_score is True


@pytest.mark.asyncio
async def test_openai_search_similarity_store_uses_store_metric_and_does_not_invert():
    fs = object.__new__(FeatureStore)
    fs.config = SimpleNamespace(
        online_store=SimpleNamespace(metric_type="COSINE"),
        project="test_project",
    )

    mock_fv = SimpleNamespace(
        name="doc_fv",
        entity_columns=[SimpleNamespace(name="doc_id")],
        vector_similarity=True,
        embedding_config=SimpleNamespace(
            embedding_model=None,
            vector_field="embedding",
            text_field="content",
        ),
        schema=[],
    )

    mock_provider = SimpleNamespace(
        online_store=SimpleNamespace(returns_similarity_score=True)
    )
    mock_response = MagicMock()
    mock_response.to_dict.return_value = {
        "doc_id": ["doc1", "doc2"],
        "content": ["exact match", "orthogonal"],
        "distance": [0.98, 0.05],
    }

    with (
        patch.object(fs, "get_feature_view", return_value=mock_fv),
        patch.object(fs, "_get_provider", return_value=mock_provider),
        patch.object(fs, "retrieve_online_documents_v2", return_value=mock_response),
    ):
        result = await fs.openai_search(
            vector_store_id="doc_fv",
            query=[0.1, 0.2],
            distance_metric=None,
        )

    scores = [item["score"] for item in result["data"]]
    assert scores == pytest.approx([0.98, 0.05])
