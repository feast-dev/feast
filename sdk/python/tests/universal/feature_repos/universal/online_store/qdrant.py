from typing import Any, Dict

from testcontainers.qdrant import QdrantContainer

from tests.universal.feature_repos.universal.online_store_creator import (
    OnlineStoreCreator,
)


class QdrantOnlineStoreCreator(OnlineStoreCreator):
    reusable = True

    def __init__(self, project_name: str, **kwargs):
        super().__init__(project_name)
        self.container = QdrantContainer(
            "qdrant/qdrant",
        )

    def create_online_store(self) -> Dict[str, Any]:
        self.container.start()
        return {
            "host": self.container.get_container_host_ip(),
            "type": "qdrant",
            "port": int(self.container.exposed_rest_port),
            "similarity": "cosine",
        }

    def reset(self) -> None:
        # Collections are named after the feature view alone, not the project.
        client = self.container.get_client()
        for collection in client.get_collections().collections:
            client.delete_collection(collection.name)

    def teardown(self):
        self.container.stop()
