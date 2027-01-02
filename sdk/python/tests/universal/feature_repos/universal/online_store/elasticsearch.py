from typing import Any, Dict

from testcontainers.elasticsearch import ElasticSearchContainer

from tests.universal.feature_repos.universal.online_store_creator import (
    OnlineStoreCreator,
)


class ElasticSearchOnlineStoreCreator(OnlineStoreCreator):
    reusable = True

    def __init__(self, project_name: str, **kwargs):
        super().__init__(project_name)
        self.container = ElasticSearchContainer(
            "elasticsearch:9.6.0",
        ).with_exposed_ports(9200)

    def create_online_store(self) -> Dict[str, Any]:
        self.container.start()
        return {
            "host": "localhost",
            "type": "elasticsearch",
            "port": self.container.get_exposed_port(9200),
            "similarity": "cosine",
        }

    def reset(self) -> None:
        # Indices are named after the feature view alone, not the project.
        from elasticsearch import Elasticsearch

        port = self.container.get_exposed_port(9200)
        with Elasticsearch(f"http://localhost:{port}") as client:
            for index in client.indices.get(index="*"):
                client.indices.delete(index=index)

    def teardown(self):
        self.container.stop()
