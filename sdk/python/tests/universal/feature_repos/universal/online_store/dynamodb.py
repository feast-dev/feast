import time
from typing import Dict

import requests
from testcontainers.core.container import DockerContainer
from testcontainers.core.waiting_utils import wait_for_logs

from tests.universal.feature_repos.universal.online_store_creator import (
    OnlineStoreCreator,
)


def wait_until_dynamodb_responds(port: int, timeout_secs: int = 30) -> None:
    """Wait for an HTTP reply; the startup log line appears before the server is ready."""
    deadline = time.time() + timeout_secs
    while True:
        try:
            # Any status will do: an unsigned request is answered with a 400.
            requests.get(f"http://localhost:{port}/", timeout=2)
            return
        except requests.exceptions.RequestException:
            if time.time() > deadline:
                raise
            time.sleep(0.2)


class DynamoDBOnlineStoreCreator(OnlineStoreCreator):
    reusable = True

    def __init__(self, project_name: str, **kwargs):
        super().__init__(project_name)
        self.container = DockerContainer(
            "amazon/dynamodb-local:latest"
        ).with_exposed_ports("8000")

    def create_online_store(self) -> Dict[str, str]:
        self.container.start()
        log_string_to_wait_for = (
            "Initializing DynamoDB Local with the following configuration:"
        )
        wait_for_logs(
            container=self.container, predicate=log_string_to_wait_for, timeout=10
        )
        exposed_port = self.container.get_exposed_port("8000")
        wait_until_dynamodb_responds(exposed_port)
        return {
            "type": "dynamodb",
            "endpoint_url": f"http://localhost:{exposed_port}",
            "region": "us-west-2",
        }

    def teardown(self):
        self.container.stop()
