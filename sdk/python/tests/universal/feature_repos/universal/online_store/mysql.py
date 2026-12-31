from typing import Dict

from testcontainers.mysql import MySqlContainer

from tests.universal.feature_repos.universal.online_store_creator import (
    OnlineStoreCreator,
)


class MySQLOnlineStoreCreator(OnlineStoreCreator):
    reusable = True

    def __init__(self, project_name: str, **kwargs):
        super().__init__(project_name)
        self.container = MySqlContainer(
            "mysql:latest",
            platform="linux/amd64",
            dialect="pymysql",
            username="root",
            root_password="test",
            password="test",
            dbname="test",
        ).with_exposed_ports(3306)

    def create_online_store(self) -> Dict[str, str]:
        self.container.start()
        exposed_port = self.container.get_exposed_port(3306)
        return {
            "type": "mysql",
            "user": "root",
            "password": "test",
            "database": "test",
            "port": exposed_port,
        }

    def teardown(self):
        self.container.stop()


class BatchWriteMySQLOnlineStoreCreator(OnlineStoreCreator):
    reusable = True

    def __init__(self, project_name: str, **kwargs):
        super().__init__(project_name)
        self.container = MySqlContainer(
            "mysql:latest",
            platform="linux/amd64",
            dialect="pymysql",
            username="root",
            root_password="test",
            password="test",
            dbname="test",
        ).with_exposed_ports(3306)

    def create_online_store(self) -> Dict[str, str]:
        self.container.start()
        exposed_port = self.container.get_exposed_port(3306)
        return {
            "type": "mysql",
            "user": "root",
            "password": "test",
            "database": "test",
            "port": exposed_port,
            "batch_write": "True",
            "batch_size": "1000",
        }

    def teardown(self):
        self.container.stop()
