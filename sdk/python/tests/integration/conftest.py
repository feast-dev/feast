import pytest
from testcontainers.minio import MinioContainer
from testcontainers.mysql import MySqlContainer
from testcontainers.postgres import PostgresContainer

from tests.utils.keycloak_fixture import start_keycloak_server  # noqa: F401


@pytest.fixture(scope="session")
def mysql_server():
    container = MySqlContainer("mysql:latest", dialect="pymysql")
    container.start()

    yield container

    container.stop()


@pytest.fixture(scope="session")
def postgres_server():
    container = PostgresContainer()
    container.start()

    yield container

    container.stop()


@pytest.fixture(scope="session")
def minio_server():
    container = MinioContainer(image="pgsty/minio:RELEASE.2026-08-04T00-00-00Z")
    container.start()

    yield container

    container.stop()
