"""Docker Compose integration checks."""

import os
import socket
from urllib.request import urlopen

import pytest
from pymongo import MongoClient


def tcp_port_is_open(host: str, port: int) -> bool:
    with socket.create_connection((host, port), timeout=3):
        return True


@pytest.mark.integration
def test_kafka_is_reachable():
    assert tcp_port_is_open(os.getenv("KAFKA_HOST", "localhost"), int(os.getenv("KAFKA_PORT", "9092")))


@pytest.mark.integration
def test_mongodb_is_reachable():
    uri = os.getenv("MONGO_URI", "mongodb://localhost:27017")
    client = MongoClient(uri, serverSelectionTimeoutMS=3000)
    assert client.admin.command("ping")["ok"] == 1.0


@pytest.mark.integration
@pytest.mark.parametrize(
    ("url", "port"),
    [
        ("http://localhost:8501/_stcore/health", 8501),
        ("http://localhost:8080", 8080),
        ("http://localhost:9870", 9870),
    ],
)
def test_http_service_is_reachable(url: str, port: int):
    assert tcp_port_is_open("localhost", port)
    with urlopen(url, timeout=5) as response:
        assert 200 <= response.status < 500
