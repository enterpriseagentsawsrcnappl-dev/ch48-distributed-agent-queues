import pytest
from fastapi.testclient import TestClient

from app import main
from app.agent import WorkerAgent
from app.llm import OfflineModel
from app.seed import seed
from app.store import MemoryStore
from app.tools import Clock, TaskQueue


@pytest.fixture
def store():
    s = MemoryStore()
    seed(s)
    return s


@pytest.fixture
def clock():
    return Clock(0.0)


@pytest.fixture
def queue(store, clock):
    return TaskQueue(store, clock, max_retries=5, base_s=2.0, cap_s=300.0, lease_s=60.0)


@pytest.fixture
def worker(queue, store, clock):
    return WorkerAgent(queue, store, OfflineModel(), clock)


@pytest.fixture
def client():
    with TestClient(main.app) as c:
        yield c
