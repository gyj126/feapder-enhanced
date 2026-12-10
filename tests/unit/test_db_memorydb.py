import queue

import pytest

import feapder.setting as setting
from feapder.db.memorydb import MemoryDB


@pytest.fixture
def memory_db(monkeypatch):
    monkeypatch.setattr(setting, "TASK_MAX_CACHED_SIZE", 2)
    return MemoryDB()


def test_get_returns_items_by_priority(memory_db):
    memory_db.add((2, "b"))
    memory_db.add((1, "a"))

    assert memory_db.get() == (1, "a")
    assert memory_db.get() == (2, "b")


def test_get_on_empty_returns_none(memory_db, monkeypatch):
    def fake_get(timeout):
        assert timeout == 1
        raise queue.Empty

    monkeypatch.setattr(memory_db.priority_queue, "get", fake_get)

    assert memory_db.get() is None


def test_empty(memory_db):
    assert memory_db.empty()

    memory_db.add((1, "a"))

    assert not memory_db.empty()


def test_ignore_max_size_exceeds_maxsize(memory_db):
    for i in range(3):
        memory_db.add((i, i), ignore_max_size=True)

    assert memory_db.priority_queue.qsize() == 3
    assert memory_db.priority_queue.unfinished_tasks == 3
    assert [memory_db.get() for _ in range(3)] == [(0, 0), (1, 1), (2, 2)]
