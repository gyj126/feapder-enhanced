import pytest

import feapder.setting as setting
from feapder.db.memorydb import MemoryDB


@pytest.fixture
def memory_db(monkeypatch):
    monkeypatch.setattr(setting, "TASK_MAX_CACHED_SIZE", 2)
    return MemoryDB()


def test_get_on_real_empty_queue_returns_none(memory_db, monkeypatch):
    real_get = memory_db.priority_queue.get
    monkeypatch.setattr(
        memory_db.priority_queue, "get", lambda timeout: real_get(timeout=0.01)
    )

    assert memory_db.get() is None


def test_get_does_not_swallow_unexpected_errors(memory_db, monkeypatch):
    def fake_get(timeout):
        raise RuntimeError("broken")

    monkeypatch.setattr(memory_db.priority_queue, "get", fake_get)

    with pytest.raises(RuntimeError, match="broken"):
        memory_db.get()
