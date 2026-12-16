import time

import pytest

from feapder.utils.redis_lock import RedisLock

pytestmark = pytest.mark.integration


@pytest.fixture
def redis_cli(redis_db, monkeypatch):
    monkeypatch.setattr(RedisLock, "redis_cli", None)
    return redis_db.get_redis_obj()


def test_lock_acquired_and_released(redis_cli):
    with RedisLock(key="job", redis_cli=redis_cli) as lock:
        assert lock.locked
        assert redis_cli.exists("redis_lock:job")

    assert not lock.locked
    assert not redis_cli.exists("redis_lock:job")


def test_second_lock_fails_without_waiting(redis_cli):
    with RedisLock(key="job", redis_cli=redis_cli) as first:
        assert first.locked
        with RedisLock(key="job", redis_cli=redis_cli) as second:
            assert not second.locked

    # 未加锁成功的实例退出时不能删除别人的锁
    assert not redis_cli.exists("redis_lock:job")


def test_second_lock_gives_up_after_wait_timeout(redis_cli):
    with RedisLock(key="job", redis_cli=redis_cli) as first:
        assert first.locked
        second = RedisLock(key="job", redis_cli=redis_cli, wait_timeout=1)
        second.acquire()
        assert not second.locked


def test_short_wait_retries_until_lock_is_available(redis_cli):
    lock = RedisLock("job", redis_cli=redis_cli, wait_timeout=0.25)
    redis_cli.set(lock.lock_key, "previous", px=60)
    with lock:
        assert lock.locked


def test_release_without_lock_keeps_key(redis_cli):
    redis_cli.set("redis_lock:job", 1)

    RedisLock(key="job", redis_cli=redis_cli).release()

    assert redis_cli.exists("redis_lock:job")


def test_expired_holder_cannot_release_successor(redis_cli):
    first = RedisLock("job", redis_cli=redis_cli)
    first.acquire()
    redis_cli.delete(first.lock_key)
    second = RedisLock("job", redis_cli=redis_cli)
    second.acquire()
    assert second.locked
    owner = redis_cli.get(first.lock_key)
    first.release()
    assert not first.locked
    assert redis_cli.get(second.lock_key) == owner
    second.release()


def test_stale_renewal_leaves_successor_ttl_untouched(redis_cli, monkeypatch):
    first = RedisLock("job", redis_cli=redis_cli, lock_timeout=1)
    first.acquire()
    redis_cli.set(first.lock_key, "successor", ex=30)
    monkeypatch.setattr(
        time, "sleep", lambda _: setattr(first, "stop_prolong_life", True)
    )
    first.prolong_life()
    assert 25000 < redis_cli.pttl(first.lock_key) <= 30000
    assert not first.locked
    assert redis_cli.get(first.lock_key) == "successor"


def test_timeout_then_context_exit_cannot_release_new_owner(redis_cli):
    lock = RedisLock("job", redis_cli=redis_cli, lock_timeout=0.1)
    with lock:
        assert lock.locked
        deadline = time.monotonic() + 2
        while lock.locked and time.monotonic() < deadline:
            time.sleep(0.01)
        assert not lock.locked
        assert redis_cli.set(lock.lock_key, "successor", nx=True, ex=30)
    assert redis_cli.get(lock.lock_key) == "successor"
