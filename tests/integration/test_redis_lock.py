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


def test_release_without_lock_keeps_key(redis_cli):
    redis_cli.set("redis_lock:job", 1)

    RedisLock(key="job", redis_cli=redis_cli).release()

    assert redis_cli.exists("redis_lock:job")
