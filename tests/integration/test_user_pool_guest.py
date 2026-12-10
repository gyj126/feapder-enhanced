from __future__ import annotations

import pytest

from feapder.db.redisdb import RedisDB
from feapder.network.user_pool import GuestUser, GuestUserPool
from feapder.utils import tools

pytestmark = pytest.mark.integration

REDIS_KEY = "test_user_pool"
TAB_USER_POOL = f"{REDIS_KEY}:h_guest_pool"


class LoopGuardError(BaseException):
    """打断源码中的无限重试循环。"""


class GuestPool(GuestUserPool):
    def __init__(self, *, min_users: int = 1, keep_alive: bool = False) -> None:
        self.login_calls = 0
        super().__init__(REDIS_KEY, min_users=min_users, keep_alive=keep_alive)

    def login(self) -> GuestUser:
        self.login_calls += 1
        if self.login_calls > 10:
            raise LoopGuardError
        return GuestUser(user_agent="ua", cookies={"sid": str(self.login_calls)})


def guarded_delay(sleep_time: float = 60) -> None:
    raise LoopGuardError


@pytest.fixture(autouse=True)
def no_delay(redis_db: RedisDB, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(tools, "delay_time", guarded_delay)


def test_get_user_returns_added_user() -> None:
    pool = GuestPool()
    pool.add_user(GuestUser(user_agent="ua", cookies={"sid": "1"}))

    user = pool.get_user()

    assert isinstance(user, GuestUser)
    assert user.cookies == {"sid": "1"}
    assert pool.login_calls == 0


def test_get_user_without_block_returns_none_when_empty() -> None:
    assert GuestPool().get_user(block=False) is None


def test_del_user(redis_db: RedisDB) -> None:
    user = GuestUser(user_agent="ua", cookies={"sid": "1"})
    pool = GuestPool()
    pool.add_user(user)

    pool.del_user(user.user_id)

    assert redis_db.hget_count(TAB_USER_POOL) == 0
    assert pool.get_user(block=False) is None


def test_get_user_skips_user_deleted_by_others(redis_db: RedisDB) -> None:
    first = GuestUser(user_agent="ua", cookies={"sid": "1"})
    second = GuestUser(user_agent="ua", cookies={"sid": "2"})
    pool = GuestPool()
    pool.add_user(first)
    pool.add_user(second)
    pool._load_users_id()
    redis_db.hdel(TAB_USER_POOL, first.user_id)

    users = [pool.get_user(block=False), pool.get_user(block=False)]

    assert all(user is not None for user in users)
    assert {user.user_id for user in users if user} == {second.user_id}


def test_run_does_nothing_when_enough_users() -> None:
    pool = GuestPool()
    pool.add_user(GuestUser(user_agent="ua", cookies={"sid": "1"}))

    pool.run()

    assert pool.login_calls == 0


def test_get_user_produces_user_when_empty() -> None:
    pool = GuestPool()

    user = pool.get_user()

    assert user is not None
    assert user.cookies == {"sid": "1"}
    assert pool.login_calls == 1


def test_run_produces_min_users(redis_db: RedisDB) -> None:
    pool = GuestPool(min_users=3)

    pool.run()

    assert redis_db.hget_count(TAB_USER_POOL) == 3
    assert pool.login_calls == 3


def test_keep_alive_run_waits_after_reaching_min_users(redis_db: RedisDB) -> None:
    pool = GuestPool(min_users=2, keep_alive=True)

    with pytest.raises(LoopGuardError):
        pool.run()

    assert redis_db.hget_count(TAB_USER_POOL) == 2
    assert pool.login_calls == 2
