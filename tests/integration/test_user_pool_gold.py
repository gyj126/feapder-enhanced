from __future__ import annotations

import time
from types import SimpleNamespace

import pytest

from feapder.db.redisdb import RedisDB
from feapder.network.user_pool import GoldUser, GoldUserPool, gold_user_pool
from feapder.utils.redis_lock import RedisLock

pytestmark = pytest.mark.integration

REDIS_KEY = "test_user_pool"
TAB_USER_POOL = f"{REDIS_KEY}:h_gold_pool"


class LoopGuardError(BaseException):
    """打断源码中的无限重试循环。"""


class GoldPool(GoldUserPool):
    def __init__(self, users: list[GoldUser], *, max_runs: int = 3) -> None:
        self.logged_in: list[str] = []
        self.run_calls = 0
        self.max_runs = max_runs
        self.login_error: Exception | None = None
        self.login_cookies = True
        super().__init__(REDIS_KEY, users=users)

    @property
    def login_calls(self) -> int:
        return len(self.logged_in)

    def login(self, user: GoldUser) -> GoldUser:
        self.logged_in.append(user.username)
        if self.login_error:
            raise self.login_error
        if self.login_cookies:
            user.cookies = {"session": f"{user.username}-{self.login_calls}"}
        return user

    def run(self, username: str | None = None) -> None:
        self.run_calls += 1
        if self.run_calls > self.max_runs:
            raise LoopGuardError
        super().run(username)


def guarded_sleep(seconds: float) -> None:
    raise LoopGuardError


@pytest.fixture(autouse=True)
def isolate(redis_db: RedisDB, monkeypatch: pytest.MonkeyPatch) -> list[str]:
    sent: list[str] = []
    monkeypatch.setattr(RedisLock, "redis_cli", None)
    monkeypatch.setattr(GoldUser, "redisdb", None)
    monkeypatch.setattr(GoldUser, "redis_key", None)
    monkeypatch.setattr(gold_user_pool.metrics, "init", lambda **kwargs: None)
    monkeypatch.setattr(
        gold_user_pool, "send_msg", lambda msg, **kwargs: sent.append(msg)
    )
    monkeypatch.setattr(
        gold_user_pool, "time", SimpleNamespace(time=time.time, sleep=guarded_sleep)
    )
    return sent


def make_user(username: str = "alice", **kwargs: object) -> GoldUser:
    params: dict = {
        "username": username,
        "password": "pwd",
        "max_use_times": 10,
        "work_time": (0, 24),
        "login_interval": 0,
        "exclusive_time": 60,
    }
    params.update(kwargs)
    return GoldUser(**params)


def test_requires_users() -> None:
    with pytest.raises(ValueError, match="not users"):
        GoldPool([])


def test_init_binds_users_to_redis(redis_db: RedisDB) -> None:
    user = make_user()

    pool = GoldPool([user])

    assert pool.users == [user]
    assert GoldUser.redis_key == TAB_USER_POOL
    assert GoldUser.redisdb is pool._redisdb
    assert pool.get_user_by_id("alice") is None
    assert redis_db.hget_count(TAB_USER_POOL) == 0


def test_get_user_logs_in_and_records_usage() -> None:
    pool = GoldPool([make_user()])

    user = pool.get_user()

    assert user is not None
    assert user.cookies == {"session": "alice-1"}
    assert pool.login_calls == 1
    cached = pool.get_user_by_id("alice")
    assert cached is not None
    assert cached._use_times == 1
    assert cached.get_login_time() > 0


def test_get_user_exclusive_for_spider() -> None:
    pool = GoldPool([make_user()])

    first = pool.get_user(used_for_spider_name="spider_a")
    assert first is not None
    assert first.get_used_for_spider_name() == "spider_a"

    again = pool.get_user(used_for_spider_name="spider_a")
    assert again is not None

    with pytest.raises(LoopGuardError):
        pool.get_user(used_for_spider_name="spider_b")

    cached = pool.get_user_by_id("alice")
    assert cached is not None
    cached._last_use_time = time.time() - 61
    cached.sycn_to_redis()

    taken = pool.get_user(used_for_spider_name="spider_b")
    assert taken is not None
    assert taken.get_used_for_spider_name() == "spider_b"


def test_get_user_without_block_returns_none_when_empty() -> None:
    pool = GoldPool([make_user()])

    assert pool.get_user(block=False) is None
    assert pool.login_calls == 0


def test_get_user_off_work_without_block_returns_none() -> None:
    pool = GoldPool([make_user(work_time=(0, 0))])
    pool.run()

    assert pool.get_user(block=False) is None


def test_get_user_off_work_with_block_waits() -> None:
    pool = GoldPool([make_user(work_time=(0, 0))])
    pool.run()

    with pytest.raises(LoopGuardError):
        pool.get_user()


def test_del_user_forces_relogin() -> None:
    pool = GoldPool([make_user()])
    pool.get_user()

    pool.del_user("alice")

    cached = pool.get_user_by_id("alice")
    assert cached is not None
    assert cached.cookies is None

    user = pool.get_user()
    assert user is not None
    assert user.cookies == {"session": "alice-2"}
    assert pool.login_calls == 2


def test_delay_use_blocks_until_delay_passed() -> None:
    pool = GoldPool([make_user()])
    pool.get_user()

    pool.delay_use("alice", 100)

    cached = pool.get_user_by_id("alice")
    assert cached is not None
    assert cached._delay_use == 100
    with pytest.raises(LoopGuardError):
        pool.get_user()
    assert pool.get_user(not_limit_use_interval=True) is not None


def test_new_pool_syncs_login_state_and_base_info() -> None:
    GoldPool([make_user()]).get_user()

    pool = GoldPool([make_user(max_use_times=20)])

    assert pool.users[0].cookies == {"session": "alice-1"}
    assert pool.users[0].max_use_times == 20
    cached = pool.get_user_by_id("alice")
    assert cached is not None
    assert cached.max_use_times == 20


def test_run_logs_in_all_users(isolate: list[str]) -> None:
    pool = GoldPool([make_user("alice"), make_user("bob")])

    pool.run()

    assert pool.logged_in == ["alice", "bob"]
    assert isolate == []
    assert {user.username: user.cookies for user in pool.users} == {
        "alice": {"session": "alice-1"},
        "bob": {"session": "bob-2"},
    }
    for username in ("alice", "bob"):
        cached = pool.get_user_by_id(username)
        assert cached is not None
        assert cached.cookies is not None


def test_run_skips_user_within_login_interval() -> None:
    pool = GoldPool([make_user(login_interval=3600, _login_time=time.time())])

    pool.run()

    assert pool.logged_in == []


def test_run_only_logs_in_given_username() -> None:
    pool = GoldPool([make_user("alice"), make_user("bob")])
    pool.login_cookies = False

    pool.run(username="bob")

    assert pool.logged_in == ["bob"]


def test_run_login_without_cookies_is_not_saved(redis_db: RedisDB) -> None:
    pool = GoldPool([make_user()])
    pool.login_cookies = False

    pool.run()

    assert pool.logged_in == ["alice"]
    assert redis_db.hget_count(TAB_USER_POOL) == 0


def test_run_login_exception_sends_warning(isolate: list[str]) -> None:
    pool = GoldPool([make_user()])
    pool.login_error = RuntimeError("captcha")

    pool.run()

    assert pool.logged_in == ["alice"]
    assert len(isolate) == 1
    assert "alice" in isolate[0]
    assert "captcha" in isolate[0]
