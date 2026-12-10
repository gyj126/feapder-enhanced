from __future__ import annotations

from collections.abc import Iterator

import pytest

from feapder.db.mysqldb import MysqlDB
from feapder.db.redisdb import RedisDB
from feapder.network.user_pool import NormalUser, NormalUserPool
from feapder.utils import tools
from feapder.utils.redis_lock import RedisLock

pytestmark = pytest.mark.integration

REDIS_KEY = "test_user_pool"
TAB_USER_POOL = f"{REDIS_KEY}:h_normal_pool"
TABLE = "test_user_pool_normal_users"


class LoopGuardError(BaseException):
    """打断源码中的无限重试循环。"""


class NormalPool(NormalUserPool):
    def __init__(self, *, login_retry_times: int = 1) -> None:
        self.logged_in: list[str] = []
        self.failed: list[str] = []
        self.login_error: Exception | None = None
        self.login_succeeds = True
        super().__init__(
            REDIS_KEY, table_userbase=TABLE, login_retry_times=login_retry_times
        )

    def login(self, user: NormalUser) -> NormalUser | None:
        self.logged_in.append(user.username)
        if len(self.logged_in) > 20:
            raise LoopGuardError
        if self.login_error:
            raise self.login_error
        if not self.login_succeeds:
            return None
        return NormalUser(
            username=user.username,
            password=user.password,
            user_id=user.user_id,
            cookies={"session": user.username},
        )

    def handle_login_failed_user(self, user: NormalUser) -> None:
        self.failed.append(user.username)


@pytest.fixture(autouse=True)
def table(
    redis_db: RedisDB, mysql_db: MysqlDB, monkeypatch: pytest.MonkeyPatch
) -> Iterator[None]:
    monkeypatch.setattr(RedisLock, "redis_cli", None)
    monkeypatch.setattr(tools, "delay_time", guarded_delay)
    mysql_db.execute(f"drop table if exists {TABLE}")
    yield
    mysql_db.execute(f"drop table if exists {TABLE}")


def guarded_delay(sleep_time: float = 60) -> None:
    raise LoopGuardError


def insert_accounts(mysql_db: MysqlDB, *usernames: str) -> dict[str, int]:
    for username in usernames:
        mysql_db.execute(
            f"insert into {TABLE} (username, password) values (%s, %s)",
            (username, f"{username}-pwd"),
        )
    rows = mysql_db.find(f"select username, id from {TABLE}")
    return dict(rows)


def account_states(mysql_db: MysqlDB) -> dict[str, tuple[int, int]]:
    rows = mysql_db.find(f"select username, login_state, lock_state from {TABLE}")
    return {username: (login, lock) for username, login, lock in rows}


def test_creates_user_table(mysql_db: MysqlDB) -> None:
    NormalPool()

    columns = [row[0] for row in mysql_db.find(f"show columns from {TABLE}")]

    assert columns == ["id", "username", "password", "login_state", "lock_state"]


def test_default_login_not_implemented() -> None:
    with pytest.raises(NotImplementedError):
        NormalUserPool(REDIS_KEY, table_userbase=TABLE).login(
            NormalUser(username="alice", password="pwd")
        )


def test_add_user_marks_logged_in(redis_db: RedisDB, mysql_db: MysqlDB) -> None:
    pool = NormalPool()
    ids = insert_accounts(mysql_db, "alice")

    pool.add_user(
        NormalUser(
            username="alice", password="pwd", user_id=ids["alice"], cookies={"a": "1"}
        )
    )

    assert redis_db.hget_count(TAB_USER_POOL) == 1
    assert account_states(mysql_db) == {"alice": (1, 0)}

    user = pool.get_user()

    assert isinstance(user, NormalUser)
    assert user.user_id == ids["alice"]
    assert user.cookies == {"a": "1"}
    assert pool.logged_in == []


def test_get_user_without_block_returns_none_when_empty() -> None:
    assert NormalPool().get_user(block=False) is None


def test_del_user_resets_login_state(redis_db: RedisDB, mysql_db: MysqlDB) -> None:
    pool = NormalPool()
    ids = insert_accounts(mysql_db, "alice")
    pool.add_user(NormalUser(username="alice", password="pwd", user_id=ids["alice"]))

    pool.del_user(ids["alice"])

    assert redis_db.hget_count(TAB_USER_POOL) == 0
    assert account_states(mysql_db) == {"alice": (0, 0)}


def test_tag_user_locked_excludes_user_from_login(mysql_db: MysqlDB) -> None:
    pool = NormalPool()
    ids = insert_accounts(mysql_db, "alice", "bob")

    pool.tag_user_locked(ids["alice"])
    pool.run()

    assert account_states(mysql_db)["alice"] == (0, 1)
    assert set(pool.logged_in) == {"bob"}


def test_run_skips_logged_in_users(mysql_db: MysqlDB) -> None:
    pool = NormalPool()
    insert_accounts(mysql_db, "alice", "bob")
    mysql_db.update(f"update {TABLE} set login_state = 1 where username = 'alice'")

    pool.run()

    assert set(pool.logged_in) == {"bob"}


def test_run_login_failed_user_is_handled(redis_db: RedisDB, mysql_db: MysqlDB) -> None:
    pool = NormalPool()
    pool.login_succeeds = False
    insert_accounts(mysql_db, "alice")

    pool.run()

    assert pool.logged_in == ["alice"]
    assert pool.failed == ["alice"]
    assert redis_db.hget_count(TAB_USER_POOL) == 0


def test_run_retries_login_exception(redis_db: RedisDB, mysql_db: MysqlDB) -> None:
    pool = NormalPool(login_retry_times=2)
    pool.login_error = RuntimeError("captcha")
    insert_accounts(mysql_db, "alice")

    pool.run()

    assert pool.logged_in == ["alice"] * 3
    assert pool.failed == ["alice"]
    assert redis_db.hget_count(TAB_USER_POOL) == 0


def test_run_logs_in_accounts(redis_db: RedisDB, mysql_db: MysqlDB) -> None:
    pool = NormalPool()
    insert_accounts(mysql_db, "alice", "bob")

    pool.run()

    assert sorted(pool.logged_in) == ["alice", "bob"]
    assert pool.failed == []
    assert redis_db.hget_count(TAB_USER_POOL) == 2
    assert account_states(mysql_db) == {"alice": (1, 0), "bob": (1, 0)}


def test_get_user_logs_in_when_empty(mysql_db: MysqlDB) -> None:
    pool = NormalPool()
    ids = insert_accounts(mysql_db, "alice")

    user = pool.get_user()

    assert user is not None
    assert user.user_id == ids["alice"]
    assert user.cookies == {"session": "alice"}
