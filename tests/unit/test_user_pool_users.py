from __future__ import annotations

import time
from datetime import datetime, tzinfo

import pytest

from feapder.network.user_pool import GoldUser, GuestUser, NormalUser, base_user_pool
from feapder.network.user_pool.base_user_pool import UserPoolInterface
from feapder.utils.tools import get_md5, timestamp_to_date


class FakeRedis:
    def __init__(self) -> None:
        self.hset_calls: list[tuple[str, str, dict]] = []

    def hset(self, table: str, key: str, value: dict) -> int:
        self.hset_calls.append((table, key, value))
        return 1


@pytest.fixture
def fake_redis(monkeypatch: pytest.MonkeyPatch) -> FakeRedis:
    redis = FakeRedis()
    monkeypatch.setattr(GoldUser, "redisdb", redis)
    monkeypatch.setattr(GoldUser, "redis_key", "spider:h_gold_pool")
    return redis


def fixed_hour(monkeypatch: pytest.MonkeyPatch, hour: int) -> None:
    class FixedDatetime(datetime):
        @classmethod
        def now(cls, tz: tzinfo | None = None) -> FixedDatetime:
            return cls(2026, 1, 1, hour, tzinfo=tz)

    monkeypatch.setattr(base_user_pool, "datetime", FixedDatetime)


def make_gold_user(**kwargs: object) -> GoldUser:
    params: dict = {"username": "alice", "password": "pwd", "max_use_times": 10}
    params.update(kwargs)
    return GoldUser(**params)


def test_guest_user_id_is_md5_of_identity() -> None:
    user = GuestUser(user_agent="ua", proxies={"http": "p"}, cookies={"a": "1"})

    assert user.user_id == get_md5("ua", {"http": "p"}, {"a": "1"})


def test_guest_user_keeps_explicit_id_and_extra_fields() -> None:
    user = GuestUser(user_agent="ua", user_id="u1", token="xxx")

    assert user.user_id == "u1"
    assert user.token == "xxx"


def test_guest_user_to_dict_skips_none() -> None:
    user = GuestUser(user_agent="ua", cookies={"a": "1"})

    assert user.to_dict() == {
        "user_agent": "ua",
        "cookies": {"a": "1"},
        "user_id": user.user_id,
    }


def test_guest_user_str_contains_class_name_and_json() -> None:
    user = GuestUser(user_agent="ua", user_id="u1")

    assert str(user).startswith("<GuestUser>: {")
    assert '"user_id": "u1"' in str(user)
    assert repr(user) == str(user)


@pytest.mark.parametrize(
    ("user_cls", "login"),
    [
        (GuestUser, {}),
        (NormalUser, {"username": "xxx", "password": "xxx"}),
        (GoldUser, {"username": "xxx", "password": "xxx", "max_use_times": 10}),
    ],
)
def test_user_log_output_excludes_credentials(
    user_cls: type[GuestUser], login: dict
) -> None:
    fields = {"cookies": {"session": "xxx"}, "custom_token": "xxx", **login}
    user = user_cls(**fields)

    assert "xxx" not in str(user)
    assert "xxx" not in repr(user)
    assert user.to_dict().items() >= fields.items()


def test_guest_user_round_trip_via_to_dict() -> None:
    user = GuestUser(user_agent="ua", cookies={"a": "1"})

    assert GuestUser(**user.to_dict()).to_dict() == user.to_dict()


def test_guest_user_from_dict_builds_instance() -> None:
    user = GuestUser.from_dict({"user_agent": "ua", "user_id": "u1"})

    assert isinstance(user, GuestUser)
    assert user.user_id == "u1"


def test_from_dict_builds_subclass_instance_without_touching_caller() -> None:
    original = make_gold_user()

    restored = GoldUser.from_dict(original.to_dict())
    rebuilt = original.from_dict({**original.to_dict(), "user_id": "bob"})

    assert type(restored) is GoldUser
    assert restored.to_dict() == original.to_dict()
    assert rebuilt.user_id == "bob"
    assert original.user_id == "alice"


@pytest.mark.parametrize(
    ("kwargs", "expected_user_id"),
    [
        ({}, "alice"),
        ({"user_id": 7}, 7),
    ],
)
def test_normal_user_id(kwargs: dict, expected_user_id: object) -> None:
    user = NormalUser(username="alice", password="pwd", **kwargs)

    assert user.user_id == expected_user_id
    assert user.to_dict()["username"] == "alice"
    assert user.to_dict()["password"] == "pwd"


@pytest.mark.parametrize(
    ("kwargs", "expected"),
    [
        ({}, 0),
        ({"use_interval": 3}, 15),
        ({"use_interval": (5, 10)}, 50),
        ({"use_interval": 3, "exclusive_time": 7}, 7),
    ],
)
def test_gold_user_exclusive_time(kwargs: dict, expected: int) -> None:
    assert make_gold_user(**kwargs).exclusive_time == expected


def test_gold_user_defaults() -> None:
    user = make_gold_user()

    assert user.user_id == "alice"
    assert user.work_time == (7, 23)
    assert user.login_interval == 1800
    assert user.get_login_time() == 0
    assert user.get_last_use_time() == 0
    assert user.get_used_for_spider_name() is None


def test_gold_user_restores_private_state_from_dict() -> None:
    user = make_gold_user(
        _delay_use=5,
        _login_time=100,
        _use_times=2,
        _last_use_time=200,
        _used_for_spider_name="spider",
        _reset_use_times_date="2026-01-01",
    )

    restored = GoldUser(**user.to_dict())

    assert restored.to_dict() == user.to_dict()
    assert restored.get_login_time() == 100
    assert restored.get_last_use_time() == 200
    assert restored.get_used_for_spider_name() == "spider"


def test_gold_user_equality_by_username() -> None:
    assert make_gold_user(password="a") == make_gold_user(password="b")
    assert make_gold_user(username="bob") != make_gold_user()


def test_gold_user_update_copies_other_fields() -> None:
    user = make_gold_user()

    user.update(make_gold_user(cookies={"a": "1"}, max_use_times=20))

    assert user.cookies == {"a": "1"}
    assert user.max_use_times == 20


@pytest.mark.parametrize(
    ("hour", "expected"),
    [
        (6, False),
        (7, True),
        (22, True),
        (23, False),
    ],
)
def test_gold_user_is_at_work_time(
    monkeypatch: pytest.MonkeyPatch, hour: int, expected: bool
) -> None:
    fixed_hour(monkeypatch, hour)

    assert make_gold_user().is_at_work_time() is expected


def test_gold_user_is_time_to_login(fake_redis: FakeRedis) -> None:
    user = make_gold_user(login_interval=60)
    assert user.is_time_to_login()

    user.set_login_time()

    assert not user.is_time_to_login()
    assert fake_redis.hset_calls[-1][0] == "spider:h_gold_pool"
    assert fake_redis.hset_calls[-1][1] == "alice"
    assert fake_redis.hset_calls[-1][2]["_login_time"] == user.get_login_time()


def test_gold_user_set_login_time_explicit(fake_redis: FakeRedis) -> None:
    user = make_gold_user()

    user.set_login_time(1000)

    assert user.get_login_time() == 1000
    assert user.next_login_time() == timestamp_to_date(1000 + 1800)


def test_gold_user_set_cookies_syncs(fake_redis: FakeRedis) -> None:
    user = make_gold_user()

    user.set_cookies({"a": "1"})

    assert fake_redis.hset_calls[-1][2]["cookies"] == {"a": "1"}


def test_gold_user_set_used_for_spider_name(fake_redis: FakeRedis) -> None:
    user = make_gold_user()
    before = time.time()

    user.set_used_for_spider_name("spider_a")

    assert user.get_used_for_spider_name() == "spider_a"
    assert user._use_times == 1
    assert user.get_last_use_time() >= before
    assert fake_redis.hset_calls[-1][2]["_used_for_spider_name"] == "spider_a"


def test_gold_user_delay_use(fake_redis: FakeRedis) -> None:
    user = make_gold_user(_last_use_time=time.time())

    user.set_delay_use(100)

    assert fake_redis.hset_calls[-1][2]["_delay_use"] == 100
    assert not user.is_time_to_use()
    assert user._delay_use == 100

    user._last_use_time = time.time() - 101

    assert user.is_time_to_use()
    assert user._delay_use == 0


@pytest.mark.parametrize(
    ("use_interval", "last_use_offset", "expected"),
    [
        (0, 1, True),
        (100, 1, False),
        ((0, 0), 1, True),
        ((100, 100), 1, False),
    ],
)
def test_gold_user_is_time_to_use_by_interval(
    use_interval: int | tuple[int, int], last_use_offset: int, expected: bool
) -> None:
    user = make_gold_user(
        use_interval=use_interval, _last_use_time=time.time() - last_use_offset
    )

    assert user.is_time_to_use() is expected


def test_gold_user_use_times_resets_on_new_day(fake_redis: FakeRedis) -> None:
    user = make_gold_user(_use_times=5, _reset_use_times_date="2000-01-01")

    assert user.use_times == 0
    assert user._reset_use_times_date == datetime.now().strftime("%Y-%m-%d")
    assert fake_redis.hset_calls[-1][2]["_use_times"] == 0


@pytest.mark.parametrize(
    ("use_times", "expected"),
    [
        (1, False),
        (2, True),
    ],
)
def test_gold_user_is_overwork(use_times: int, expected: bool) -> None:
    user = make_gold_user(
        max_use_times=1,
        _use_times=use_times,
        _reset_use_times_date=datetime.now().strftime("%Y-%m-%d"),
    )

    assert user.is_overwork() is expected


def test_user_pool_interface_is_abstract() -> None:
    with pytest.raises(TypeError, match="abstract"):
        UserPoolInterface()  # ty: ignore[abstract-class-instantiation]  验证抽象类不可实例化
