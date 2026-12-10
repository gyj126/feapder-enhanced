from __future__ import annotations

from types import TracebackType
from typing import ClassVar

import pytest

from feapder.network.user_pool import GuestUser, GuestUserPool, guest_user_pool


class FakeRedisDB:
    pass


class FakeWebDriver:
    instances: ClassVar[list[FakeWebDriver]] = []
    cookies: ClassVar[dict[str, str]] = {}

    def __init__(self, **kwargs: object) -> None:
        self.kwargs = kwargs
        self.visited: list[str] = []
        self.user_agent = "fake-ua"
        FakeWebDriver.instances.append(self)

    def __enter__(self) -> FakeWebDriver:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        return None

    def get(self, url: str) -> None:
        self.visited.append(url)


@pytest.fixture
def fake_driver(monkeypatch: pytest.MonkeyPatch) -> type[FakeWebDriver]:
    monkeypatch.setattr(guest_user_pool, "RedisDB", FakeRedisDB)
    monkeypatch.setattr(guest_user_pool, "WebDriver", FakeWebDriver)
    monkeypatch.setattr(FakeWebDriver, "instances", [])
    monkeypatch.setattr(FakeWebDriver, "cookies", {"sid": "1", "token": "2"})
    return FakeWebDriver


def test_login_requires_page_url(fake_driver: type[FakeWebDriver]) -> None:
    pool = GuestUserPool("spider")

    with pytest.raises(ValueError, match="page_url"):
        pool.login()


def test_login_returns_user_with_driver_cookies(
    fake_driver: type[FakeWebDriver],
) -> None:
    pool = GuestUserPool(
        "spider", page_url="https://localhost/", must_contained_keys=("sid",)
    )

    user = pool.login()

    assert isinstance(user, GuestUser)
    assert user.cookies == {"sid": "1", "token": "2"}
    assert user.user_agent == "fake-ua"
    assert fake_driver.instances[0].visited == ["https://localhost/"]


def test_login_returns_none_when_cookie_key_missing(
    fake_driver: type[FakeWebDriver],
) -> None:
    pool = GuestUserPool(
        "spider", page_url="https://localhost/", must_contained_keys=("missing",)
    )

    assert pool.login() is None


def test_webdriver_kwargs_defaults(fake_driver: type[FakeWebDriver]) -> None:
    pool = GuestUserPool("spider", page_url="https://localhost/", timeout=5)

    pool.login()

    assert fake_driver.instances[0].kwargs == {
        "timeout": 5,
        "load_images": False,
        "headless": True,
    }


def test_webdriver_kwargs_can_override_defaults(
    fake_driver: type[FakeWebDriver],
) -> None:
    pool = GuestUserPool("spider", page_url="https://localhost/", headless=False)

    pool.login()

    assert fake_driver.instances[0].kwargs["headless"] is False
