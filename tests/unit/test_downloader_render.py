from types import SimpleNamespace

import pytest

import feapder.setting as setting
from feapder.network.downloader import _playwright, _selenium
from feapder.network.downloader._playwright import PlaywrightDownloader
from feapder.network.downloader._selenium import SeleniumDownloader
from feapder.network.response import Response
from feapder.utils.webdriver import PlaywrightDriver, SeleniumDriver


class FakePool:
    def __init__(self, driver):
        self.driver = driver
        self.get_calls = []
        self.put_calls = []
        self.remove_calls = []
        self.close_calls = 0

    def get(self, user_agent=None, proxy=None):
        self.get_calls.append({"user_agent": user_agent, "proxy": proxy})
        return self.driver

    def put(self, driver):
        self.put_calls.append(driver)

    def remove(self, driver):
        self.remove_calls.append(driver)

    def close(self):
        self.close_calls += 1


class FakeSeleniumBrowser:
    def __init__(self, *, fail=False):
        self.fail = fail
        self.visited = []
        self.cookies = {"sid": "1"}
        self.page_source = "<html>selenium</html>"
        self.current_url = "http://localhost/final"
        self.user_agent = "ua-browser"

    def get(self, url):
        if self.fail:
            raise RuntimeError("boom")
        self.visited.append(url)


class FakePage:
    def __init__(self, *, fail=False):
        self.fail = fail
        self.goto_calls = []
        self.url = "http://localhost/final"

    def goto(self, url, wait_until):
        if self.fail:
            raise RuntimeError("boom")
        self.goto_calls.append((url, wait_until))
        return SimpleNamespace(status=201)

    def content(self):
        return "<html>playwright</html>"


class FakePlaywrightDriver:
    def __init__(self, *, fail=False):
        self.page = FakePage(fail=fail)
        self.cookies = {"sid": "1"}
        self.user_agent = "ua-browser"
        self.url = None


def _make_request(
    *,
    custom_proxies=False,
    custom_ua=False,
    cookies=None,
    params=None,
    render_time=0,
):
    return SimpleNamespace(
        url="http://localhost/page",
        custom_proxies=custom_proxies,
        custom_ua=custom_ua,
        render_time=render_time,
        get_proxy=lambda: "127.0.0.1:8888",
        get_user_agent=lambda: "ua-request",
        get_cookies=lambda: cookies or {},
        get_params=lambda: params,
    )


@pytest.fixture
def delays(monkeypatch):
    calls = []
    monkeypatch.setattr(_selenium.tools, "delay_time", calls.append)
    return calls


@pytest.fixture
def selenium_env(monkeypatch):
    browser = FakeSeleniumBrowser()
    pool = FakePool(browser)
    monkeypatch.setattr(SeleniumDownloader, "webdriver_pool", pool)
    monkeypatch.setattr(setting, "WEBDRIVER", {})
    return browser, pool


@pytest.fixture
def playwright_env(monkeypatch):
    driver = FakePlaywrightDriver()
    pool = FakePool(driver)
    monkeypatch.setattr(PlaywrightDownloader, "webdriver_pool", pool)
    monkeypatch.setattr(setting, "PLAYWRIGHT", {})
    return driver, pool


def test_selenium_download_builds_response(selenium_env, delays):
    browser, pool = selenium_env

    response = SeleniumDownloader().download(
        _make_request(params={"a": 1}, render_time=2)
    )

    assert pool.get_calls == [{"user_agent": "ua-request", "proxy": "127.0.0.1:8888"}]
    assert browser.visited == ["http://localhost/page?a=1"]
    assert delays == [2]
    assert isinstance(response, Response)
    assert response.status_code == 200
    assert response.url == "http://localhost/final"
    assert response.text == "<html>selenium</html>"
    assert response.headers == {"User-Agent": "ua-browser", "Cookie": "sid=1; "}
    assert response.cookies.get_dict() == {"sid": "1"}
    assert response.driver is browser
    assert response.browser is browser


def test_selenium_download_with_cookies_reloads_page(selenium_env, delays):
    browser, _ = selenium_env

    SeleniumDownloader().download(_make_request(cookies={"token": "xxx"}))

    assert browser.cookies == {"token": "xxx"}
    assert browser.visited == ["http://localhost/page", "http://localhost/page"]
    assert delays == []


@pytest.mark.parametrize(
    ("custom", "config", "expected"),
    [
        (
            True,
            {"proxy": "cfg:1", "user_agent": "ua-cfg"},
            ("ua-request", "127.0.0.1:8888"),
        ),
        (False, {"proxy": "cfg:1", "user_agent": "ua-cfg"}, ("ua-cfg", "cfg:1")),
        (False, {}, ("ua-request", "127.0.0.1:8888")),
    ],
)
def test_selenium_proxy_and_ua_priority(
    monkeypatch, selenium_env, delays, custom, config, expected
):
    _, pool = selenium_env
    monkeypatch.setattr(setting, "WEBDRIVER", config)

    SeleniumDownloader().download(
        _make_request(custom_proxies=custom, custom_ua=custom)
    )

    assert (pool.get_calls[0]["user_agent"], pool.get_calls[0]["proxy"]) == expected


def test_selenium_download_failure_removes_browser(monkeypatch):
    browser = FakeSeleniumBrowser(fail=True)
    pool = FakePool(browser)
    monkeypatch.setattr(SeleniumDownloader, "webdriver_pool", pool)
    monkeypatch.setattr(setting, "WEBDRIVER", {})

    with pytest.raises(RuntimeError, match="boom"):
        SeleniumDownloader().download(_make_request())

    assert pool.remove_calls == [browser]


def test_selenium_put_back_close_and_close_all(selenium_env):
    browser, pool = selenium_env
    downloader = SeleniumDownloader()

    downloader.put_back(browser)
    downloader.close(None)
    downloader.close(browser)
    downloader.close_all()

    assert pool.put_calls == [browser]
    assert pool.remove_calls == [browser]
    assert pool.close_calls == 1


def test_selenium_pool_created_lazily(monkeypatch):
    created = []

    def fake_pool(**kwargs):
        created.append(kwargs)
        return FakePool(None)

    monkeypatch.setattr(SeleniumDownloader, "webdriver_pool", None)
    monkeypatch.setattr(_selenium, "WebDriverPool", fake_pool)
    monkeypatch.setattr(setting, "WEBDRIVER", {"pool_size": 2})

    first = SeleniumDownloader()._webdriver_pool
    second = SeleniumDownloader()._webdriver_pool

    assert first is second
    assert created == [{"pool_size": 2, "driver": SeleniumDriver}]


def test_playwright_download_builds_response(playwright_env, monkeypatch):
    driver, pool = playwright_env
    delays = []
    monkeypatch.setattr(_playwright.tools, "delay_time", delays.append)
    monkeypatch.setattr(setting, "PLAYWRIGHT", {"wait_until": "load"})

    response = PlaywrightDownloader().download(
        _make_request(params={"a": 1}, render_time=3)
    )

    assert pool.get_calls == [{"user_agent": "ua-request", "proxy": "127.0.0.1:8888"}]
    assert driver.page.goto_calls == [("http://localhost/page?a=1", "load")]
    assert driver.url is None
    assert delays == [3]
    assert response.status_code == 201
    assert response.url == "http://localhost/final"
    assert response.text == "<html>playwright</html>"
    assert response.headers == {"User-Agent": "ua-browser", "Cookie": "sid=1; "}
    assert response.driver is driver
    assert response.browser is driver


def test_playwright_download_sets_cookies_and_default_wait(playwright_env):
    driver, _ = playwright_env

    PlaywrightDownloader().download(_make_request(cookies={"token": "xxx"}))

    assert driver.url == "http://localhost/page"
    assert driver.cookies == {"token": "xxx"}
    assert driver.page.goto_calls == [("http://localhost/page", "domcontentloaded")]


@pytest.mark.parametrize(
    ("custom", "config", "expected"),
    [
        (
            True,
            {"proxy": "cfg:1", "user_agent": "ua-cfg"},
            ("ua-request", "127.0.0.1:8888"),
        ),
        (False, {"proxy": "cfg:1", "user_agent": "ua-cfg"}, ("ua-cfg", "cfg:1")),
    ],
)
def test_playwright_proxy_and_ua_priority(
    monkeypatch, playwright_env, custom, config, expected
):
    _, pool = playwright_env
    monkeypatch.setattr(setting, "PLAYWRIGHT", config)

    PlaywrightDownloader().download(
        _make_request(custom_proxies=custom, custom_ua=custom)
    )

    assert (pool.get_calls[0]["user_agent"], pool.get_calls[0]["proxy"]) == expected


def test_playwright_download_failure_removes_driver(monkeypatch):
    driver = FakePlaywrightDriver(fail=True)
    pool = FakePool(driver)
    monkeypatch.setattr(PlaywrightDownloader, "webdriver_pool", pool)
    monkeypatch.setattr(setting, "PLAYWRIGHT", {})

    with pytest.raises(RuntimeError, match="boom"):
        PlaywrightDownloader().download(_make_request())

    assert pool.remove_calls == [driver]


def test_playwright_put_back_close_and_close_all_noop(playwright_env):
    driver, pool = playwright_env
    downloader = PlaywrightDownloader()

    downloader.put_back(driver)
    downloader.close(None)
    downloader.close(driver)

    assert downloader.close_all() is None
    assert pool.put_calls == [driver]
    assert pool.remove_calls == [driver]
    assert pool.close_calls == 0


def test_playwright_pool_created_lazily(monkeypatch):
    created = []

    def fake_pool(**kwargs):
        created.append(kwargs)
        return FakePool(None)

    monkeypatch.setattr(PlaywrightDownloader, "webdriver_pool", None)
    monkeypatch.setattr(_playwright, "WebDriverPool", fake_pool)
    monkeypatch.setattr(setting, "PLAYWRIGHT", {"pool_size": 2})

    first = PlaywrightDownloader()._webdriver_pool
    second = PlaywrightDownloader()._webdriver_pool

    assert first is second
    assert created == [
        {"pool_size": 2, "driver_cls": PlaywrightDriver, "thread_safe": True}
    ]
