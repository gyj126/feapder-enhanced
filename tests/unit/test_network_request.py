from unittest.mock import Mock

import pytest
from requests.cookies import RequestsCookieJar

import feapder.setting as setting
from feapder.network import user_agent
from feapder.network.item import Item
from feapder.network.request import Request
from feapder.network.response import Response
from feapder.utils import tools


class Parser:
    def parse(self, request, response):
        return None

    def check(self, request, response):
        return True

    def midware(self, request):
        return request


@pytest.fixture(autouse=True)
def isolated_settings(monkeypatch):
    monkeypatch.setattr(setting, "MAKE_ABSOLUTE_LINKS", True)
    monkeypatch.setattr(setting, "RANDOM_HEADERS", True)
    monkeypatch.setattr(setting, "USER_AGENT_TYPE", "chrome")
    monkeypatch.setattr(setting, "PROXY_ENABLE", True)
    monkeypatch.setattr(setting, "PROXY_EXTRACT_API", None)
    monkeypatch.setattr(setting, "USE_SESSION", False)
    monkeypatch.setattr(setting, "REQUEST_TIMEOUT", (22, 22))
    monkeypatch.setattr(Request, "proxies_pool", None)
    monkeypatch.setattr(Request, "downloader", None)
    monkeypatch.setattr(Request, "session_downloader", None)
    monkeypatch.setattr(Request, "render_downloader", None)


def test_defaults():
    request = Request("https://example.com")

    assert request.url == "https://example.com"
    assert request.method is None
    assert request.retry_times == 0
    assert request.priority == 300
    assert request.parser_name is None
    assert request.callback is None
    assert request.validate is None
    assert request.filter_repeat is True
    assert request.auto_request is True
    assert request.request_sync is False
    assert request.use_session is None
    assert request.random_user_agent is True
    assert request.download_midware is None
    assert request.is_abandoned is False
    assert request.render is False
    assert request.render_time == 0
    assert request.make_absolute_links is True
    assert request.requests_kwargs == {}
    assert request.custom_ua is False
    assert request.custom_proxies is False


def test_make_absolute_links_falls_back_to_setting(monkeypatch):
    monkeypatch.setattr(setting, "MAKE_ABSOLUTE_LINKS", False)

    assert Request("u").make_absolute_links is False
    assert Request("u", make_absolute_links=True).make_absolute_links is True


def test_kwargs_split_into_requests_kwargs_and_custom_attrs():
    request = Request(
        "u", params={"a": 1}, headers={"X": "1"}, task_id=7, extra="value"
    )

    assert request.requests_kwargs == {"params": {"a": 1}, "headers": {"X": "1"}}
    assert request.params == {"a": 1}
    assert request.task_id == 7
    assert request.extra == "value"


def test_setattr_syncs_requests_kwargs():
    request = Request("u")
    request.data = {"k": "v"}
    request.task_id = 1

    assert request.requests_kwargs == {"data": {"k": "v"}}
    assert request.task_id == 1


def test_repr():
    assert repr(Request("https://example.com")) == "<Request https://example.com>"


def test_lt_orders_by_priority():
    low = Request("a", priority=1)
    high = Request("b", priority=10)

    assert low < high
    assert not high < low
    assert sorted([high, low]) == [low, high]


def test_to_dict_skips_defaults_and_custom_properties():
    assert Request("u").to_dict == {"url": "u", "make_absolute_links": True}


def test_to_dict_converts_callables_to_names():
    parser = Parser()
    request = Request(
        "u",
        callback=parser.parse,
        validate=parser.check,
        download_midware=[parser.midware, "other"],
    )

    request_dict = request.to_dict

    assert request_dict["callback"] == "parse"
    assert request_dict["validate"] == "check"
    assert tools.loads_obj(request_dict["download_midware"]) == ["midware", "other"]
    assert request.download_midware == ["midware", "other"]
    assert request.callback == "parse"
    assert request.callback_name == "parse"


def test_to_dict_single_download_midware_method():
    request = Request("u", download_midware=Parser().midware)

    assert request.to_dict["download_midware"] == "midware"


def test_callback_name():
    assert Request("u", callback=Parser().parse).callback_name == "parse"
    assert Request("u", callback="parse_detail").callback_name == "parse_detail"
    assert Request("u").callback_name is None


def test_to_dict_from_dict_round_trip():
    item = Item(title="t")
    request = Request(
        "u",
        priority=5,
        callback="parse_detail",
        params={"page": 1},
        timeout=(3, 5),
        task_id=11,
        item=item,
    )

    request_dict = request.to_dict

    assert request_dict["params"] == {"page": 1}
    assert request_dict["timeout"] == (3, 5)
    assert request_dict["task_id"] == 11
    assert isinstance(request_dict["item"], bytes)

    restored = Request.from_dict(request_dict)

    assert restored.url == "u"
    assert restored.priority == 5
    assert restored.callback == "parse_detail"
    assert restored.task_id == 11
    assert restored.requests_kwargs == {"params": {"page": 1}, "timeout": (3, 5)}
    assert isinstance(restored.item, Item)
    assert restored.item.title == "t"


def test_to_dict_pickles_non_basic_request_attrs():
    jar = RequestsCookieJar()
    jar.set("a", "1")
    request = Request("u", cookies=jar)

    value = request.to_dict["cookies"]

    assert isinstance(value, bytes)
    restored = Request.from_dict({"url": "u", "cookies": value})
    assert restored.requests_kwargs["cookies"].get_dict() == {"a": "1"}


def test_copy_is_independent():
    request = Request("u", params={"a": 1}, task_id=3)

    copied = request.copy()

    assert copied is not request
    assert copied.to_dict == request.to_dict
    copied.params["a"] = 2
    assert request.params == {"a": 1}


@pytest.mark.parametrize(
    ("first", "second", "same"),
    [
        (Request("http://a.com/?b=2&a=1"), Request("http://a.com/?a=1&b=2"), True),
        (Request("http://a.com/#x"), Request("http://a.com/"), True),
        (Request("http://a.com/", params={"p": 1}), Request("http://a.com/"), False),
        (Request("http://a.com/", data={"p": 1}), Request("http://a.com/"), False),
        (Request("http://a.com/", headers={"X": "1"}), Request("http://a.com/"), True),
    ],
)
def test_fingerprint(first, second, same):
    assert (first.fingerprint == second.fingerprint) is same
    assert len(first.fingerprint) == 32


@pytest.mark.parametrize(
    ("kwargs", "method"),
    [
        ({}, "GET"),
        ({"data": {"a": 1}}, "POST"),
        ({"json": {"a": 1}}, "POST"),
        ({"method": "PUT"}, "PUT"),
    ],
)
def test_make_requests_kwargs_method(kwargs, method):
    request = Request("u", **kwargs)
    request.make_requests_kwargs()

    assert request.method == method


def test_make_requests_kwargs_defaults():
    request = Request("u")
    request.make_requests_kwargs()

    assert request.requests_kwargs["timeout"] == (22, 22)
    assert request.requests_kwargs["stream"] is True
    assert request.requests_kwargs["verify"] is False
    assert request.custom_ua is False
    assert request.get_user_agent() in user_agent.USER_AGENTS["chrome"]


def test_make_requests_kwargs_keeps_explicit_values():
    request = Request("u", timeout=1, stream=False, verify=True)
    request.make_requests_kwargs()

    assert request.requests_kwargs["timeout"] == 1
    assert request.requests_kwargs["stream"] is False
    assert request.requests_kwargs["verify"] is True


def test_make_requests_kwargs_custom_user_agent():
    request = Request("u", headers={"User-Agent": "mine"})
    request.make_requests_kwargs()

    assert request.custom_ua is True
    assert request.get_user_agent() == "mine"


def test_make_requests_kwargs_default_user_agent(monkeypatch):
    monkeypatch.setattr(setting, "RANDOM_HEADERS", False)
    request = Request("u")
    request.make_requests_kwargs()

    assert request.get_headers() == {"User-Agent": setting.DEFAULT_USERAGENT}

    request = Request("u", random_user_agent=False)
    monkeypatch.setattr(setting, "RANDOM_HEADERS", True)
    request.make_requests_kwargs()

    assert request.get_headers() == {"User-Agent": setting.DEFAULT_USERAGENT}


def test_make_requests_kwargs_without_proxy_api_marks_custom_proxies():
    request = Request("u")
    request.make_requests_kwargs()

    assert request.custom_proxies is True
    assert "proxies" not in request.requests_kwargs


def test_make_requests_kwargs_fetches_proxy_from_pool(monkeypatch):
    monkeypatch.setattr(setting, "PROXY_EXTRACT_API", "http://localhost/proxy")
    pool = Mock()
    pool.get_proxy.side_effect = [None, {"http": "http://127.0.0.1:8080"}]
    monkeypatch.setattr(Request, "proxies_pool", pool)

    request = Request("u")
    request.make_requests_kwargs()

    assert request.get_proxies() == {"http": "http://127.0.0.1:8080"}
    assert request.custom_proxies is False
    assert pool.get_proxy.call_count == 2


def test_proxy_helpers(monkeypatch):
    pool = Mock()
    monkeypatch.setattr(Request, "proxies_pool", pool)
    request = Request("u", proxies={"https": "https://127.0.0.1:8080"})

    assert request.get_proxies() == {"https": "https://127.0.0.1:8080"}
    assert request.get_proxy() == "127.0.0.1:8080"

    request.del_proxy()

    pool.del_proxy.assert_called_once_with("127.0.0.1:8080")
    assert request.get_proxies() is None
    assert request.get_proxy() is None


def test_header_and_param_helpers():
    request = Request("u", params={"a": 1}, headers={"user_agent": "ua"})

    assert request.get_params() == {"a": 1}
    assert request.get_headers() == {"user_agent": "ua"}
    assert request.get_user_agent() == "ua"
    assert Request("u").get_headers() == {}
    assert Request("u").get_params() is None


def test_get_cookies():
    jar = RequestsCookieJar()
    jar.set("a", "1")

    assert Request("u", cookies={"b": "2"}).get_cookies() == {"b": "2"}
    assert Request("u", cookies=jar).get_cookies() == {"a": "1"}
    assert Request("u", headers={"Cookie": "c=3; d=4"}).get_cookies() == {
        "c": "3",
        "d": "4",
    }
    assert Request("u").get_cookies() is None


@pytest.mark.parametrize(
    ("kwargs", "use_session_setting", "attr"),
    [
        ({}, False, "downloader"),
        ({}, True, "session_downloader"),
        ({"use_session": True}, False, "session_downloader"),
        ({"use_session": False}, True, "downloader"),
        ({"render": True}, False, "render_downloader"),
    ],
)
def test_get_response_dispatches_downloader(
    monkeypatch, kwargs, use_session_setting, attr
):
    monkeypatch.setattr(setting, "USE_SESSION", use_session_setting)
    response = Response.from_text("<html></html>", url="u")
    downloader = Mock()
    downloader.download.return_value = response
    monkeypatch.setattr(Request, attr, downloader)

    request = Request("u", make_absolute_links=False, **kwargs)
    result = request.get_response()

    assert result is response
    assert result.make_absolute_links is False
    downloader.download.assert_called_once_with(request)
    assert request.method == "GET"


def test_downloader_lazy_import(monkeypatch):
    created = Mock()
    monkeypatch.setattr(
        "feapder.utils.tools.import_cls", Mock(return_value=lambda: created)
    )

    request = Request("u")

    assert request._downloader is created
    assert request._session_downloader is created
    assert request._proxies_pool is created
