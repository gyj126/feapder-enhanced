import datetime
from unittest.mock import Mock

import pytest
import requests

import feapder.setting as setting
from feapder.core import parser_control as parser_control_module
from feapder.core.base_parser import BaseParser
from feapder.core.parser_control import AirSpiderParserControl, ParserControl
from feapder.network.item import Item
from feapder.network.request import Request
from feapder.network.response import Response


class FakeRequestBuffer:
    def __init__(self):
        self.requests = []
        self.failed_requests = []
        self.del_requests = []

    def put_request(self, request):
        self.requests.append(request)

    def put_failed_request(self, request):
        self.failed_requests.append(request)

    def put_del_request(self, request):
        self.del_requests.append(request)


class FakeItemBuffer:
    def __init__(self):
        self.items = []

    def put_item(self, item):
        self.items.append(item)


class Parser(BaseParser):
    """parse 的行为由 handler 决定，记录收到的请求。"""

    def __init__(self, handler=None):
        self.handler = handler or (lambda request, response: None)
        self.parsed = []
        self.failed = []

    def parse(self, request, response):
        self.parsed.append(request)
        return self.handler(request, response)

    def failed_request(self, request, response, e):
        self.failed.append(e)


@pytest.fixture(autouse=True)
def isolated(monkeypatch):
    monkeypatch.setattr(setting, "SPIDER_SLEEP_TIME", 0)
    monkeypatch.setattr(setting, "SPIDER_MAX_RETRY_TIMES", 2)
    monkeypatch.setattr(setting, "PROXY_MAX_FAILED_TIMES", 5)
    monkeypatch.setattr(setting, "RESPONSE_CACHED_ENABLE", False)
    monkeypatch.setattr(setting, "RESPONSE_CACHED_USED", False)
    monkeypatch.setattr(setting, "SAVE_FAILED_REQUEST", True)
    monkeypatch.setattr(setting, "LOG_LEVEL", "INFO")
    for cls in (ParserControl, AirSpiderParserControl):
        monkeypatch.setattr(cls, "_success_task_count", 0)
        monkeypatch.setattr(cls, "_failed_task_count", 0)
        monkeypatch.setattr(cls, "_total_task_count", 0)
    monkeypatch.setattr(ParserControl, "_hook_parsers", set())


@pytest.fixture
def fake_download(monkeypatch):
    """所有请求返回固定页面，不访问网络。"""
    calls = []

    def get_response(self, save_cached=False):
        calls.append(self)
        return Response.from_text("<html>ok</html>", url=self.url)

    monkeypatch.setattr(Request, "get_response", get_response)
    return calls


def make_control(parser):
    control = ParserControl(Mock(), "test:key", FakeRequestBuffer(), FakeItemBuffer())
    control.add_parser(parser)
    return control


def make_air_control(parser, memory_db=None):
    control = AirSpiderParserControl(
        memory_db=memory_db or Mock(),
        request_buffer=FakeRequestBuffer(),
        item_buffer=FakeItemBuffer(),
    )
    control.add_parser(parser)
    return control


def wrap(request):
    return {"request_obj": request, "request_redis": str(request.to_dict)}


class TestSpiderDealRequest:
    def test_item_result_deletes_request_after_item(self, fake_download):
        item = Item(title="t")
        parser = Parser(lambda request, response: [item])
        control = make_control(parser)
        request_dict = wrap(Request("https://example.com", parser_name="Parser"))

        control.deal_request(request_dict)

        assert control._item_buffer.items == [item, request_dict["request_redis"]]
        assert control._request_buffer.del_requests == []
        assert ParserControl.get_task_status_count() == (0, 1, 1)

    def test_async_request_result_goes_to_request_buffer(self, fake_download):
        next_request = Request("https://example.com/next")
        parser = Parser(lambda request, response: [next_request])
        control = make_control(parser)
        request_dict = wrap(Request("https://example.com", parser_name="Parser"))

        control.deal_request(request_dict)

        assert control._request_buffer.requests == [next_request]
        assert next_request.parser_name == "Parser"
        assert control._request_buffer.del_requests == [request_dict["request_redis"]]

    def test_sync_request_is_dealt_immediately(self, fake_download):
        def handler(request, response):
            if request.url.endswith("/next"):
                return None
            return [Request("https://example.com/next", request_sync=True)]

        parser = Parser(handler)
        control = make_control(parser)

        control.deal_request(wrap(Request("https://example.com", parser_name="Parser")))

        assert [r.url for r in parser.parsed] == [
            "https://example.com",
            "https://example.com/next",
        ]
        assert control._request_buffer.requests == []

    @pytest.mark.parametrize(
        ("with_item", "buffer_name"),
        [(True, "item"), (False, "request")],
    )
    def test_callable_result_follows_previous_result_type(
        self, fake_download, with_item, buffer_name
    ):
        def callback():
            return None

        def handler(request, response):
            if with_item:
                yield Item(title="t")
            yield callback

        control = make_control(Parser(handler))

        control.deal_request(wrap(Request("https://example.com", parser_name="Parser")))

        buffers = {
            "item": control._item_buffer.items,
            "request": control._request_buffer.requests,
        }
        assert callback in buffers[buffer_name]

    def test_request_callback_by_name(self, fake_download):
        class CallbackParser(Parser):
            def parse_detail(self, request, response):
                return [Item(detail=response.text)]

        control = make_control(CallbackParser())

        control.deal_request(
            wrap(
                Request(
                    "https://example.com",
                    parser_name="CallbackParser",
                    callback="parse_detail",
                )
            )
        )

        assert control._item_buffer.items[0].detail == "<html>ok</html>"

    def test_auto_request_false_skips_download(self, fake_download):
        responses = []
        parser = Parser(lambda request, response: responses.append(response))
        control = make_control(parser)

        control.deal_request(
            wrap(
                Request("https://example.com", parser_name="Parser", auto_request=False)
            )
        )

        assert fake_download == []
        assert responses == [None]

    def test_parser_name_mismatch_only_deletes_request(self, fake_download):
        control = make_control(Parser())
        request_dict = wrap(Request("https://example.com", parser_name="Other"))

        control.deal_request(request_dict)

        assert fake_download == []
        assert control._request_buffer.del_requests == [request_dict["request_redis"]]

    def test_parse_exception_is_retried(self, fake_download):
        def handler(request, response):
            raise ValueError("bad page")

        control = make_control(Parser(handler))
        request = Request("https://example.com", parser_name="Parser")

        control.deal_request(wrap(request))

        (retry_request,) = control._request_buffer.requests
        assert retry_request is request
        assert request.retry_times == 1
        assert request.filter_repeat is False
        assert request.error_msg == "ValueError: bad page"
        assert ParserControl.get_task_status_count() == (0, 0, 1)

    def test_retry_with_midware_restores_original_request(self, fake_download):
        class MidwareParser(Parser):
            def download_midware(self, request):
                request.token = "xxx"
                return request

        def handler(request, response):
            raise ValueError("bad page")

        control = make_control(MidwareParser(handler))
        request = Request("https://example.com", parser_name="MidwareParser")
        request_dict = wrap(request)

        control.deal_request(request_dict)

        (retry_request,) = control._request_buffer.requests
        assert retry_request is not request
        assert not hasattr(retry_request, "token")
        assert retry_request.retry_times == 1
        assert retry_request.error_msg == "ValueError: bad page"

    def test_max_retry_goes_to_failed_request(self, fake_download):
        def handler(request, response):
            raise ValueError("bad page")

        parser = Parser(handler)
        control = make_control(parser)
        request = Request("https://example.com", parser_name="Parser", retry_times=2)

        control.deal_request(wrap(request))

        assert control._request_buffer.failed_requests == [request]
        assert control._request_buffer.requests == []
        assert str(parser.failed[0]) == "bad page"
        assert ParserControl.get_task_status_count() == (1, 0, 1)

    def test_invalid_url_is_abandoned(self, fake_download):
        def handler(request, response):
            raise ValueError("Invalid URL 'xxx'")

        control = make_control(Parser(handler))
        request = Request("https://example.com", parser_name="Parser")

        control.deal_request(wrap(request))

        assert request.is_abandoned is True
        assert control._request_buffer.failed_requests == [request]

    def test_download_exception_removes_proxy(self, monkeypatch):
        def get_response(self, save_cached=False):
            raise requests.exceptions.ConnectionError("refused")

        monkeypatch.setattr(Request, "get_response", get_response)
        del_proxy = Mock()
        monkeypatch.setattr(Request, "del_proxy", del_proxy)
        control = make_control(Parser())

        control.deal_request(wrap(Request("https://example.com", parser_name="Parser")))

        del_proxy.assert_called_once()
        assert control._request_buffer.requests[0].retry_times == 1

    def test_none_response_is_treated_as_timeout(self, monkeypatch):
        monkeypatch.setattr(
            Request, "get_response", lambda self, save_cached=False: None
        )
        control = make_control(Parser())
        request = Request("https://example.com", parser_name="Parser")

        control.deal_request(wrap(request))

        assert "连接超时" in request.error_msg

    def test_non_iterable_result_is_retried(self, fake_download):
        control = make_control(Parser(lambda request, response: 1))
        request = Request("https://example.com", parser_name="Parser")

        control.deal_request(wrap(request))

        assert "返回值必须可迭代" in request.error_msg

    def test_unsupported_result_type_is_retried(self, fake_download):
        control = make_control(Parser(lambda request, response: ["text"]))
        request = Request("https://example.com", parser_name="Parser")

        control.deal_request(wrap(request))

        assert "result expect Request、Item or callback" in request.error_msg

    def test_exception_request_callable_result_goes_to_request_buffer(
        self, fake_download
    ):
        def callback():
            return None

        class ExceptionParser(Parser):
            def exception_request(self, request, response, e):
                return [callback]

        def handler(request, response):
            raise ValueError("bad page")

        control = make_control(ExceptionParser(handler))

        control.deal_request(
            wrap(Request("https://example.com", parser_name="ExceptionParser"))
        )

        assert control._request_buffer.requests == [callback]

    def test_exception_request_must_yield_request(self, fake_download):
        class ExceptionParser(Parser):
            def exception_request(self, request, response, e):
                return ["text"]

        def handler(request, response):
            raise ValueError("bad page")

        control = make_control(ExceptionParser(handler))

        with pytest.raises(Exception, match="exception_request 需 yield request"):
            control.deal_request(
                wrap(Request("https://example.com", parser_name="ExceptionParser"))
            )

    def test_sleep_time_range(self, fake_download, monkeypatch):
        monkeypatch.setattr(setting, "SPIDER_SLEEP_TIME", [1, 1])
        fake_time = Mock()
        monkeypatch.setattr(parser_control_module, "time", fake_time)
        control = make_control(Parser())

        control.deal_request(wrap(Request("https://example.com", parser_name="Parser")))

        fake_time.sleep.assert_called_once_with(1)

    def test_fixed_sleep_time(self, fake_download, monkeypatch):
        monkeypatch.setattr(setting, "SPIDER_SLEEP_TIME", 2)
        fake_time = Mock()
        monkeypatch.setattr(parser_control_module, "time", fake_time)
        control = make_control(Parser())

        control.deal_request(wrap(Request("https://example.com", parser_name="Parser")))

        fake_time.sleep.assert_called_once_with(2)

    def test_success_saves_response_cache(self, fake_download, monkeypatch):
        monkeypatch.setattr(setting, "RESPONSE_CACHED_ENABLE", True)
        monkeypatch.setattr(setting, "RESPONSE_CACHED_EXPIRE_TIME", 60)
        save_cached = Mock()
        monkeypatch.setattr(Request, "save_cached", save_cached)
        control = make_control(Parser())

        control.deal_request(wrap(Request("https://example.com", parser_name="Parser")))

        save_cached.assert_called_once()
        assert save_cached.call_args.kwargs["expire_time"] == 60

    def test_rendered_response_puts_browser_back(self, monkeypatch):
        browser = object()

        def get_response(self, save_cached=False):
            response = Response.from_text("<html>ok</html>", url=self.url)
            response.browser = browser
            return response

        monkeypatch.setattr(Request, "get_response", get_response)
        downloader = Mock()
        monkeypatch.setattr(Request, "render_downloader", downloader)
        control = make_control(Parser())

        control.deal_request(wrap(Request("https://example.com", parser_name="Parser")))

        downloader.put_back.assert_called_once_with(browser)

    def test_item_before_exception_still_deletes_request_after_item(
        self, fake_download
    ):
        item = Item(title="t")

        def handler(request, response):
            yield item
            raise ValueError("boom")

        control = make_control(Parser(handler))
        request_dict = wrap(Request("https://example.com", parser_name="Parser"))

        control.deal_request(request_dict)

        assert control._item_buffer.items == [item, request_dict["request_redis"]]
        assert control._request_buffer.del_requests == []
        assert len(control._request_buffer.requests) == 1


def test_add_parser_adapts_legacy_two_argument_hooks(fake_download):
    received = []

    class LegacyParser(Parser):
        def exception_request(self, request, response):
            received.append("exception")

        def failed_request(self, request, response):
            received.append("failed")

    def handler(request, response):
        raise ValueError("bad page")

    control = make_control(LegacyParser(handler))

    control.deal_request(
        wrap(Request("https://example.com", parser_name="LegacyParser", retry_times=2))
    )

    assert received == ["exception", "failed"]


def test_run_deals_requests_until_stopped(fake_download):
    parser = Parser()
    control = make_control(parser)
    request = Request("https://example.com", parser_name="Parser")
    pending = [wrap(request), None]

    def get_request():
        if not pending:
            control.stop()
            return None
        return pending.pop(0)

    control._collector.get_request = get_request

    control.run()

    assert parser.parsed == [request]
    assert control.is_not_task() is True


def test_record_response_metrics_supports_float_elapsed(monkeypatch):
    emit_timer = Mock()
    emit_counter = Mock()
    monkeypatch.setattr(parser_control_module.metrics, "emit_timer", emit_timer)
    monkeypatch.setattr(parser_control_module.metrics, "emit_counter", emit_counter)
    control = make_control(Parser())

    control.record_response_metrics(Mock(status_code=200, elapsed=1.5), "Parser")
    control.record_response_metrics(
        Mock(status_code=404, elapsed=datetime.timedelta(seconds=2)), "Parser"
    )
    control.record_response_metrics(None, "Parser")

    assert [c.args[0] for c in emit_counter.call_args_list] == ["200", "404"]
    assert [c.args[1] for c in emit_timer.call_args_list] == [1.5, 2.0]


def test_close_response_swallows_errors():
    response = Mock(close=Mock(side_effect=OSError("closed")))

    ParserControl.close_response(response)
    ParserControl.close_response(None)

    response.close.assert_called_once()


def test_put_failed_results_requires_iterable():
    control = make_control(Parser())

    with pytest.raises(Exception, match="failed_request返回值必须可迭代"):
        control.put_failed_results(Parser(), Request("https://x"), 1, None, False)


class TestAirSpiderDealRequest:
    def test_success_with_sync_and_async_requests(self, fake_download):
        item = Item(title="t")

        def handler(request, response):
            if request.url.endswith("/sync"):
                return [item]
            return [
                Request("https://example.com/sync", request_sync=True),
                Request("https://example.com/async"),
            ]

        parser = Parser(handler)
        control = make_air_control(parser)

        control.deal_request(Request("https://example.com", parser_name="Parser"))

        assert [r.url for r in control._request_buffer.requests] == [
            "https://example.com/async"
        ]
        assert control._item_buffer.items == [item]
        assert AirSpiderParserControl.get_task_status_count() == (0, 2, 2)

    def test_midware_replaced_request_is_used_for_parse(self, fake_download):
        class MidwareParser(Parser):
            def download_midware(self, request):
                return request.copy()

        parser = MidwareParser()
        control = make_air_control(parser)
        request = Request("https://example.com", parser_name="MidwareParser")

        control.deal_request(request)

        assert parser.parsed[0] is not request
        assert parser.parsed[0].url == request.url

    def test_exception_is_retried_then_failed(self, fake_download):
        def handler(request, response):
            raise ValueError("bad page")

        parser = Parser(handler)
        control = make_air_control(parser)
        request = Request("https://example.com", parser_name="Parser")

        control.deal_request(request)
        assert control._request_buffer.requests == [request]
        assert request.retry_times == 1

        request.retry_times = 2
        control.deal_request(request)
        assert str(parser.failed[0]) == "bad page"
        assert AirSpiderParserControl.get_task_status_count() == (1, 0, 2)

    def test_unsupported_result_type_is_retried(self, fake_download):
        control = make_air_control(Parser(lambda request, response: [lambda: None]))
        request = Request("https://example.com", parser_name="Parser")

        control.deal_request(request)

        assert "result expect Request or Item" in request.error_msg

    def test_run_deals_requests_until_stopped(self, fake_download):
        parser = Parser()
        request = Request("https://example.com", parser_name="Parser")
        pending = [request, None]
        memory_db = Mock()
        control = make_air_control(parser, memory_db)

        def get():
            if not pending:
                control.stop()
                return None
            return pending.pop(0)

        memory_db.get = get

        control.run()

        assert parser.parsed == [request]
        assert control.is_not_task() is True
