from unittest.mock import Mock

import pytest

import feapder.setting as setting
from feapder.core.base_parser import BaseParser
from feapder.core.parser_control import AirSpiderParserControl, ParserControl
from feapder.network.item import Item
from feapder.network.request import Request
from feapder.network.response import Response


class RequestBuffer:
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


class ItemBuffer:
    def __init__(self):
        self.items = []

    def put_item(self, item):
        self.items.append(item)


class MemoryDB:
    def get(self):
        return None


class FailingParser(BaseParser):
    """validate 返回 False 或 parse 抛异常，并由 failed_request 返回预设结果"""

    def __init__(self, failed_results, valid=False, parse_error=False):
        self.failed_results = failed_results
        self.valid = valid
        self.parse_error = parse_error
        self.parse_called = False
        self.failed_errors = []

    def provide_response(self, request):
        return request, self.response

    def validate(self, request, response):
        return self.valid

    def parse(self, request, response):
        self.parse_called = True
        if self.parse_error:
            raise ValueError("parse error")
        return []

    def failed_request(self, request, response, e):
        self.failed_errors.append(e)
        return self.failed_results


@pytest.fixture(autouse=True)
def isolated_settings(monkeypatch):
    monkeypatch.setattr(setting, "SPIDER_SLEEP_TIME", 0)
    monkeypatch.setattr(setting, "SPIDER_MAX_RETRY_TIMES", 0)
    monkeypatch.setattr(setting, "RESPONSE_CACHED_ENABLE", False)
    monkeypatch.setattr(setting, "SAVE_FAILED_REQUEST", True)
    for cls in (ParserControl, AirSpiderParserControl):
        monkeypatch.setattr(cls, "_success_task_count", 0)
        monkeypatch.setattr(cls, "_failed_task_count", 0)
        monkeypatch.setattr(cls, "_total_task_count", 0)


def build_request(url, parser):
    response = Response.from_text("<html></html>", url=url)
    response.close = Mock()
    parser.response = response
    request = Request(
        url=url, parser_name=parser.name, download_midware="provide_response"
    )
    return request, response


def spider_control(parser):
    control = ParserControl(None, "test:key", RequestBuffer(), ItemBuffer())
    control.add_parser(parser)
    return control


def air_spider_control(parser):
    control = AirSpiderParserControl(
        memory_db=MemoryDB(), request_buffer=RequestBuffer(), item_buffer=ItemBuffer()
    )
    control.add_parser(parser)
    return control


class TestSpiderValidateFalse:
    def test_failed_request_goes_to_failed_table(self):
        parser = FailingParser(None)
        control = spider_control(parser)
        request, response = build_request("https://example.com/a", parser)

        request_redis = str(request.to_dict)
        control.deal_request({"request_obj": request, "request_redis": request_redis})

        assert parser.parse_called is False
        assert "validate返回False" in str(parser.failed_errors[0])
        assert request.is_abandoned is True
        # 使用了下载中间件时，入 failed 表的是 redis 中的原始请求
        (failed_request,) = control._request_buffer.failed_requests
        assert failed_request.url == request.url
        assert "validate返回False" in failed_request.error_msg
        assert control._request_buffer.del_requests == [request_redis]
        assert ParserControl._failed_task_count == 1
        response.close.assert_called_once_with()

    def test_item_and_callback_are_dispatched(self):
        def callback():
            return None

        parser = FailingParser([Item(value=1), callback])
        control = spider_control(parser)
        request, _ = build_request("https://example.com/b", parser)

        request_redis = str(request.to_dict)
        control.deal_request({"request_obj": request, "request_redis": request_redis})

        item, deferred, del_request = control._item_buffer.items
        assert item.to_dict["value"] == 1
        # request_redis 跟随 item 入库后再删除
        assert del_request == request_redis
        assert deferred is callback
        assert control._request_buffer.requests == []
        assert control._request_buffer.del_requests == []

    def test_none_puts_original_request_to_failed_table(self):
        parser = FailingParser(None)
        control = spider_control(parser)
        request, _ = build_request("https://example.com/c", parser)

        control.deal_request({"request_obj": request, "request_redis": None})

        assert control._request_buffer.failed_requests == [request]
        assert control._item_buffer.items == []


def test_spider_exception_failed_item_deletes_request_after_item():
    parser = FailingParser([Item(value=1)], valid=True, parse_error=True)
    control = spider_control(parser)
    request, _ = build_request("https://example.com/d", parser)

    request_redis = str(request.to_dict)
    control.deal_request({"request_obj": request, "request_redis": request_redis})

    assert [type(item) for item in control._item_buffer.items] == [Item, str]
    assert control._request_buffer.del_requests == []


class TestAirSpiderValidateFalse:
    def test_failed_request_result_is_rescheduled(self):
        next_request = Request("https://example.com/next-air")
        parser = FailingParser([next_request])
        control = air_spider_control(parser)
        request, response = build_request("https://example.com/e", parser)

        control.deal_request(request)

        assert control._request_buffer.requests == [next_request]
        assert next_request.parser_name == parser.name
        assert AirSpiderParserControl._failed_task_count == 1
        response.close.assert_called_once_with()

    def test_item_and_callback_are_dispatched(self):
        def callback():
            return None

        parser = FailingParser([Item(value=2), callback])
        control = air_spider_control(parser)
        request, _ = build_request("https://example.com/f", parser)

        control.deal_request(request)

        item, dispatched_callback = control._item_buffer.items
        assert item.to_dict["value"] == 2
        assert dispatched_callback is callback
        assert control._request_buffer.requests == []

    def test_none_dispatches_nothing(self):
        parser = FailingParser(None)
        control = air_spider_control(parser)
        request, _ = build_request("https://example.com/g", parser)

        control.deal_request(request)

        assert control._request_buffer.requests == []
        assert control._item_buffer.items == []

    def test_unsupported_result_raises(self):
        parser = FailingParser(["oops"])
        control = air_spider_control(parser)

        with pytest.raises(TypeError):
            control.dispatch_failed_results(parser, parser.failed_results)


def test_air_spider_exception_failed_results_are_dispatched():
    parser = FailingParser([Item(value=3)], valid=True, parse_error=True)
    control = air_spider_control(parser)
    request, _ = build_request("https://example.com/h", parser)

    control.deal_request(request)

    assert [item.to_dict["value"] for item in control._item_buffer.items] == [3]


@pytest.mark.parametrize("make_control", [spider_control, air_spider_control])
def test_response_closed_after_success(make_control):
    parser = FailingParser(None, valid=True)
    control = make_control(parser)
    request, response = build_request("https://example.com/i", parser)

    control.deal_request(
        {"request_obj": request, "request_redis": None}
        if make_control is spider_control
        else request
    )

    assert parser.parse_called is True
    response.close.assert_called_once_with()
