from unittest.mock import Mock

import pytest

import feapder.setting as setting
from feapder.core.base_parser import BaseParser
from feapder.core.parser_control import AirSpiderParserControl, ParserControl
from feapder.network.request import Request
from feapder.network.response import Response


class Buffer:
    def put_request(self, request):
        pass

    def put_failed_request(self, request):
        pass

    def put_del_request(self, request):
        pass

    def put_item(self, item):
        pass


class BadExceptionRequestParser(BaseParser):
    """parse 抛异常，exception_request 返回预设的非法结果。"""

    def __init__(self, exception_result):
        self.exception_result = exception_result
        self.parse_error = ValueError("parse error")

    def provide_response(self, request):
        return request, Response.from_text("<html></html>", url=request.url)

    def parse(self, request, response):
        raise self.parse_error

    def exception_request(self, request, response, e):
        return self.exception_result


@pytest.fixture(autouse=True)
def isolated_settings(monkeypatch):
    monkeypatch.setattr(setting, "SPIDER_SLEEP_TIME", 0)
    monkeypatch.setattr(setting, "RESPONSE_CACHED_ENABLE", False)
    for cls in (ParserControl, AirSpiderParserControl):
        monkeypatch.setattr(cls, "_success_task_count", 0)
        monkeypatch.setattr(cls, "_failed_task_count", 0)
        monkeypatch.setattr(cls, "_total_task_count", 0)


def make_request(parser):
    return Request(
        "https://example.com/a",
        parser_name=parser.name,
        download_midware="provide_response",
    )


def deal_spider(parser):
    control = ParserControl(None, "test:key", Buffer(), Buffer())
    control.add_parser(parser)
    control.deal_request({"request_obj": make_request(parser), "request_redis": None})


def deal_air_spider(parser):
    control = AirSpiderParserControl(
        memory_db=Mock(), request_buffer=Buffer(), item_buffer=Buffer()
    )
    control.add_parser(parser)
    control.deal_request(make_request(parser))


@pytest.mark.parametrize("deal", [deal_spider, deal_air_spider])
@pytest.mark.parametrize(
    ("exception_result", "message"),
    [(1, "返回值必须可迭代"), (["oops"], "exception_request 需 yield request")],
)
def test_invalid_exception_request_result_chains_parse_error(
    deal, exception_result, message
):
    parser = BadExceptionRequestParser(exception_result)

    with pytest.raises(Exception, match=message) as exc_info:
        deal(parser)

    assert exc_info.value.__cause__ is parser.parse_error
