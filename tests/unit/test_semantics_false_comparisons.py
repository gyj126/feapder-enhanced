"""固定 download_midware / validate 中“与 False 相等”的判断语义。

上游用 ``== False`` / ``!= False`` 判断，0 与 False 相等，None、空字符串等
其他假值不相等；改写比较方式时不得改变这一语义。
"""

from types import SimpleNamespace
from unittest.mock import Mock

import pytest

import feapder.setting as setting
from feapder.core.base_parser import BaseParser
from feapder.core.parser_control import AirSpiderParserControl, fetch
from feapder.core.spiders.file_spider import FileSpider
from feapder.network.request import Request
from feapder.network.response import Response


@pytest.fixture(autouse=True)
def isolated_settings(monkeypatch):
    monkeypatch.setattr(setting, "SPIDER_SLEEP_TIME", 0)
    monkeypatch.setattr(setting, "RESPONSE_CACHED_ENABLE", False)
    monkeypatch.setattr(setting, "RESPONSE_CACHED_USED", False)
    monkeypatch.setattr(setting, "SAVE_FAILED_REQUEST", False)


class Parser(BaseParser):
    def __init__(self, validate_result=None):
        self.response = Response.from_text("<html></html>", url="https://example.com")
        self.validate_result = validate_result
        self.midware_calls = 0
        self.parsed = []
        self.failed = []

    def download_midware(self, request):
        self.midware_calls += 1
        return request

    def provide_response(self, request):
        return request, self.response

    def validate(self, request, response):
        return self.validate_result

    def parse(self, request, response):
        self.parsed.append(request.url)

    def failed_request(self, request, response, e):
        self.failed.append(request.url)


@pytest.mark.parametrize(
    ("download_midware", "expected_calls"),
    [(False, 0), (0, 0), (None, 1), ("", 1), ([], 1)],
)
def test_parser_download_midware_skipped_only_for_false_equal_values(
    monkeypatch, download_midware, expected_calls
):
    monkeypatch.setattr(Request, "get_response", Mock(return_value=Mock()))
    parser = Parser()

    fetch(Request("u", download_midware=download_midware), parser)

    assert parser.midware_calls == expected_calls


@pytest.mark.parametrize(
    ("validate_result", "is_rejected"),
    [(False, True), (0, True), (0.0, True), (None, False), ("", False), (1, False)],
)
def test_parser_control_rejects_only_false_equal_validate_results(
    validate_result, is_rejected
):
    parser = Parser(validate_result)
    control = AirSpiderParserControl(
        memory_db=Mock(), request_buffer=Mock(), item_buffer=Mock()
    )
    control.add_parser(parser)

    control.deal_request(
        Request("u", parser_name=parser.name, download_midware="provide_response")
    )

    assert parser.failed == (["u"] if is_rejected else [])
    assert parser.parsed == ([] if is_rejected else ["u"])


@pytest.mark.parametrize(
    ("validate_result", "is_rejected"),
    [(False, True), (0, True), (None, False), ("", False)],
)
def test_file_spider_rejects_only_false_equal_validate_results(
    validate_result, is_rejected
):
    response = Mock(browser=None)
    calls = []
    spider = SimpleNamespace(
        _record_file_failure=lambda request, error, reason: iter(
            [calls.append("fail")]
        ),
        save_file=lambda request, response: iter([calls.append("save")]),
    )
    request = Request(
        "u",
        task_id=1,
        download_midware=lambda r: (r, response),
        validate=lambda req, resp: validate_result,
    )

    list(FileSpider._download_sync(spider, request))

    assert calls == (["fail"] if is_rejected else ["save"])
