from unittest.mock import Mock

import pytest

import feapder.setting as setting
from feapder.core.base_parser import BaseParser
from feapder.core.parser_control import (
    AirSpiderParserControl,
    ParserControl,
    fetch,
    validate_response,
)
from feapder.network.request import Request
from feapder.network.response import Response


class Parser(BaseParser):
    def __init__(self):
        self.response = Response.from_text("<html></html>", url="https://example.com")
        self.parsed = []
        self.failed = []

    def provide_response(self, request):
        return request, self.response

    def validate(self, request, response):
        return True

    def reject(self, request, response):
        return False

    def parse(self, request, response):
        self.parsed.append(request.url)

    def failed_request(self, request, response, e):
        self.failed.append(request.url)


@pytest.fixture(autouse=True)
def isolated_settings(monkeypatch):
    monkeypatch.setattr(setting, "SPIDER_SLEEP_TIME", 0)
    monkeypatch.setattr(setting, "RESPONSE_CACHED_ENABLE", False)
    monkeypatch.setattr(setting, "RESPONSE_CACHED_USED", False)
    monkeypatch.setattr(setting, "SAVE_FAILED_REQUEST", False)


def test_request_validate_takes_precedence_over_parser():
    parser = Parser()
    parser.validate = Mock(return_value=True)

    assert validate_response(Request("u", validate="reject"), parser, None) is False
    assert (
        validate_response(Request("u", validate=parser.reject), parser, None) is False
    )
    parser.validate.assert_not_called()


def test_parser_validate_is_fallback():
    parser = Parser()
    parser.validate = Mock(return_value=None)

    assert validate_response(Request("u"), parser, None) is None
    parser.validate.assert_called_once()


def test_callable_validate_serialized_as_method_name():
    parser = Parser()

    assert Request("u", validate=parser.reject).to_dict["validate"] == "reject"


@pytest.mark.parametrize(
    ("make_control", "wrap"),
    [
        (
            lambda: ParserControl(None, "key", Mock(), Mock()),
            lambda request: {"request_obj": request, "request_redis": None},
        ),
        (
            lambda: AirSpiderParserControl(
                memory_db=Mock(), request_buffer=Mock(), item_buffer=Mock()
            ),
            lambda request: request,
        ),
    ],
    ids=["spider", "air_spider"],
)
def test_request_validate_false_goes_to_failed_request(make_control, wrap):
    parser = Parser()
    control = make_control()
    control.add_parser(parser)
    rejected = Request(
        "https://example.com/a",
        parser_name=parser.name,
        download_midware="provide_response",
        validate="reject",
    )
    accepted = Request(
        "https://example.com/b",
        parser_name=parser.name,
        download_midware="provide_response",
    )

    control.deal_request(wrap(rejected))
    control.deal_request(wrap(accepted))

    assert parser.failed == ["https://example.com/a"]
    assert parser.parsed == ["https://example.com/b"]


class TestFetch:
    def test_without_midware_downloads_original_request(self, monkeypatch):
        parser = Parser()
        response = Mock()
        monkeypatch.setattr(Request, "get_response", Mock(return_value=response))

        assert fetch(Request("u", download_midware=False), parser) == (None, response)

    def test_midware_chain_returns_replaced_request(self, monkeypatch):
        parser = Parser()
        response = Mock()
        monkeypatch.setattr(Request, "get_response", Mock(return_value=response))
        calls = []

        def midware(request):
            calls.append(request.url)
            return request

        request = Request("u", download_midware=[midware, midware])
        request_used, got = fetch(request, parser)

        assert calls == ["u", "u"]
        assert request_used is request
        assert got is response

    def test_midware_may_return_response(self):
        parser = Parser()
        request = Request("u", download_midware="provide_response")

        assert fetch(request, parser) == (request, parser.response)

    def test_midware_must_return_request(self):
        with pytest.raises(Exception, match="need return a request"):
            fetch(Request("u", download_midware=lambda request: "oops"), Parser())
