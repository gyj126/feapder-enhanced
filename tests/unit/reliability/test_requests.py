"""增强版兼容性与可靠性探针，断言表示期望行为。"""

from __future__ import annotations

from contextlib import suppress
from unittest.mock import Mock

from feapder import AirSpider, BaseParser, Item, Request, Response, setting
from feapder.core.parser_control import AirSpiderParserControl, ParserControl
from feapder.utils import tools


def test_positional_request():
    request = Request("http://localhost/", 0, 300, None, None, False, False)
    assert (request.filter_repeat, request.auto_request) == (False, False)


def test_air_subclass_alert():
    class Demo(AirSpider):
        pass

    buffer = Demo()._item_buffer
    pipeline = Mock()
    pipeline.save_items.return_value = False
    buffer._pipelines = [pipeline]
    buffer.export_falied_times = setting.EXPORT_DATA_MAX_FAILED_TIMES
    buffer.put_item(Item(value=1))
    buffer.flush()
    assert buffer.export_falied_times == 11
    assert tools.send_msg.call_count == 1


def test_download_timeout_drops_transient_headers(monkeypatch):
    class Demo(BaseParser):
        def download_midware(self, request):
            request.headers = {"temporary": "xxx"}
            return request

    monkeypatch.setattr(Request, "get_response", Mock(side_effect=TimeoutError()))
    parser = Demo()
    control = ParserControl(Mock(), "demo", Mock(), Mock())
    control.add_parser(parser)
    request = Request("http://localhost/", parser_name=parser.name)
    control.deal_request(
        {"request_obj": request, "request_redis": str(request.to_dict)}
    )
    retry = control._request_buffer.put_request.call_args.args[0]
    assert retry.retry_times == 1
    assert retry.get_headers() == {}


def test_air_failed_example_terminates(monkeypatch):
    class Demo(BaseParser):
        def validate(self, request, response):
            return False

        def failed_request(self, request, response, e):
            yield request

    monkeypatch.setattr(
        Request, "get_response", Mock(return_value=Response.from_text("x"))
    )
    parser = Demo()
    buffer = Mock()
    control = AirSpiderParserControl(
        memory_db=Mock(), request_buffer=buffer, item_buffer=Mock()
    )
    control.add_parser(parser)
    request = Request("http://localhost/", parser_name=parser.name)
    for _ in range(3):
        buffer.reset_mock()
        control.deal_request(request)
        if not buffer.put_request.called:
            return
        request = buffer.put_request.call_args.args[0]
    assert not request.is_abandoned, "连续三次重新调度已放弃的同一请求"


def test_response_closed_if_driver_release_raises():
    response = Response.from_text("x")
    response.browser = Mock()
    response.close = Mock()
    request = Request()
    request.render_downloader = Mock()
    request.render_downloader.put_back.side_effect = RuntimeError("driver")
    control = ParserControl(Mock(), "demo", Mock(), Mock())
    # 此处只验证响应是否关闭。
    with suppress(RuntimeError):
        control._release_response(request, response)
    response.close.assert_called_once()


def test_replayed_validate_failure_can_retry(monkeypatch):
    from feapder.core.handle_failed_requests import HandleFailedRequests

    class Demo(BaseParser):
        def validate(self, request, response):
            return False

    monkeypatch.setattr(
        Request, "get_response", Mock(return_value=Response.from_text("x"))
    )
    buffer = Mock()
    parser = Demo()
    control = ParserControl(Mock(), "demo", buffer, Mock())
    control.add_parser(parser)
    request = Request("http://localhost/", parser_name=parser.name)
    control.deal_request(
        {"request_obj": request, "request_redis": str(request.to_dict)}
    )
    failed = buffer.put_failed_request.call_args.args[0].to_dict
    replay = HandleFailedRequests.__new__(HandleFailedRequests)
    replay.get_failed_requests = Mock(side_effect=[[failed], []])
    replay._request_buffer = Mock()
    replay.reput_failed_requests_to_requests()
    restored = replay._request_buffer.put_request.call_args.args[0]
    assert not restored.is_abandoned


def test_air_sync_abandon_stops(monkeypatch):
    class Demo(BaseParser):
        def validate(self, request, response):
            return False

        def failed_request(self, request, response, e):
            yield request

    monkeypatch.setattr(
        Request, "get_response", Mock(return_value=Response.from_text("x"))
    )
    parser = Demo()
    control = AirSpiderParserControl(
        memory_db=Mock(), request_buffer=Mock(), item_buffer=Mock()
    )
    control.add_parser(parser)
    request = Request("http://localhost/", parser_name=parser.name, request_sync=True)
    control.deal_request(request)
    Request.get_response.assert_called_once()


def _passthrough(request):
    return request


def test_module_middleware_round_trip():
    req = Request(download_midware=_passthrough)
    assert Request.from_dict(req.to_dict).download_midware is _passthrough
    req = Request(download_midware=[_passthrough, "named"])
    assert Request.from_dict(req.to_dict).download_midware == [_passthrough, "named"]
