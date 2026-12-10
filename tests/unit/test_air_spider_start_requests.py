from unittest.mock import Mock

import pytest

import feapder
from feapder.core.spiders.air_spider import AirSpider


def make_spider(cls):
    spider = cls.__new__(cls)
    spider._request_buffer = Mock()
    return spider


def test_distribute_task_without_start_requests_adds_nothing():
    spider = make_spider(AirSpider)

    spider.distribute_task()

    spider._request_buffer.put_request.assert_not_called()


def test_distribute_task_puts_yielded_requests():
    class DemoSpider(AirSpider):
        def start_requests(self):
            yield feapder.Request("https://example.com")

    spider = make_spider(DemoSpider)

    spider.distribute_task()

    request = spider._request_buffer.put_request.call_args.args[0]
    assert request.url == "https://example.com"
    assert request.parser_name == "DemoSpider"


def test_distribute_task_rejects_non_request():
    class DemoSpider(AirSpider):
        def start_requests(self):
            yield "not a request"

    with pytest.raises(ValueError, match="仅支持 yield Request"):
        make_spider(DemoSpider).distribute_task()
