import time
from unittest.mock import Mock

import pytest

import feapder.setting as setting
import feapder.utils.tools as tools
from feapder.buffer.item_buffer import ItemBuffer
from feapder.core.parser_control import AirSpiderParserControl
from feapder.core.spiders.air_spider import AirSpider
from feapder.network.item import Item
from feapder.network.request import Request
from feapder.network.response import Response
from feapder.pipelines import BasePipeline


class CollectPipeline(BasePipeline):
    def __init__(self):
        self.items = []

    def save_items(self, table, items):
        self.items.extend(items)
        return True


@pytest.fixture
def pipeline(monkeypatch):
    pipeline = CollectPipeline()
    monkeypatch.setattr(setting, "ITEM_PIPELINES", [])
    monkeypatch.setattr(setting, "ITEM_FILTER_ENABLE", False)
    monkeypatch.setattr(setting, "REQUEST_FILTER_ENABLE", False)
    monkeypatch.setattr(setting, "SPIDER_SLEEP_TIME", 0)
    monkeypatch.setattr(setting, "SPIDER_THREAD_COUNT", 1)
    monkeypatch.setattr(setting, "SPIDER_MAX_RETRY_TIMES", 1)
    monkeypatch.setattr(setting, "RESPONSE_CACHED_ENABLE", False)
    monkeypatch.setattr(setting, "RESPONSE_CACHED_USED", False)
    monkeypatch.setattr(setting, "ITEM_UPLOAD_INTERVAL", 0.05)
    monkeypatch.setattr(ItemBuffer, "load_pipelines", lambda self: [pipeline])
    monkeypatch.setattr(tools, "delay_time", lambda seconds=60: time.sleep(0.05))
    monkeypatch.setattr(Request, "render_downloader", None)
    monkeypatch.setattr(
        Request,
        "get_response",
        lambda self, save_cached=False: Response.from_text(
            f"<title>{self.url}</title>", url=self.url
        ),
    )
    for name in ("_success_task_count", "_failed_task_count", "_total_task_count"):
        monkeypatch.setattr(AirSpiderParserControl, name, 0)
    return pipeline


class ListSpider(AirSpider):
    def __init__(self, thread_count=None):
        super().__init__(thread_count=thread_count)
        self.callbacks = []

    def start_callback(self):
        self.callbacks.append("start")

    def end_callback(self):
        self.callbacks.append("end")

    def start_requests(self):
        yield Request("https://example.com/list")

    def parse(self, request, response):
        for i in range(2):
            yield Request(f"https://example.com/detail/{i}", callback=self.parse_detail)

    def parse_detail(self, request, response):
        yield Item(table_name="detail", title=response.xpath("//title/text()").get())


def test_air_spider_runs_to_completion(pipeline):
    spider = ListSpider(thread_count=2)

    spider.run()

    titles = sorted(item["title"] for item in pipeline.items)
    assert titles == ["https://example.com/detail/0", "https://example.com/detail/1"]
    assert spider.callbacks == ["start", "end"]
    assert AirSpiderParserControl.get_task_status_count() == (0, 3, 3)
    assert spider.all_thread_is_done() is True


def test_air_spider_stop_spider_ends_run(pipeline):
    spider = ListSpider(thread_count=1)
    spider.stop_spider()

    spider.run()

    assert spider.callbacks == ["start", "end"]


def test_distribute_task_rejects_non_request(pipeline):
    spider = ListSpider()
    spider.start_requests = lambda: [Item(title="x")]

    with pytest.raises(ValueError, match="仅支持 yield Request"):
        spider.distribute_task()


def test_distribute_task_sets_parser_name(pipeline):
    spider = ListSpider()
    spider._request_buffer = Mock()

    spider.distribute_task()

    (request,), _ = spider._request_buffer.put_request.call_args
    assert request.parser_name == "ListSpider"


def test_custom_setting_and_thread_count_are_applied(pipeline, monkeypatch):
    monkeypatch.setattr(
        ListSpider, "__custom_setting__", {"SPIDER_MAX_RETRY_TIMES": 7}, raising=False
    )

    spider = ListSpider(thread_count=3)

    assert spider._thread_count == 3
    assert setting.SPIDER_THREAD_COUNT == 3
    assert setting.SPIDER_MAX_RETRY_TIMES == 7


def test_join_returns_when_not_started(pipeline):
    assert ListSpider().join() is None
