import time
import types

import pytest

import feapder.setting as setting
import feapder.utils.tools as tools
from feapder.buffer.item_buffer import ItemBuffer
from feapder.core import scheduler as scheduler_module
from feapder.core.parser_control import ParserControl
from feapder.core.scheduler import HEARTBEAT_TIME_KEY, Scheduler
from feapder.core.spiders.spider import DebugSpider, Spider
from feapder.network.item import Item
from feapder.network.request import Request
from feapder.network.response import Response
from feapder.pipelines import BasePipeline

pytestmark = pytest.mark.integration

REDIS_KEY = "core_spider"


class CollectPipeline(BasePipeline):
    def __init__(self):
        self.items = []

    def save_items(self, table, items):
        self.items.extend(items)
        return True


@pytest.fixture
def pipeline(monkeypatch, redis_db):
    pipeline = CollectPipeline()
    settings = {
        "ITEM_PIPELINES": [],
        "ITEM_FILTER_ENABLE": False,
        "REQUEST_FILTER_ENABLE": False,
        "SPIDER_SLEEP_TIME": 0,
        "SPIDER_THREAD_COUNT": 1,
        "COLLECTOR_TASK_COUNT": 32,
        "SPIDER_MAX_RETRY_TIMES": 1,
        "KEEP_ALIVE": False,
        "DELETE_KEYS": [],
        "RETRY_FAILED_REQUESTS": False,
        "RETRY_FAILED_ITEMS": False,
        "SAVE_FAILED_REQUEST": True,
        "RESPONSE_CACHED_ENABLE": False,
        "RESPONSE_CACHED_USED": False,
        "ITEM_UPLOAD_INTERVAL": 0.05,
        "REQUEST_LOST_TIMEOUT": 600,
        "REQUEST_FILTER_SETTING": setting.REQUEST_FILTER_SETTING,
        "PROXY_ENABLE": setting.PROXY_ENABLE,
        "OSS_UPLOAD_TABLES": getattr(setting, "OSS_UPLOAD_TABLES", ()),
    }
    for key, value in settings.items():
        monkeypatch.setattr(setting, key, value, raising=False)
    monkeypatch.setattr(Scheduler, "__custom_setting__", {})
    monkeypatch.setattr(ItemBuffer, "load_pipelines", lambda self: [pipeline])
    monkeypatch.setattr(tools, "delay_time", lambda seconds=60: time.sleep(0.05))
    monkeypatch.setattr(
        scheduler_module,
        "time",
        types.SimpleNamespace(time=time.time, sleep=lambda seconds: time.sleep(0.05)),
    )
    monkeypatch.setattr(Request, "render_downloader", None)
    monkeypatch.setattr(Request, "cached_redis_key", None)
    monkeypatch.setattr(
        Request,
        "get_response",
        lambda self, save_cached=False: Response.from_text(
            f"<title>{self.url}</title>", url=self.url
        ),
    )
    for name in ("_success_task_count", "_failed_task_count", "_total_task_count"):
        monkeypatch.setattr(ParserControl, name, 0)
    return pipeline


class DemoSpider(Spider):
    def start_requests(self):
        for i in range(2):
            yield Request(f"https://example.com/{i}")

    def parse(self, request, response):
        yield Item(table_name="demo", title=response.xpath("//title/text()").get())


def test_spider_runs_to_completion(pipeline, redis_db):
    spider = DemoSpider(redis_key=REDIS_KEY, thread_count=1)

    spider.run()

    titles = sorted(item["title"] for item in pipeline.items)
    assert titles == ["https://example.com/0", "https://example.com/1"]
    assert redis_db.zget_count(f"{REDIS_KEY}:z_requests") == 0
    # 非常驻爬虫结束时清理运行状态表
    assert redis_db.hgetall(f"{REDIS_KEY}:h_spider_status") == {}
    assert ParserControl.get_task_status_count() == (0, 2, 2)


def test_start_monitor_task_only_distributes(pipeline, redis_db):
    spider = DemoSpider(redis_key=REDIS_KEY)

    spider.start_monitor_task()

    assert redis_db.zget_count(f"{REDIS_KEY}:z_requests") == 2
    assert redis_db.hexists(f"{REDIS_KEY}:h_spider_status", "spider_start_time")
    assert pipeline.items == []


def test_start_monitor_task_skips_when_backlog(pipeline, redis_db):
    redis_db.zadd(f"{REDIS_KEY}:z_requests", str(Request("https://x").to_dict), 300)
    spider = DemoSpider(redis_key=REDIS_KEY)

    spider.start_monitor_task()

    assert redis_db.zget_count(f"{REDIS_KEY}:z_requests") == 1


def test_distribute_task_without_requests_marks_not_task(pipeline, redis_db):
    spider = DemoSpider(redis_key=REDIS_KEY)
    spider.start_requests = list
    spider._parsers.append(spider)

    spider.distribute_task()

    assert spider._is_show_not_task is True
    assert spider._is_distributed_task is False


@pytest.fixture
def restore_debug_spider():
    # to_DebugSpider 会改写 DebugSpider 的基类与类名
    bases, name = DebugSpider.__bases__, DebugSpider.__name__
    yield
    DebugSpider.__bases__ = bases
    DebugSpider.__name__ = name


def test_debug_spider_runs_single_request(
    pipeline, redis_db, monkeypatch, restore_debug_spider
):
    for key in DebugSpider.__debug_custom_setting__:
        monkeypatch.setattr(setting, key, getattr(setting, key, None), raising=False)
    monkeypatch.setattr(
        DebugSpider,
        "__debug_custom_setting__",
        dict(DebugSpider.__debug_custom_setting__),
    )

    with pytest.warns(Warning, match="debug模式"):
        spider = DemoSpider.to_DebugSpider(
            request=Request("https://example.com/debug"), redis_key=REDIS_KEY
        )
    spider.run()

    assert spider._redis_key == f"{REDIS_KEY}_debug"
    assert [item["title"] for item in pipeline.items] == ["https://example.com/debug"]
    assert redis_db.getkeys(f"{REDIS_KEY}_debug*") == []


def test_delete_tables_with_real_redis(pipeline, redis_db):
    scheduler = Scheduler(redis_key=REDIS_KEY)
    redis_db.zadd(f"{REDIS_KEY}:z_requests", "a", 1)
    redis_db.hset(f"{REDIS_KEY}:h_spider_status", "k", "v")
    redis_db.hset("other:h_spider_status", "k", "v")

    scheduler.delete_tables(":z_*")
    assert redis_db.getkeys(f"{REDIS_KEY}*") == [f"{REDIS_KEY}:h_spider_status"]

    scheduler.delete_tables(True)
    assert redis_db.getkeys(f"{REDIS_KEY}*") == []
    assert redis_db.hget("other:h_spider_status", "k") == "v"


@pytest.mark.parametrize(
    ("heartbeat_offset", "alive"), [(None, False), (2, True), (30, False)]
)
def test_have_alive_spider(pipeline, redis_db, heartbeat_offset, alive):
    scheduler = Scheduler(redis_key=REDIS_KEY)
    if heartbeat_offset is not None:
        redis_db.hset(
            f"{REDIS_KEY}:h_spider_status",
            HEARTBEAT_TIME_KEY,
            int(time.time()) - heartbeat_offset,
        )

    assert scheduler.have_alive_spider() is alive


def test_heartbeat_writes_status_until_stopped(pipeline, redis_db):
    scheduler = Scheduler(redis_key=REDIS_KEY)
    scheduler._redisdb.hset = _stop_after_first_hset(scheduler, scheduler._redisdb.hset)

    scheduler.heartbeat()

    heartbeat = redis_db.hget(f"{REDIS_KEY}:h_spider_status", HEARTBEAT_TIME_KEY)
    assert abs(int(heartbeat) - time.time()) < 5


def _stop_after_first_hset(scheduler, hset):
    def wrapper(*args, **kwargs):
        result = hset(*args, **kwargs)
        scheduler.heartbeat_stop()
        return result

    return wrapper


def test_reset_task_moves_lost_requests_back_when_spider_alive(pipeline, redis_db):
    table = f"{REDIS_KEY}:z_requests"
    lost = str(Request("https://example.com/lost").to_dict)
    redis_db.zadd(table, lost, int(time.time()) + 300)
    redis_db.hset(f"{REDIS_KEY}:h_spider_status", HEARTBEAT_TIME_KEY, int(time.time()))

    Scheduler(redis_key=REDIS_KEY)

    assert redis_db._redis.zscore(table, lost) == 300


def test_reset_task_keeps_lost_requests_without_alive_spider(pipeline, redis_db):
    table = f"{REDIS_KEY}:z_requests"
    lost = str(Request("https://example.com/lost").to_dict)
    score = int(time.time()) + 300
    redis_db.zadd(table, lost, score)

    Scheduler(redis_key=REDIS_KEY)

    assert redis_db._redis.zscore(table, lost) == score


def test_is_reach_next_spider_time_with_real_redis(pipeline, redis_db):
    scheduler = Scheduler(redis_key=REDIS_KEY, batch_interval=1)

    assert scheduler.is_reach_next_spider_time() is True
    scheduler.record_end_time()
    assert scheduler.is_reach_next_spider_time() is False
