"""FileSpider 在真实 Redis 上的进度记账、结果组装与收尾清理集成测试。"""

from __future__ import annotations

import pytest

from feapder.core.spiders.file_spider import FileSpider, FileTaskStats
from feapder.network.item import Item
from feapder.network.request import Request
from feapder.utils.perfect_dict import PerfectDict

pytestmark = pytest.mark.integration

REDIS_KEY = "file_flow_test"
PROGRESS_KEY = f"{REDIS_KEY}:h_file_progress:1"
RESULT_KEY = f"{REDIS_KEY}:h_file_result:1"
DUP_KEY = f"{REDIS_KEY}:h_file_dup:1"


class FakeBuffer:
    def __init__(self):
        self.requests = []
        self.items = []

    def put_request(self, request):
        self.requests.append(request)

    def put_item(self, item):
        self.items.append(item)

    def get_items_count(self):
        return len(self.items)

    def flush(self):
        return None


class FakeResponse:
    url = "https://cdn.example.com/x"

    def iter_content(self, chunk_size=None):
        return iter([b"data"])


class FlowSpider(FileSpider):
    def __init__(self, redis_db, produced):
        """跳过调度器初始化，只接入真实 Redis 与 Lua 脚本。"""
        self._redis_key = REDIS_KEY
        self._redisdb = redis_db
        self._save_dir = "/tmp/feapder"
        self._file_dedup = None
        self._dedup_key_overridden = False
        self._request_buffer = FakeBuffer()
        self._item_buffer = FakeBuffer()
        self._lua_record_and_check_sha = redis_db._redis.script_load(
            self._LUA_RECORD_AND_CHECK
        )
        self._produced = produced
        self.done_calls = []
        self.failed_calls = []

    def start_requests(self, task):
        yield from self._produced

    def process_file(self, request, response):
        return None

    def on_file_failed(self, request, error):
        self.failed_calls.append(request.index)

    def on_task_all_done(self, task, result, stats):
        self.done_calls.append((result, stats))
        yield Item(task_id=task.id)


def init_progress(redis_db, total, run_id="rid"):
    redis_db._redis.hset(
        PROGRESS_KEY,
        mapping={
            "total": total,
            "success": 0,
            "fail": 0,
            "skipped": 0,
            "dup": 0,
            "run_id": run_id,
        },
    )


def record(spider, field, index, value="", run_id="rid"):
    return spider.record_and_check_done(
        PROGRESS_KEY, RESULT_KEY, field, str(index), value, run_id
    )


def test_lua_counts_idempotently_and_reports_done_once(redis_db):
    spider = FlowSpider(redis_db, [])
    init_progress(redis_db, total=2)

    assert record(spider, "success", 0, "a") == (0, 2, 1, 0, 0, 0)
    assert record(spider, "success", 0, "b") == (0, 2, 1, 0, 0, 0)
    assert record(spider, "fail", 1) == (1, 2, 1, 1, 0, 0)
    assert record(spider, "fail", 1) == (0, 2, 1, 1, 0, 0)
    assert redis_db._redis.hgetall(RESULT_KEY) == {"0": "a", "1": ""}
    assert 0 < redis_db._redis.ttl(RESULT_KEY) <= 86400


@pytest.mark.parametrize(
    ("init", "run_id"),
    [(False, "rid"), (True, "other")],
)
def test_lua_rejects_stale_callbacks(redis_db, init, run_id):
    spider = FlowSpider(redis_db, [])
    if init:
        init_progress(redis_db, total=1)

    assert record(spider, "success", 0, "a", run_id=run_id) == (-1, 0, 0, 0, 0, 0)
    assert redis_db._redis.exists(RESULT_KEY) == 0


def test_record_reloads_script_after_flush(redis_db):
    spider = FlowSpider(redis_db, [])
    init_progress(redis_db, total=1)
    redis_db._redis.script_flush()

    assert record(spider, "success", 0, "a") == (1, 1, 1, 0, 0, 0)


def test_full_flow_assembles_results_with_dup_and_cleans_up(redis_db):
    task = PerfectDict(_dict={"id": 1})
    produced = [
        Request("https://cdn.example.com/a.pdf", is_file_download=True),
        Request("https://cdn.example.com/b.pdf", is_file_download=True),
        Request("https://cdn.example.com/a.pdf", is_file_download=True),
        Request(""),
    ]
    spider = FlowSpider(redis_db, produced)
    for request in produced:
        request.callback = spider.save_file

    spider._dispatch_one_task(spider, task)

    first, second = spider._request_buffer.requests
    assert (first.index, second.index) == (0, 1)
    assert redis_db._redis.hgetall(DUP_KEY) == {"2": "0"}
    assert redis_db._redis.hget(PROGRESS_KEY, "skipped") == "1"

    assert list(spider.save_file(first, FakeResponse())) == []
    produced_done = list(spider.failed_request(second, None, Exception("timeout")))

    assert spider.failed_calls == [1]
    result, stats = spider.done_calls[0]
    assert result == [first.file_path, None, first.file_path, None]
    assert stats == FileTaskStats(success=1, fail=1, skipped=1, dup=1, total=4)
    item, cleanup, original = produced_done
    assert isinstance(item, Item)
    assert original is second
    cleanup()
    assert redis_db._redis.exists(PROGRESS_KEY, RESULT_KEY, DUP_KEY) == 0


def test_all_skipped_task_finishes_at_dispatch(redis_db):
    task = PerfectDict(_dict={"id": 1})
    spider = FlowSpider(redis_db, [Request(" ")])

    spider._dispatch_one_task(spider, task)

    assert spider.done_calls == [([None], FileTaskStats(skipped=1, total=1))]
    assert spider._request_buffer.requests == []
    assert redis_db._redis.exists(PROGRESS_KEY, RESULT_KEY, DUP_KEY) == 0
