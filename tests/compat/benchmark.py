"""只在独立测试 Redis 上运行，比较合成页面的主键、内容、吞吐、内存与命令数。"""

from __future__ import annotations

import gc
import hashlib
import json
import os
import tempfile
import time
import uuid
from pathlib import Path

import psutil

from feapder import BaseParser, FileSpider, Item, Request, Response, setting
from feapder.buffer.item_buffer import ItemBuffer
from feapder.buffer.request_buffer import RequestBuffer
from feapder.core.collector import Collector
from feapder.core.parser_control import ParserControl
from feapder.db.redisdb import RedisDB
from feapder.utils.log import log


class Pages(BaseParser):
    def parse(self, request, response):
        yield Item(id=request.index, title=f"page-{request.index}")


class Rows:
    def __init__(self):
        self.rows = {}

    def save_items(self, table, items):
        for row in items:
            assert row["id"] not in self.rows
            self.rows[row["id"]] = row["title"]
        return True


def run(size):
    key = "benchmark_" + uuid.uuid4().hex
    redis = RedisDB()
    client = redis.get_redis_obj()
    parser = Pages()
    queue = key + ":z_requests"
    collector = Collector(key)
    requests = RequestBuffer(key)
    items = ItemBuffer(key)
    sink = Rows()
    items._pipelines = [sink]
    control = ParserControl(collector, key, requests, items)
    control.add_parser(parser)
    page_count = 200
    process = psutil.Process()
    peak = process.memory_info().rss
    before = client.info("stats")["total_commands_processed"]
    start = time.perf_counter()
    for offset in range(0, size, page_count):
        for i in range(offset, offset + page_count):
            requests.put_request(
                Request(
                    "http://localhost/page",
                    index=i,
                    parser_name=parser.name,
                    auto_request=False,
                )
            )
        requests.flush()
        collector._Collector__input_data()
        for _ in range(page_count):
            control.deal_request(collector.get_request())
        items.flush()
        requests.flush()
        peak = max(peak, process.memory_info().rss)
    elapsed = time.perf_counter() - start
    ops = client.info("stats")["total_commands_processed"] - before
    assert not client.exists(queue)
    assert sink.rows == {i: f"page-{i}" for i in range(size)}
    return {
        "requests_per_second": round(size / elapsed),
        "rss_mib": round(peak / 2**20, 1),
        "commands": ops,
        "duplicates": size - len(sink.rows),
    }


def files():
    spider = FileSpider.__new__(FileSpider)
    with tempfile.TemporaryDirectory() as folder:
        for index in range(12):
            target = Path(folder) / f"report-{index}"
            content = f"document-{index}"
            response = Response.from_text(content)
            try:
                spider.process_file(Request(file_path=str(target)), response)
            finally:
                response.close()
            assert (
                hashlib.sha256(target.read_bytes()).digest()
                == hashlib.sha256(content.encode()).digest()
            )


if __name__ == "__main__":
    port = int(os.environ["FEAPDER_TEST_REDIS_PORT"])
    setting.REDISDB_IP_PORTS = f"localhost:{port}"
    setting.REDISDB_USER_PASS = None
    setting.REDISDB_DB = 0
    setting.ITEM_FILTER_ENABLE = False
    setting.REQUEST_FILTER_ENABLE = False
    setting.ITEM_PIPELINES = []
    setting.COLLECTOR_TASK_COUNT = 200
    setting.SPIDER_SLEEP_TIME = 0
    setting.RESPONSE_CACHED_ENABLE = False
    log.setLevel("ERROR")
    files()
    run(200)
    for _ in range(5):
        gc.collect()
        print(json.dumps(run(4000)), flush=True)
