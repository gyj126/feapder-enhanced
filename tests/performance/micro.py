"""真实缓冲区和领取逻辑的固定工作量基准，不启动轮询线程。"""

from __future__ import annotations

import multiprocessing
import time
from collections.abc import Iterator
from concurrent.futures import ProcessPoolExecutor
from time import perf_counter as now

from common import client, configure, quantiles

from feapder import BaseParser, Item, Request, setting
from feapder.buffer.item_buffer import ItemBuffer
from feapder.buffer.request_buffer import RequestBuffer
from feapder.core.collector import Collector
from feapder.core.parser_control import ParserControl
from feapder.utils import metrics


class Pages(BaseParser):
    """合成一页的可核对数据。"""

    def parse(self, request: Request, response: object) -> Iterator[Item]:
        """按请求索引派生唯一主键。"""
        for j in range(self.fanout):
            i = request.index * self.fanout + j
            yield Item(id=i, title=f"page-{i}")


class Rows:
    """记录确实到达 Pipeline 的主键和错误。"""

    def __init__(self):
        self.ids = []
        self.bad = 0

    def save_items(self, table: str, items: list[dict]) -> bool:
        """验证每个标题和 ID 的对应关系。"""
        for row in items:
            i = row["id"]
            self.ids.append(i)
            self.bad += row["title"] != f"page-{i}"
        return True


def checked(n: int, ids: list[int], elapsed: float, **extra) -> dict:
    """只用已交付的预期主键计算吞吐。"""
    unique = set(ids)
    actual = sum(0 <= i < n for i in unique)
    duplicates = len(ids) - len(unique)
    valid = (
        actual == n == len(ids) and not extra.get("bad") and not extra.get("remaining")
    )
    return dict(
        sent=n,
        actual=actual,
        missing=n - actual,
        duplicates=duplicates,
        valid=valid,
        bench_s=elapsed,
        rps=actual / elapsed,
        **extra,
    )


class Flow:
    """同步驱动发行包自己的入队、领取、解析、导出及确认。"""

    def __init__(self, key, fanout=1, spider=None):
        self.key = key
        self.queue = key + ":z_requests"
        self.r = client()
        self.parser = spider or Pages()
        self.collector = Collector(key)
        self.rows = Rows()
        if spider:
            self.requests = spider._request_buffer
            self.items = spider._item_buffer
        else:
            self.parser.fanout = fanout
            self.requests = RequestBuffer(key)
            self.items = ItemBuffer(key)
            self.items._pipelines = [self.rows]
        self.control = ParserControl(self.collector, key, self.requests, self.items)
        self.control.add_parser(self.parser)
        self.times = {k: [] for k in ("enqueue", "claim", "parse", "flush")}

    def push(self, start: int, end: int) -> None:
        """批量投放无网络请求。"""
        t = now()
        for i in range(start, end):
            self.requests.put_request(
                Request(
                    "http://localhost/page",
                    index=i,
                    parser_name=self.parser.name,
                    auto_request=False,
                )
            )
        self.requests.flush()
        self.times["enqueue"].append((now() - t) * 1000)

    def step(self, *, pool=None) -> int:
        """处理本次实际领到的整个批次。"""
        t = now()
        self.collector._Collector__input_data()
        n = self.collector._todo_requests.qsize()
        middle = now()
        if pool is None:
            for _ in range(n):
                self.control.deal_request(self.collector.get_request())
        else:
            records = (self.collector.get_request() for _ in range(n))
            list(pool.map(self.control.deal_request, records))
        end = now()
        self.items.flush()
        self.requests.flush()
        self.times["claim"].append((middle - t) * 1000)
        self.times["parse"].append((end - middle) * 1000)
        self.times["flush"].append((now() - end) * 1000)
        return n

    def drain(self, limit: int = 200, *, pool=None) -> int:
        """领取到空队列，遇到尚未到期的任务立即保留证据。"""
        for _ in range(limit):
            if not self.r.zcard(self.queue) or not self.step(pool=pool):
                break
        return self.r.zcard(self.queue)


def codec(c: dict) -> dict:
    """测量请求构造、字典编码及还原，单独检查复合字段。"""
    params = {
        "simple": {},
        "complex": {
            "params": {"tag": ["甲", "乙"], "page": 2},
            "data": {"abc": 1},
            "meta": {"group": [1, 2]},
        },
        "callback": {"callback": Pages().parse},
        "headers": {"headers": {"Accept": "text/html", "X-Trace": "demo"}},
        "cookies": {"cookies": {"id": "abc", "lang": "zh"}},
    }[c["label"]]
    n = c.get("n", 100000)
    expected = Request("http://localhost", index=0, **params).to_dict
    start = now()
    for i in range(n):
        obj = Request.from_dict(Request("http://localhost", index=i, **params).to_dict)
        if obj.index != i:
            raise ValueError("请求编号错误")
    elapsed = now() - start
    expected["index"] = n - 1
    return {
        "bench_s": elapsed,
        "rps": n / elapsed,
        "valid": obj.to_dict == expected,
        "actual": n,
        "missing": 0,
        "sent": n,
    }


def _points(c):
    if c["version"] == "1.9.3":
        import requests

        result = requests.get(
            f"http://127.0.0.1:{setting.INFLUXDB_PORT}/query",
            params={"db": "crawler", "q": f'SELECT * FROM "{c["prefix"]}" LIMIT 1'},
            timeout=10,
        )
        return bool(result.json()["results"][0].get("series"))
    from influxdb_client import InfluxDBClient

    with InfluxDBClient(
        url=setting.INFLUXDB_URL, token=setting.INFLUXDB_TOKEN, org=setting.INFLUXDB_ORG
    ) as db:
        tables = db.query_api().query(
            'from(bucket:"crawler") |> range(start:-30m) '
            f'|> filter(fn:(r) => r._measurement == "{c["prefix"]}") |> limit(n:1)'
        )
        return bool(tables)


def schedule(c: dict) -> dict:
    """重复整批调度并核验最终队列与可选监控落点。"""
    count = c.get("n", 50000)
    fanout = c.get("fanout", 1)
    size = min(c.get("chunk", 200), 2000 // fanout)
    setting.COLLECTOR_TASK_COUNT = size
    flow = Flow(c["prefix"], fanout)
    monitor = c.get("monitor")
    if monitor:
        options = {"influxdb_measurement": c["prefix"], "batch_size": 100}
        if c["version"] == "1.9.3":
            options.update(
                influxdb_user="xxx", influxdb_password="xxx", influxdb_udp_port=8089
            )
        metrics.init(**options)
    t = now()
    for i in range(0, count, size):
        flow.push(i, min(i + size, count))
        flow.step()
    if monitor:
        metrics.close()
    elapsed = now() - t
    result = checked(
        count * fanout,
        flow.rows.ids,
        elapsed,
        bad=flow.rows.bad,
        remaining=flow.r.zcard(flow.queue),
        latency_ms={k: quantiles(v) for k, v in flow.times.items()},
        phase_s={k: sum(v) / 1000 for k, v in flow.times.items()},
        chunk=size,
    )
    if monitor:
        result["points"] = _points(c)
        result["valid"] &= result["points"]
    return result


def dedup(c: dict) -> dict:
    """按确定性重复率分别走请求指纹和 Item 缓冲区。"""
    n = c.get("n", 10000)
    count = n * (100 - c["repeat"]) // 100
    kind = c["kind"]
    config = {"filter_type": 4}
    setting.REQUEST_FILTER_ENABLE = kind == "request"
    setting.ITEM_FILTER_ENABLE = kind == "item"
    setting.REQUEST_FILTER_SETTING = config.copy()
    setting.ITEM_FILTER_SETTING = config.copy()
    flow = Flow(c["prefix"])
    start = now()
    for j in range(n):
        idx = j % count
        if kind == "request":
            if not flow.requests.is_exist_request(Request(f"http://localhost/{idx}")):
                flow.rows.ids.append(idx)
        else:
            flow.items.put_item(Item(id=idx, title=f"page-{idx}"))
            if (j + 1) % 100 == 0:
                flow.items.flush()
    flow.items.flush()
    elapsed = now() - start
    return checked(
        count,
        flow.rows.ids,
        elapsed,
        inputs=n,
        input_rps=n / elapsed,
        bad=flow.rows.bad,
    )


def _consume(c, gate):
    configure(c)
    setting.COLLECTOR_TASK_COUNT = 200
    flow = Flow(c["prefix"])
    flow.r.ping()
    gate.wait(timeout=40)
    t = now()
    cpu = time.process_time()
    while flow.step():
        pass
    return {
        "ids": flow.rows.ids,
        "bad": flow.rows.bad,
        "begin": t,
        "end": now(),
        "cpu": time.process_time() - cpu,
    }


def scaling(c: dict) -> dict:
    """同时释放多个独立进程，核对共享队列各自实际交付的 ID。"""
    size = c.get("n", 50000)
    flow = Flow(c["prefix"])
    for i in range(0, size, 200):
        flow.push(i, min(i + 200, size))
    context = multiprocessing.get_context("spawn")
    workers = c["workers"]
    with (
        context.Manager() as manager,
        ProcessPoolExecutor(workers, mp_context=context) as pool,
    ):
        gate = manager.Barrier(workers)
        futures = [pool.submit(_consume, c, gate) for _ in range(workers)]
        rows = [f.result(timeout=100) for f in futures]
    elapsed = max(r["end"] for r in rows) - min(r["begin"] for r in rows)
    return checked(
        size,
        [i for r in rows for i in r["ids"]],
        elapsed,
        bad=sum(r["bad"] for r in rows),
        remaining=flow.r.zcard(flow.queue),
        worker_counts=[len(r["ids"]) for r in rows],
        worker_cpu_s=sum(r["cpu"] for r in rows),
    )
