"""使用发行包的真实 Spider 线程和 Pipeline，对账后报告有效吞吐。"""

from __future__ import annotations

import time
from collections import Counter
from collections.abc import Iterator
from time import perf_counter as now

from common import Sampler, client, delta, latency, mysql_counts, quantiles, sql

from feapder import AirSpider, Item, Request, Spider
from feapder.network.response import Response
from feapder.pipelines.mysql_pipeline import MysqlPipeline


class Meter:
    """跟踪供给、入库和状态确认。"""

    def __init__(self, c: dict) -> None:
        """创建本轮的校验表和计数器。"""
        self.cfg = c
        self.air = c["case"] == "P03"
        self.store = c["case"] not in ("P03", "P04")
        self.db = sql()
        self.prefix = c["prefix"]
        self.queue = self.prefix + ":z_requests"
        self.r = client()
        self.latencies = {
            k: latency()
            for k in ("queue", "http", "parse", "commit", "delivery", "ack")
        }
        self.sent = 0
        self.mark = Counter()
        self.received = bytearray()
        self.pending = {}
        self.sampled = {}
        self.sampler_db = sql()
        self.first = None
        self.last = None
        self.values = Counter()
        self.writer = MysqlPipeline() if self.store else None
        if self.store:
            with self.db.cursor() as cur:
                cur.execute(
                    f"CREATE TABLE {self.prefix} (id BIGINT PRIMARY KEY, "
                    "title varchar(40) NOT NULL) ENGINE=InnoDB"
                )

    def start(self) -> None:
        """在首次派发时启动稳态计时。"""
        self.start_time = now()
        self.measure = self.start_time + self.cfg["warm"]
        self.finish = self.measure + self.cfg["seconds"]

    def feed(self, spider: Spider | AirSpider) -> Iterator[Request]:
        """在在途请求上限内持续供给页面。"""
        c = self.cfg
        self.start()
        cap = max(32, c["threads"] * 5)
        chunk = min(100, max(4, cap // 4))
        while now() < self.finish:
            if self.sent - self.values["parsed"] >= cap:
                time.sleep(0.005)
                continue
            for _ in range(chunk):
                index = self.sent
                port = (
                    c["ports"][index % len(c["ports"])] if "ports" in c else c["http"]
                )
                url = (
                    f"http://127.0.0.1:{port}/page/{c['size']}/{c['delay']}/"
                    f"{index}/{c.get('errors', 0)}/{self.prefix}"
                )
                req = Request(url, seq=index, born=now(), parser_name=spider.name)
                if index % 50 == 0 and not self.air:
                    self.pending[index] = (str(req.to_dict), req.born)
                self.sent += 1
                yield req
            if not self.air:
                spider._request_buffer.flush()

    def parse(self, request: Request, response: Response) -> Iterator[Item]:
        """核对 HTTP 状态和业务键后产出数据。"""
        t = now()
        if response.status_code != 200:
            self.values["errors"] += 1
            raise RuntimeError("local retry")
        title = response.xpath("//title/text()").get()
        index = request.seq
        if title != f"page-{index:09d}":
            raise ValueError("标题错误")
        self.latencies["parse"].append((now() - t) * 1000)
        self.latencies["http"].append((t - request.dequeued) * 1000)
        self.latencies["queue"].append((request.dequeued - request.born) * 1000)
        self.values["parsed"] += 1
        if self.measure <= t < self.finish:
            self.mark["pages"] += 1
        if index % 50 == 0:
            self.sampled[index] = request.born
        item = Item(id=index, title=title)
        item.table_name = self.prefix
        yield item

    def save_items(self, table: str, items: list[dict]) -> bool:
        """仅在真实 Pipeline 成功返回后登记交付。"""
        start = now()
        if self.writer and not self.writer.save_items(table, items):
            self.values["pipeline_error"] += 1
            return False
        end = now()
        self.first = self.first or end
        self.last = end
        self.latencies["commit"].append((end - start) * 1000)
        self.values["attempts"] += len(items)
        self.values["commits"] += 1
        for row in items:
            idx = row["id"]
            if idx >= len(self.received):
                self.received.extend(bytes(idx - len(self.received) + 1))
            if self.received[idx]:
                self.values["duplicates"] += 1
                continue
            self.received[idx] = 1
            self.values["rows"] += 1
            if self.measure <= end < self.finish:
                self.mark["rows"] += 1
            if idx % 50 == 0 and idx in self.sampled:
                self.latencies["delivery"].append((end - self.sampled.pop(idx)) * 1000)
        return True

    def close(self) -> None:
        """关闭当前写入器。"""
        if self.writer:
            self.writer.close()

    def check_ack(self) -> None:
        """抽查已经落库的请求是否仍在队列。"""
        sample = [
            (i, k, t)
            for i, (k, t) in self.pending.copy().items()
            if i < len(self.received) and self.received[i]
        ]
        if sample:
            pipe = self.r.pipeline(transaction=False)
            for _, k, _ in sample:
                pipe.zscore(self.queue, k)
            for (i, _, birth), score in zip(sample, pipe.execute()):
                if score is None:
                    self.latencies["ack"].append((now() - birth) * 1000)
                    self.pending.pop(i)

    def snapshot(self) -> dict:
        """汇总当前连接和队列积压。"""
        self.check_ack()
        if hasattr(self, "finish") and now() > self.finish + 10:
            self.values["eligible"] = self.r.zcount(self.queue, "-inf", time.time())
        with self.sampler_db.cursor() as cur:
            cur.execute("SHOW GLOBAL STATUS LIKE 'Threads_connected'")
            connections = int(cur.fetchone()[1])
        return {
            "sql_clients": connections,
            **self.values,
            "sent": self.sent,
            "backlog": self.r.zcard(self.queue),
            "clients": self.r.info("clients")["connected_clients"],
        }

    def verify(self) -> int:
        """核对主键范围和标题，销毁临时表。"""
        count = sum(self.received)
        if self.store:
            with self.db.cursor() as cur:
                cur.execute(
                    f"SELECT count(*),sum(title!=concat('page-',lpad(id,9,'0'))"
                    f" OR id>=%s OR id<0) FROM {self.prefix}",
                    (self.sent,),
                )
                count, bad = cur.fetchone()
                self.values["wrong"] = int(bad or 0)
                cur.execute(f"DROP TABLE {self.prefix}")
        self.db.close()
        self.sampler_db.close()
        return count

    def result(self) -> dict:
        """汇总稳态计数以及排空后的核对结果。"""
        self.check_ack()
        count = self.verify()
        bad = self.sent - count + self.values["wrong"]
        pending = self.r.zcard(self.queue)
        failures = self.r.zcard(self.prefix + ":z_failed_requests")
        duration = self.cfg["seconds"]
        return dict(
            sent=self.sent,
            actual=count,
            missing=bad,
            remaining=pending,
            failed=failures,
            valid=self.sent > 0
            and not (bad or pending or failures or self.values["duplicates"]),
            injected_pct=self.cfg.get("errors", 0),
            rps=self.mark["rows"] / duration,
            parsed_rps=self.mark["pages"] / duration,
            steady_rows=self.mark["rows"],
            first_s=(self.first or now()) - self.start_time,
            last_s=(self.last or now()) - self.start_time,
            latency_ms={k: quantiles(v) for k, v in self.latencies.items()},
            **self.values,
        )


class Pages:
    """两种爬虫复用相同的页面逻辑。"""

    def start_requests(self) -> Iterator[Request]:
        """使用统一流量控制。"""
        yield from self.meter.feed(self)

    def download_midware(self, request: Request) -> Request:
        """标记网络开始时间。"""
        request.dequeued = now()
        return request

    def parse(self, request: Request, response: Response) -> Iterator[Item]:
        """把响应交给同一套校验逻辑。"""
        yield from self.meter.parse(request, response)


class LocalSpider(Pages, Spider):
    """本地分布式负载。"""


class LocalAir(Pages, AirSpider):
    """本地内存负载。"""


def run(c: dict) -> dict:
    """运行真实爬虫直到队列排空并核对产物。"""
    m = Meter(c)
    spider = LocalAir() if m.air else LocalSpider(redis_key=m.prefix, wait_lock=False)
    spider.meter = m
    spider._item_buffer._pipelines = [m]
    sampler = Sampler(m.prefix, m.snapshot)
    before = mysql_counts(m.db)
    sampler.start()
    spider.run()
    stats = sampler.finish()
    stats["sql"] = delta(before, mysql_counts(m.db))
    return {**stats, **m.result()}
