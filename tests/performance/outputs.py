"""仅在两个增强发行包中导入的文件与 Kafka 实测。"""

from __future__ import annotations

import hashlib
from collections.abc import Iterator
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter as now
from time import sleep
from unittest.mock import Mock

from common import quantiles
from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from micro import Flow, checked

from feapder import FileSpider, KafkaItem, Request, setting
from feapder.buffer.item_buffer import ItemBuffer
from feapder.core.spiders.file_spider import FileTaskStats
from feapder.network.response import Response
from feapder.pipelines.kafka_pipeline import KafkaPipeline
from feapder.utils.perfect_dict import PerfectDict


class Downloads(FileSpider):
    """从本机接口或直链取得相同大小的文件。"""

    def __init__(self, c, folder):
        key = c["prefix"]
        super().__init__(
            redis_key=key,
            task_table=key + "tasks",
            task_keys=["id"],
            save_dir=folder,
            task_table_type="redis",
            use_mysql=False,
            file_dedup="redis" if c["label"] == "cache" else None,
        )
        self._is_more_parsers = False
        self._parsers = [self]
        self.cfg = c
        self.base = f"http://127.0.0.1:{c['http']}"
        self.done = []
        self.downloads = 0

    def start_requests(self, task: PerfectDict) -> Iterator[Request]:
        """每个文件由独立的槽位跟踪。"""
        for i in range(self.cfg["n"]):
            location = f"/{self.cfg['size']}/0/{i}/0/{self.cfg['prefix']}"
            if self.cfg["label"] == "resolve":
                yield Request(self.base + "/resolve" + location, callback=self.resolve)
            else:
                yield self.download_request(task, self.base + "/file" + location)

    def resolve(self, request: Request, response: Response) -> Iterator[Request]:
        """将接口返回的相对路径转成直链。"""
        yield self.download_request(request.task, self.base + response.text)

    def file_path(self, request: Request) -> str:
        """返回专属临时目录下的槽位路径。"""
        return str(Path(self._save_dir) / str(request.index))

    def process_file(self, request: Request, response: Response) -> bool | None:
        """只统计真正收到响应的文件，命中缓存也会调用 on_file_downloaded。"""
        self.downloads += 1
        return super().process_file(request, response)

    def on_task_all_done(
        self, task: PerfectDict, result: list[str | None], stats: FileTaskStats
    ) -> None:
        """保存收尾结果供独立对账。"""
        self.done.append((result, stats))


def files(c: dict) -> dict:
    """文件关闭并完成任务后按槽位校验 SHA-256。"""
    n = c["n"]
    cache = c["label"] == "cache"
    expected = hashlib.sha256(b"x" * c["size"]).digest()
    with TemporaryDirectory() as folder:
        spider = Downloads(c, folder)
        flow = Flow(c["prefix"], spider=spider)
        if cache:
            spider.distribute_task([(1,)])
            flow.drain()
            spider.done.clear()
            spider.downloads = 0
        start = now()
        spider.distribute_task([(2,)])
        remaining = flow.drain()
        elapsed = now() - start
        ids = []
        bad = int(len(spider.done) != 1 or spider.downloads != (0 if cache else n))
        for paths, stats in spider.done:
            bad += stats.total != sum(stats[:4]) or stats.success != n
            for i, path in enumerate(paths):
                if (
                    path
                    and Path(path).is_file()
                    and hashlib.sha256(Path(path).read_bytes()).digest() == expected
                ):
                    ids.append(i)
    return checked(
        n,
        ids,
        elapsed,
        bad=bad,
        remaining=remaining,
        downloads=spider.downloads,
        mib_s=0 if cache else c["size"] * len(ids) / 2**20 / elapsed,
    )


def _ready(client, topics):
    for _ in range(100):
        info = client.list_topics(timeout=5).topics
        if all(
            t in info and 0 in info[t].partitions and info[t].partitions[0].leader >= 0
            for t in topics
        ):
            return
        sleep(0.05)
    raise TimeoutError("本机 Kafka 未完成分区初始化")


def _create(topics):
    setting.KAFKA_PRODUCER_CONFIG = {
        **setting.KAFKA_PRODUCER_CONFIG,
        "broker.address.family": "v4",
    }
    config = {
        "bootstrap.servers": setting.KAFKA_BOOTSTRAP_SERVERS,
        "broker.address.family": "v4",
    }
    admin = AdminClient(config)
    for future in admin.create_topics([NewTopic(t, 1, 1) for t in topics]).values():
        future.result(timeout=15)
    consumer = Consumer(
        {
            **config,
            "group.id": topics[0],
            "enable.auto.commit": False,
            "fetch.wait.max.ms": 30,
        }
    )
    _ready(consumer, topics)
    consumer.assign([TopicPartition(t, 0, 0) for t in topics])
    return consumer


class Sender(KafkaPipeline):
    """在真实 flush 边界记录每个批次的耗时和返回值。"""

    def __init__(self):
        super().__init__()
        self.lat = []
        self.errors = 0

    def save_items(self, table: str, items: list[dict]) -> bool:
        """将结果原样传回框架。"""
        t = now()
        ok = super().save_items(table, items)
        self.lat.append((now() - t) * 1000)
        self.errors += not ok
        return ok


def _consume(consumer, topics, payload):
    ids = []
    bad = 0
    count = sum(
        consumer.get_watermark_offsets(TopicPartition(t, 0), timeout=5)[1]
        for t in topics
    )
    deadline = now() + 10
    while len(ids) < count and now() < deadline:
        msg = consumer.poll(0.25)
        if msg is None or msg.error():
            continue
        idx = int(msg.key())
        ids.append(idx)
        bad += msg.topic() != topics[idx % len(topics)] or msg.value() != payload
    return {"ids": ids, "bad": bad, "produced": count}


def kafka(c: dict) -> dict:
    """从 KafkaItem 至真实回执，计时后再核对 Broker 和消费者。"""
    n = c["n"]
    key = c["prefix"]
    names = ["news", "NEWS"] if c.get("multi") else ["news"]
    if c.get("distinct"):
        names = ["news", "sports"]
    topics = [name + key for name in names]
    consumer = _create(topics)
    sink = Sender()
    _ready(sink.producer, topics)
    buf = ItemBuffer(key)
    buf._pipelines = [sink]
    payload = b"x" * c["size"]
    try:
        t = now()
        for i in range(n):
            item = KafkaItem(value=payload, key=str(i))
            item.topic_name = topics[i % len(topics)]
            buf.put_item(item)
            if (i + 1) % c.get("chunk", 100) == 0:
                buf.flush()
        buf.flush()
        elapsed = now() - t
        actual = _consume(consumer, topics, payload)
    finally:
        sink.close()
        consumer.close()
    actual["bad"] += sink.errors + abs(actual["produced"] - n)
    return checked(
        n, elapsed=elapsed, latency_ms={"commit": quantiles(sink.lat)}, **actual
    )


def lost_receipt(c: dict) -> dict:
    """在真实投递成功后对客户端注入 flush 结果未知并重发。"""
    name = c["prefix"]
    consumer = _create([name])
    sender = KafkaPipeline()
    proxy = Mock(wraps=sender.producer)
    sink = KafkaPipeline()
    sink._producer = proxy

    def lost(*args, **kwargs):
        assert sender.producer.flush(*args, **kwargs) == 0
        return 1

    proxy.flush.side_effect = lost
    row = [{"key": "0", "value": b"ok"}]
    try:
        start = now()
        reported = sink.save_items(name, row)
        ok = sender.save_items(name, row)
        elapsed = now() - start
        result = _consume(consumer, [name], b"ok")
    finally:
        sender.close()
        consumer.close()
    return {
        "actual": len(set(result["ids"])),
        "duplicates": len(result["ids"]) - 1,
        "valid": not reported and ok and result["ids"] == [0, 0] and not result["bad"],
        "recovery_s": elapsed,
        "false_ack": bool(reported),
    }
