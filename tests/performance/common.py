"""基准环境、资源采样和分位数。"""

from __future__ import annotations

import gc
import json
import threading
import time
from collections import deque
from collections.abc import Callable, Iterable
from pathlib import Path
from time import perf_counter as now

import psutil
import pymysql
import redis

from feapder import setting
from feapder.utils.log import log


def configure(c: dict) -> None:
    """为当前工作进程设置本机服务和统一性能参数。"""
    lab = json.loads(Path("lab.json").read_text())
    rp, mp, k2p, kp, k1p = lab["ports"]
    setting.REDISDB_IP_PORTS = f"127.0.0.1:{rp}"
    setting.REDISDB_DB = 0
    setting.REDISDB_USER_PASS = None
    setting.MYSQL_IP = "127.0.0.1"
    setting.MYSQL_PORT = mp
    setting.MYSQL_USER_NAME = "root"
    setting.MYSQL_USER_PASS = lab["secret"]
    setting.MYSQL_DB = "feapder_test"
    setting.KAFKA_BOOTSTRAP_SERVERS = f"127.0.0.1:{kp}"
    setting.PROXY_ENABLE = False
    setting.RANDOM_HEADERS = False
    setting.LOG_LEVEL = "ERROR"
    setting.REQUEST_FILTER_ENABLE = False
    setting.ITEM_FILTER_ENABLE = False
    setting.RESPONSE_CACHED_ENABLE = False
    setting.RESPONSE_CACHED_USED = False
    setting.SPIDER_THREAD_COUNT = c.get("threads", 32)
    setting.COLLECTOR_TASK_COUNT = c.get("take", 32)
    setting.ITEM_UPLOAD_BATCH_MAX_SIZE = c.get("batch", 1000)
    setting.USE_SESSION = c.get("session", True)
    setting.ITEM_PIPELINES = []
    setting.INFLUXDB_URL = f"http://127.0.0.1:{k2p}"
    setting.INFLUXDB_HOST = "127.0.0.1" if c.get("monitor") else None
    setting.INFLUXDB_PORT = k1p
    setting.INFLUXDB_DATABASE = "crawler"
    setting.INFLUXDB_DB = "crawler"
    setting.INFLUXDB_TOKEN = lab["secret"] if c.get("monitor") else None
    setting.INFLUXDB_ORG = "feapder"
    setting.INFLUXDB_BUCKET = "crawler"
    log.setLevel("ERROR")


def sql() -> pymysql.connections.Connection:
    """打开专用的校验连接。"""
    return pymysql.connect(
        host=setting.MYSQL_IP,
        port=setting.MYSQL_PORT,
        user="root",
        password=setting.MYSQL_USER_PASS,
        database=setting.MYSQL_DB,
        autocommit=True,
    )


def client() -> redis.Redis:
    """连接本轮独立的 Redis。"""
    return redis.Redis(
        host="127.0.0.1",
        port=int(setting.REDISDB_IP_PORTS.split(":")[1]),
        decode_responses=True,
    )


def quantiles(values: Iterable[float]) -> dict[str, float]:
    """返回采样值的三个最近秩分位数。"""
    data = sorted(values)
    if not data:
        return {}
    return {
        f"p{p}": round(data[round((len(data) - 1) * p / 100)], 4) for p in (50, 95, 99)
    }


def counters(r: redis.Redis) -> dict:
    """一次性采集 Redis 单调计数器。"""
    info = r.info()
    return {
        k: info[k]
        for k in (
            "total_commands_processed",
            "total_net_input_bytes",
            "total_net_output_bytes",
            "used_cpu_sys",
            "used_cpu_user",
        )
    }


def delta(a: dict, b: dict) -> dict:
    """计算两个采样时刻的差值。"""
    return {k: round(b[k] - v, 5) for k, v in a.items()}


def mysql_counts(db: pymysql.connections.Connection) -> dict[str, int]:
    """读取独占实例的提交与写操作计数。"""
    with db.cursor() as cur:
        cur.execute(
            "SHOW GLOBAL STATUS WHERE Variable_name IN "
            "('Com_insert','Com_update','Com_commit','Com_replace','Bytes_received')"
        )
        return {k: int(v) for k, v in cur.fetchall()}


def gc_count() -> int:
    """统计各代垃圾回收总次数。"""
    return sum(g["collections"] for g in gc.get_stats())


class Sampler:
    """按进程收集资源并增量落盘。"""

    def __init__(self, prefix: str, callback: Callable[[], dict] | None = None) -> None:
        """记录前缀和额外采样函数。"""
        self.prefix = prefix
        self.proc = psutil.Process()
        self.r = client()
        self.callback = callback
        self.series = []
        self.stop = threading.Event()
        self.worker = threading.Thread(target=self.sample, daemon=True)

    def start(self) -> None:
        """保存初值后启动后台采样。"""
        self.initial = counters(self.r)
        self.proc.cpu_percent()
        self.cpu = time.process_time()
        self.gc = gc_count()
        self.t0 = now()
        self.worker.start()

    def sample(self) -> None:
        """按周期记录进程信息和队列深度。"""
        with Path(f"{self.prefix}.samples").open("w") as stream:
            while not self.stop.is_set():
                row = {
                    "t": round(now() - self.t0, 3),
                    "cpu": self.proc.cpu_percent(),
                    "rss": round(self.proc.memory_info().rss / 2**20, 3),
                    "fds": self.proc.num_fds(),
                    "threads": self.proc.num_threads(),
                }
                if self.callback:
                    row.update(self.callback())
                self.series.append(row)
                print(json.dumps(row), file=stream, flush=True)
                self.stop.wait(1 if self.callback else 0.15)

    def finish(self) -> dict:
        """终止采样，计算进程和 Redis 增量。"""
        elapsed = now() - self.t0
        cpu = time.process_time() - self.cpu
        self.stop.set()
        self.worker.join()
        return {
            "wall_s": elapsed,
            "cpu_s": cpu,
            "cpu_pct": 100 * cpu / elapsed,
            "peak_cpu": max((x["cpu"] for x in self.series if x["t"] > 0.1), default=0),
            "peak_rss": max(
                [self.proc.memory_info().rss / 2**20] + [x["rss"] for x in self.series]
            ),
            "gc": gc_count() - self.gc,
            "redis": delta(self.initial, counters(self.r)),
        }


def latency() -> deque[float]:
    """限制长测延迟样本的保留数量。"""
    return deque(maxlen=50000)
