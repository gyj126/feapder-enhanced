"""基于 InfluxDB 2.x 的打点监控。

模块级维护一个 MetricsEmitter 单例：先调用 init 初始化，再用 emit_* 打点，
结束时调用 close。feapder 爬虫会自动完成初始化与关闭。
"""

from __future__ import annotations

import atexit
import concurrent.futures
import json
import os
import queue
import random
import socket
import string
import threading
import time
from collections import Counter
from typing import Any, Union

import psutil
from influxdb_client import BucketRetentionRules, InfluxDBClient
from influxdb_client.client.write_api import SYNCHRONOUS
from influxdb_client.domain.write_precision import WritePrecision

from feapder import setting
from feapder.utils.log import log
from feapder.utils.tools import aio_wrap, ensure_float, ensure_int, get_localhost_ip

# 一个 InfluxDB 数据点：measurement、tags、fields、time
Point = dict[str, Any]
# InfluxDB 字段支持的值类型
FieldValue = Union[int, float, str, bool]

_inited_pid: int | None = None
# this thread should stop running in the forked process
_executor = concurrent.futures.ThreadPoolExecutor(
    max_workers=1, thread_name_prefix="metrics"
)


class MetricsEmitter:
    """在本地缓冲、聚合数据点，并按数量或时间间隔批量写入 InfluxDB。"""

    def __init__(
        self,
        influxdb: InfluxDBClient,
        *,
        bucket: str | None = None,
        org: str | None = None,
        batch_size: int = 10,
        max_timer_seq: int = 0,
        emit_interval: float = 10,
        ratio: float = 1.0,
        debug: bool = False,
        add_hostname: bool = False,
        max_points: int = 10240,
        default_tags: dict[str, str] | None = None,
    ) -> None:
        """初始化打点器。

        Args:
            influxdb: InfluxDB 2.x 客户端。
            bucket: 写入的 bucket。
            org: 所属 org。
            batch_size: 打点的批次大小。
            max_timer_seq: 每个时间间隔内最多收集多少个 timer 类型点，0 表示不限制。
            emit_interval: 最多等待多长时间（秒）必须打点。
            ratio: store 和 timer 类型的采样率，如 0.1 表示只保留 10% 的点。
            debug: 是否打印调试日志。
            add_hostname: 是否添加 hostname 作为 tag（已默认添加，保留以兼容旧参数）。
            max_points: 本地缓冲最多累计多少个点。
            default_tags: 所有点默认带上的 tag。
        """
        self.pending_points: queue.Queue[Point] = queue.Queue()
        self.batch_size = batch_size
        self.influxdb: InfluxDBClient = influxdb
        self.write_api = influxdb.write_api(write_options=SYNCHRONOUS)
        self.bucket = bucket
        self.org = org
        self.tagkv: dict[str, set[str]] = {}
        self.max_timer_seq = max_timer_seq
        self.lock = threading.RLock()
        self._closed = False
        self.hostname = get_localhost_ip() or socket.gethostname()
        self.last_emit_ts = time.time()  # 上次提交时间
        self.emit_interval = emit_interval  # 提交间隔
        self.max_points = max_points
        self.debug = debug
        self.add_hostname = add_hostname
        self.ratio = ratio
        self.default_tags = default_tags or {}
        # 由 init() 写入，用于识别同进程内不同参数的重复初始化
        self.init_signature: tuple | None = None
        self.process_tags = {
            "hostname": self.hostname,
            "pid": str(os.getpid()),
        }

    def define_tagkv(self, tagk: str, tagvs: list[str]) -> None:
        """限定某个 tag 的取值范围，打点时取值不在范围内会抛出 ValueError。

        Args:
            tagk: tag 名。
            tagvs: 允许的取值。
        """
        self.tagkv[tagk] = set(tagvs)

    def _point_tagset(self, p: Point) -> str:
        return f"{p['measurement']}-{sorted(p['tags'].items())}-{p['time']}"

    def _make_time_to_ns(self, _time: int) -> int:
        """把时间戳用随机数字补足到 19 位，伪装成纳秒级时间戳。"""
        time_len = len(str(_time))
        random_str = "".join(random.sample(string.digits, 19 - time_len))
        return int(str(_time) + random_str)

    def _accumulate_points(self, points: list[Point]) -> list[Point]:
        """对同一个 key 的点做聚合。

        - 对于 counter 类型，同一个 key 的值(_count)可以累加
        - 对于 store 类型，不做任何操作，influxdb 会自行覆盖
        - 对于 timer 类型，通过添加一个 _seq 值来区分每个不同的点
        """
        counters: dict[str, Point] = {}  # 临时保留 counter 类型的值
        timer_seqs: Counter[str] = Counter()  # 记录不同 key 的 timer 序列号
        new_points = []

        for point in points:
            point_type = point["tags"].get("_type", None)
            tagset = self._point_tagset(point)

            # counter 类型全部聚合，不做丢弃
            if point_type == "counter":
                if tagset not in counters:
                    counters[tagset] = point
                else:
                    counters[tagset]["fields"]["_count"] += point["fields"]["_count"]
            elif point_type == "timer":
                if self.max_timer_seq and timer_seqs[tagset] >= self.max_timer_seq:
                    continue
                # 掷一把骰子，如果足够幸运才打点
                if self.ratio < 1.0 and random.random() > self.ratio:
                    continue
                # 增加 _seq tag，以便区分不同的点
                point["tags"]["_seq"] = timer_seqs[tagset]
                point["time"] = self._make_time_to_ns(point["time"])
                timer_seqs[tagset] += 1
                new_points.append(point)
            else:
                if self.ratio < 1.0 and random.random() > self.ratio:
                    continue
                point["time"] = self._make_time_to_ns(point["time"])
                new_points.append(point)

        for point in counters.values():
            # 修改下counter类型的点的时间戳，补足19位, 伪装成纳秒级时间戳，
            # 防止influxdb对同一秒内的数据进行覆盖
            point["time"] = self._make_time_to_ns(point["time"])
            new_points.append(point)
        return new_points

    def _get_ready_emit(self, force: bool = False) -> list[Point]:
        """取出缓冲中的点，聚合后返回。"""
        if self.debug:
            log.info("got %s raw points", self.pending_points.qsize())

        # 从 pending 中读取点, 设定一个最大值，避免一直打点，一直获取
        points = []
        while len(points) < self.max_points or force:
            try:
                points.append(self.pending_points.get_nowait())
            except queue.Empty:
                break

        # 聚合点
        points = self._accumulate_points(points)

        if self.debug:
            log.info("got %s point", len(points))
            log.info(json.dumps(points, indent=4))

        return points

    def emit(self, point: Point | None = None, force: bool = False) -> None:
        """把点加入缓冲，达到数量或时间间隔时聚合并写入 InfluxDB。

        Args:
            point: 新的数据点。
            force: 是否强制提交缓冲中的全部点。
        """
        with self.lock:
            if self._closed:
                return
            if point:
                self.pending_points.put(point)

            # 判断是否需要提交点 1、数量 2、间隔 3、强力打点
            if not (
                force
                or self.pending_points.qsize() >= self.max_points
                or time.time() - self.last_emit_ts > self.emit_interval
            ):
                return

            points = self._get_ready_emit(force=force)

            if not points:
                return
            try:
                if self.bucket is None:
                    raise ValueError("MetricsEmitter 未指定 bucket，无法写入 InfluxDB")
                # influxdb-client 把 org 注解为 str = None、write_precision 默认值为
                # 字符串 'ns'，与运行时行为不符
                self.write_api.write(
                    bucket=self.bucket,
                    org=self.org,  # ty: ignore[invalid-argument-type]
                    record=points,
                    write_precision=WritePrecision.NS,  # ty: ignore[invalid-argument-type]
                )
            except Exception:
                log.exception("error writing points")

            self.last_emit_ts = time.time()

    def flush(self) -> None:
        """强制提交缓冲中的全部点。"""
        if self.debug:
            log.info("start draining points %s", self.pending_points.qsize())
        self.emit(force=True)

    def close(self) -> None:
        """提交剩余的点，并关闭 InfluxDB 客户端。"""
        with self.lock:
            if self._closed:
                return
            try:
                self.flush()
            finally:
                self._closed = True
                try:
                    self.write_api.close()
                finally:
                    self.influxdb.close()

    def make_point(
        self,
        measurement: str,
        tags: dict | None,
        fields: dict | None,
        timestamp: int | None = None,
    ) -> Point:
        """构造数据点，补上默认 tag 与进程 tag。

        Args:
            measurement: 存储的表。
            tags: tag 的字段和值。
            fields: field 的字段和值。
            timestamp: 秒级时间戳，默认为当前时间。

        Returns:
            数据点。

        Raises:
            ValueError: tag 取值不在 define_tagkv 限定的范围内。
        """
        assert measurement, "measurement can't be null"
        tags = tags.copy() if tags else {}
        for tagk, tagv in self.default_tags.items():
            tags.setdefault(tagk, tagv)
        for tagk, tagv in self.process_tags.items():
            tags.setdefault(tagk, tagv)
        fields = fields.copy() if fields else {}
        if timestamp is None:
            timestamp = int(time.time())
        # 兼容旧参数，默认已为所有指标添加 hostname。
        if self.add_hostname and "hostname" not in tags:
            tags["hostname"] = self.hostname
        point = {
            "measurement": measurement,
            "tags": tags,
            "fields": fields,
            "time": timestamp,
        }
        if self.tagkv:
            for tagk, tagv in tags.items():
                if tagv not in self.tagkv[tagk]:
                    raise ValueError("tag value = %s not in %s", tagv, self.tagkv[tagk])
        return point

    def get_counter_point(
        self,
        measurement: str,
        key: str | None = None,
        count: int = 1,
        tags: dict | None = None,
        timestamp: int | None = None,
    ) -> Point:
        """构造 counter 类型的点，同一 key 的计数在提交前会被累加。"""
        tags = tags.copy() if tags else {}
        if key is not None:
            tags["_key"] = key
        tags["_type"] = "counter"
        count = ensure_int(count)
        fields = {"_count": count}
        return self.make_point(measurement, tags, fields, timestamp=timestamp)

    def get_store_point(
        self,
        measurement: str,
        key: str | None = None,
        value: FieldValue = 0,
        tags: dict | None = None,
        timestamp: int | None = None,
    ) -> Point:
        """构造 store 类型的点，同一时间戳的值会被覆盖。"""
        tags = tags.copy() if tags else {}
        if key is not None:
            tags["_key"] = key
        tags["_type"] = "store"
        fields = {"_value": value}
        return self.make_point(measurement, tags, fields, timestamp=timestamp)

    def get_timer_point(
        self,
        measurement: str,
        key: str | None = None,
        duration: float = 0,
        tags: dict | None = None,
        timestamp: int | None = None,
    ) -> Point:
        """构造 timer 类型的点，每个点单独保留。"""
        tags = tags.copy() if tags else {}
        if key is not None:
            tags["_key"] = key
        tags["_type"] = "timer"
        fields = {"_duration": ensure_float(duration)}
        return self.make_point(measurement, tags, fields, timestamp=timestamp)

    def emit_any(self, *args: Any, **kwargs: Any) -> None:
        """用 make_point 构造点并打点。"""
        point = self.make_point(*args, **kwargs)
        self.emit(point)

    def emit_counter(self, *args: Any, **kwargs: Any) -> None:
        """用 get_counter_point 构造点并打点。"""
        point = self.get_counter_point(*args, **kwargs)
        self.emit(point)

    def emit_store(self, *args: Any, **kwargs: Any) -> None:
        """用 get_store_point 构造点并打点。"""
        point = self.get_store_point(*args, **kwargs)
        self.emit(point)

    def emit_timer(self, *args: Any, **kwargs: Any) -> None:
        """用 get_timer_point 构造点并打点。"""
        point = self.get_timer_point(*args, **kwargs)
        self.emit(point)


_emitter: MetricsEmitter | None = None
_measurement: str | None = None


def _duration_to_seconds(duration: str | int | None) -> int:
    """把 180d / 24h / 30m / 60s / 2w 形式的保留时长转换为秒，0 表示永久保留。"""
    if not duration:
        return 0
    if str(duration) == "0":
        return 0
    units = {"s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800}
    unit = str(duration)[-1].lower()
    if unit not in units:
        raise ValueError(f"invalid retention duration: {duration}")
    return int(str(duration)[:-1]) * units[unit]


def init(
    *,
    influxdb_url: str | None = None,
    influxdb_token: str | None = None,
    influxdb_org: str | None = None,
    influxdb_bucket: str | None = None,
    influxdb_measurement: str | None = None,
    bucket_retention_duration: str | int = "180d",
    emit_interval: float = 10,
    batch_size: int = 100,
    debug: bool = False,
    timeout: int = 22000,
    **kwargs: Any,
) -> None:
    """初始化打点监控，未传的连接参数使用 setting 中的值。

    同一进程只初始化一次，重复调用时参数不同会记录警告并忽略；缺少连接
    必需项时跳过初始化，此后的打点调用不做任何操作。

    Args:
        influxdb_url: InfluxDB 2.x 地址，如 ``http://localhost:8086``。
        influxdb_token: 访问令牌。
        influxdb_org: 所属组织。
        influxdb_bucket: 写入的 bucket，不存在时自动创建。
        influxdb_measurement: 存储的表，也可以在打点时指定。
        bucket_retention_duration: bucket 保留时长，如 180d，0 表示永久。
        emit_interval: 打点最大间隔（秒）。
        batch_size: 打点的批次大小。
        debug: 是否开启调试日志。
        timeout: 与 InfluxDB 建立连接的超时时间，单位毫秒。
        **kwargs: 透传给 MetricsEmitter 的参数。
    """
    global _inited_pid, _emitter, _measurement

    influxdb_url = influxdb_url or setting.INFLUXDB_URL
    influxdb_token = influxdb_token or setting.INFLUXDB_TOKEN
    influxdb_org = influxdb_org or setting.INFLUXDB_ORG
    influxdb_bucket = influxdb_bucket or setting.INFLUXDB_BUCKET
    measurement = influxdb_measurement or setting.INFLUXDB_MEASUREMENT
    init_signature = (
        influxdb_url,
        influxdb_token,
        influxdb_org,
        influxdb_bucket,
        measurement,
        bucket_retention_duration,
        emit_interval,
        batch_size,
        debug,
        timeout,
        repr(sorted(kwargs.items())),
    )
    if _emitter is not None and _inited_pid == os.getpid():
        if _emitter.init_signature != init_signature:
            log.warning(
                "metrics already initialized in current process, new init args "
                "will be ignored"
            )
        return

    # 校验连接必需项, 缺失则跳过初始化
    if not (influxdb_url and influxdb_token and influxdb_org and influxdb_bucket):
        return

    influxdb_client = InfluxDBClient(
        url=influxdb_url,
        token=influxdb_token,
        org=influxdb_org,
        timeout=timeout,
    )
    # 自动创建 bucket（含保留策略）, 等价于 1.x 的自动建库 + 保留策略
    # 注: 若 token 无 bucket 管理权限, 创建会失败, 此时假定 bucket 已存在并继续写入
    try:
        buckets_api = influxdb_client.buckets_api()
        if not buckets_api.find_bucket_by_name(influxdb_bucket):
            retention_seconds = _duration_to_seconds(bucket_retention_duration)
            retention_rules = None
            if retention_seconds:
                retention_rules = BucketRetentionRules(
                    type="expire",
                    every_seconds=retention_seconds,
                )
            buckets_api.create_bucket(
                bucket_name=influxdb_bucket,
                retention_rules=retention_rules,
                org=influxdb_org,
            )
    except Exception as e:
        log.warning("自动创建 bucket 失败, 将假定 bucket 已存在: %s", e)

    ready = False
    try:
        _emitter = MetricsEmitter(
            influxdb_client,
            bucket=influxdb_bucket,
            org=influxdb_org,
            debug=debug,
            batch_size=batch_size,
            emit_interval=emit_interval,
            **kwargs,
        )
        ready = True
    finally:
        if not ready:
            influxdb_client.close()
    _emitter.init_signature = init_signature
    _inited_pid = os.getpid()
    _measurement = measurement
    log.info("metrics init successfully")


def emit_any(
    tags: dict,
    fields: dict,
    *,
    classify: str = "",
    measurement: str | None = None,
    timestamp: int | None = None,
) -> None:
    """原生打点，不做额外处理。

    Args:
        tags: tag 的字段和值。
        fields: field 的字段和值。
        classify: 点的类别。
        measurement: 存储的表。
        timestamp: 秒级时间戳，默认为当前时间。
    """
    if not _emitter:
        return

    tags = tags or {}
    tags["_classify"] = classify
    measurement = measurement or _measurement
    _emitter.emit_any(measurement, tags, fields, timestamp)


def emit_counter(
    key: str | None = None,
    count: int = 1,
    *,
    classify: str = "",
    tags: dict | None = None,
    measurement: str | None = None,
    timestamp: int | None = None,
) -> None:
    """聚合打点，一段时间内同一 key 的点数求和后打一个点。

    Args:
        key: 与点绑定的 key。
        count: 点数。
        classify: 点的类别。
        tags: tag 的字段和值。
        measurement: 存储的表。
        timestamp: 秒级时间戳，默认为当前时间。
    """
    if not _emitter:
        return

    tags = tags or {}
    tags["_classify"] = classify
    measurement = measurement or _measurement
    _emitter.emit_counter(measurement, key, count, tags, timestamp)


def emit_timer(
    key: str | None = None,
    duration: float = 0,
    *,
    classify: str = "",
    tags: dict | None = None,
    measurement: str | None = None,
    timestamp: int | None = None,
) -> None:
    """时长打点，用于监控运行耗时等，每个 duration 一个点，不会被覆盖。

    Args:
        key: 与点绑定的 key。
        duration: 时长（秒）。
        classify: 点的类别。
        tags: tag 的字段和值。
        measurement: 存储的表。
        timestamp: 秒级时间戳，默认为当前时间。
    """
    if not _emitter:
        return

    tags = tags or {}
    tags["_classify"] = classify
    measurement = measurement or _measurement
    _emitter.emit_timer(measurement, key, duration, tags, timestamp)


def emit_store(
    key: str | None = None,
    value: FieldValue = 0,
    *,
    classify: str = "",
    tags: dict | None = None,
    measurement: str | None = None,
    timestamp: int | None = None,
) -> None:
    """快照打点，同一时间戳的值会被覆盖。

    Args:
        key: 与点绑定的 key。
        value: 点的值。
        classify: 点的类别。
        tags: tag 的字段和值。
        measurement: 存储的表。
        timestamp: 秒级时间戳，默认为当前时间。
    """
    if not _emitter:
        return

    tags = tags or {}
    tags["_classify"] = classify
    measurement = measurement or _measurement
    _emitter.emit_store(measurement, key, value, tags, timestamp)


def flush() -> None:
    """强制把缓冲中的点写入 InfluxDB。"""
    if not _emitter:
        return
    _emitter.flush()


def close() -> None:
    """关闭并清空打点器，允许同一爬虫在同进程内重新初始化。"""
    global _emitter, _inited_pid, _measurement
    if not _emitter:
        return
    emitter = _emitter
    _emitter = None
    _inited_pid = None
    _measurement = None
    emitter.close()


atexit.register(close)


class SpiderStatusReporter(threading.Thread):
    """周期上报爬虫运行状态：心跳 heartbeat、内存 memory（MB）。"""

    def __init__(self, interval: float = 10) -> None:
        """初始化上报线程。

        Args:
            interval: 上报间隔（秒）。

        Raises:
            ValueError: interval 不大于 0。
        """
        if interval <= 0:
            raise ValueError("interval must be greater than 0")
        super().__init__(daemon=True)
        self._interval = interval
        self._stop_event = threading.Event()
        self._process = psutil.Process(os.getpid())

    def run(self) -> None:
        """按间隔上报心跳与内存，直到 stop 被调用。"""
        while not self._stop_event.is_set():
            try:
                emit_store(
                    "heartbeat",
                    int(time.time()),
                    classify="runtime",
                )
                memory = round(self._process.memory_info().rss / 1024 / 1024)
                emit_store("memory", memory, classify="runtime")
            except Exception as e:
                log.error("运行状态打点异常: %s", e)
            self._stop_event.wait(self._interval)

    def stop(self) -> None:
        """停止上报。"""
        self._stop_event.set()


# 协程打点
aemit_counter = aio_wrap(executor=_executor)(emit_counter)
aemit_store = aio_wrap(executor=_executor)(emit_store)
aemit_timer = aio_wrap(executor=_executor)(emit_timer)
