"""request 管理：从 redis 任务表中拉取待抓取的请求。

Created on 2016-12-23 11:24
@author: Boris
@email: boris_liu@foxmail.com
"""

from __future__ import annotations

import threading
import time
from pickle import UnpicklingError
from queue import Empty, Queue
from time import time as now
from typing import TYPE_CHECKING

from feapder import _scope
from feapder.db.redisdb import RedisDB
from feapder.network.request import Request
from feapder.utils.log import log
from feapder.utils.records import parse_record

if TYPE_CHECKING:
    from typing import TypedDict

    class RequestDict(TypedDict):
        """待处理的请求及其在 redis 任务表中的原始字符串。"""

        request_obj: Request
        # 同步请求不在任务表中，为 None
        request_redis: str | None
        lease: float


class Collector(threading.Thread):
    """后台线程，按批从 redis 任务表中取出到期的请求放入本地队列。"""

    # CPython Thread.__init__ 创建，类型存根未声明。clear 后线程可再次 start。
    _started: threading.Event

    def __init__(self, redis_key: str) -> None:
        """初始化收集器。

        Args:
            redis_key: 爬虫的 redis key，用于拼接任务表名。
        """
        super().__init__()
        self._db = RedisDB()

        self._runtime_settings = _scope.current()
        self._thread_stop = False

        self._todo_requests = Queue(maxsize=_scope.current().COLLECTOR_TASK_COUNT)
        self._tab_requests = _scope.current().TAB_REQUESTS.format(redis_key=redis_key)
        self._is_collector_task = False

    @_scope.isolated
    def run(self) -> None:
        """循环拉取请求，直到调用 stop。"""
        self._thread_stop = False
        while not self._thread_stop:
            try:
                self.__input_data()
            except Exception as e:
                log.exception(e)
                time.sleep(0.1)

            self._is_collector_task = False

    def stop(self) -> None:
        """停止拉取循环。"""
        self._thread_stop = True
        self._started.clear()

    def __input_data(self) -> None:
        if (
            _scope.current().COLLECTOR_TASK_COUNT / _scope.current().SPIDER_THREAD_COUNT
            > 1
            and (
                self._todo_requests.qsize() > _scope.current().SPIDER_THREAD_COUNT
                or self._todo_requests.qsize() >= self._todo_requests.maxsize
            )
        ):
            time.sleep(0.1)
            return

        current_timestamp = now()
        lease = current_timestamp + _scope.current().REQUEST_LOST_TIMEOUT

        # 返回领取时写入的精确分数，后续确认须在 Redis 内部核对此值。
        requests_list = self._db.zrangebyscore_set_score(
            self._tab_requests,
            priority_min="-inf",
            priority_max=current_timestamp,
            score=lease,
            count=_scope.current().COLLECTOR_TASK_COUNT,
        )

        if requests_list:
            self._is_collector_task = True
            # 存request
            self.__put_requests(requests_list, lease)
        else:
            time.sleep(0.1)

    def __put_requests(self, requests_list: list[str], lease: float) -> None:
        for request in requests_list:
            try:
                record = parse_record(request)
                record.pop("__feapder_export_retry__", None)
                request_dict = {
                    "lease": lease,
                    "request_obj": Request.from_dict(record),
                    "request_redis": request,
                }
            except (
                ValueError,
                TypeError,
                KeyError,
                AttributeError,
                ImportError,
                EOFError,
                UnpicklingError,
            ) as error:
                log.error(
                    "队列记录解析失败，原文仍在 %s，错误类型 %s",
                    self._tab_requests,
                    type(error).__name__,
                )
                continue

            self._todo_requests.put(request_dict)

    def get_request(self) -> RequestDict | None:
        """从本地队列取出一个请求，最多等待 1 秒。

        Returns:
            ``{"request_obj": Request, "request_redis": 原始字符串}``；
            队列为空时返回 None。
        """
        try:
            return self._todo_requests.get(timeout=1)
        except Empty:
            return None

    def get_requests_count(self) -> int:
        """返回待处理的请求数，本地队列为空时返回 redis 任务表中的数量。"""
        return (
            self._todo_requests.qsize() or self._db.zget_count(self._tab_requests) or 0
        )

    def is_collector_task(self) -> bool:
        """返回本轮是否拉取到了请求。"""
        return self._is_collector_task
