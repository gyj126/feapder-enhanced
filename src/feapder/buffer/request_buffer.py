"""request 管理器，负责缓冲添加到数据库中的 request。

Created on 2018-06-19 17:17
---------
@author: Boris
@email: boris_liu@foxmail.com
"""

from __future__ import annotations

import collections
import threading
from collections.abc import Callable
from typing import TYPE_CHECKING, ClassVar

import feapder.setting as setting
import feapder.utils.tools as tools
from feapder.db.memorydb import MemoryDB
from feapder.db.redisdb import RedisDB
from feapder.dedup import Dedup
from feapder.utils.log import log

if TYPE_CHECKING:
    from feapder.network.request import Request

MAX_URL_COUNT = 1000  # 缓存中最大request数


class AirSpiderRequestBuffer:
    """AirSpider 的 request 缓冲，去重后直接放入任务队列。"""

    dedup: ClassVar[Dedup | None] = None

    def __init__(
        self, db: MemoryDB | RedisDB | None = None, dedup_name: str | None = None
    ) -> None:
        """初始化缓冲，并在开启 request 去重时创建类级共享的去重器。

        Args:
            db: 存放 request 的数据库，默认为新建的 MemoryDB。
            dedup_name: 去重器名称，REQUEST_FILTER_SETTING 未指定 name 且不是
                BloomFilter 时使用。
        """
        self._db = db or MemoryDB()

        if not self.__class__.dedup and setting.REQUEST_FILTER_ENABLE:
            if setting.REQUEST_FILTER_SETTING.get(
                "filter_type"
            ) == Dedup.BloomFilter or setting.REQUEST_FILTER_SETTING.get("name"):
                self.__class__.dedup = Dedup(
                    to_md5=False, **setting.REQUEST_FILTER_SETTING
                )
            else:
                self.__class__.dedup = Dedup(
                    to_md5=False, name=dedup_name, **setting.REQUEST_FILTER_SETTING
                )

    def is_exist_request(self, request: Request) -> bool:
        """判断 request 是否重复，未重复时会将其记入去重库。

        Args:
            request: 待判断的请求。

        Returns:
            需要去重且已存在时为 True。
        """
        if (
            request.filter_repeat
            and setting.REQUEST_FILTER_ENABLE
            and not self.__class__.dedup.add(request.fingerprint)
        ):
            log.debug("request已存在  url = %s", request.url)
            return True
        return False

    def put_request(self, request: Request, ignore_max_size: bool = True) -> None:
        """去重后将 request 放入数据库。

        Args:
            request: 请求。
            ignore_max_size: 是否忽略队列最大长度限制。
        """
        if self.is_exist_request(request):
            return
        self._db.add(request, ignore_max_size=ignore_max_size)


class RequestBuffer(AirSpiderRequestBuffer, threading.Thread):
    """分布式爬虫的 request 缓冲，由后台线程批量写入 Redis。"""

    # 父类 _db 是 MemoryDB | RedisDB，本类只使用 RedisDB。
    _db: RedisDB
    # CPython Thread.__init__ 创建，类型存根未声明。clear 后线程可再次 start。
    _started: threading.Event

    def __init__(self, redis_key: str) -> None:
        """初始化缓冲并连接 Redis。

        Args:
            redis_key: 爬虫的 redis key，用于拼接任务表名与去重器名称。
        """
        AirSpiderRequestBuffer.__init__(self, db=RedisDB(), dedup_name=redis_key)
        threading.Thread.__init__(self)

        self._thread_stop = False
        self._is_adding_to_db = False

        self._requests_deque: collections.deque[Request | Callable[[], object]] = (
            collections.deque()
        )
        self._del_requests_deque: collections.deque[str] = collections.deque()

        self._table_request = setting.TAB_REQUESTS.format(redis_key=redis_key)
        self._table_failed_request = setting.TAB_FAILED_REQUESTS.format(
            redis_key=redis_key
        )

    def run(self) -> None:
        """循环将缓冲中的 request 写入 Redis，直到调用 stop。"""
        self._thread_stop = False
        while not self._thread_stop:
            try:
                self.__add_request_to_db()
            except Exception as e:
                log.exception(e)

            tools.delay_time(1)

    def stop(self) -> None:
        """停止后台写入循环。"""
        self._thread_stop = True
        self._started.clear()

    def put_request(  # ty: ignore[incompatible-method-override] Redis 缓冲额外接收入库后执行的回调
        self, request: Request | Callable[[], object]
    ) -> None:
        """将 request 或回调放入缓冲，超过最大缓存数时立即写入 Redis。

        Args:
            request: 请求，或在本批 request 入库后执行的回调。
        """
        self._requests_deque.append(request)

        if self.get_requests_count() > MAX_URL_COUNT:  # 超过最大缓存，主动调用
            self.flush()

    def put_del_request(self, request: str) -> None:
        """登记需要从任务表中删除的已完成 request。

        Args:
            request: 任务表中 request 的原始字符串。
        """
        self._del_requests_deque.append(request)

    def put_failed_request(self, request: Request, table: str | None = None) -> None:
        """将失败的 request 写入失败表，出错时只记录日志。

        Args:
            request: 失败的请求。
            table: 失败表名，默认为该爬虫的失败 request 表。
        """
        try:
            request_dict = request.to_dict
            self._db.zadd(
                table or self._table_failed_request, request_dict, request.priority
            )
        except Exception as e:
            log.exception(e)

    def flush(self) -> None:
        """立即将缓冲中的 request 写入 Redis，出错时只记录日志。"""
        try:
            self.__add_request_to_db()
        except Exception as e:
            log.exception(e)

    def get_requests_count(self) -> int:
        """返回缓冲中待写入的 request 数量。"""
        return len(self._requests_deque)

    def is_adding_to_db(self) -> bool:
        """返回是否正在写入 Redis。"""
        return self._is_adding_to_db

    def __add_request_to_db(self) -> None:
        request_list = []
        prioritys: list[float] = []
        callbacks = []

        while self._requests_deque:
            request = self._requests_deque.popleft()
            self._is_adding_to_db = True

            if callable(request):
                # 函数
                # 注意：应该考虑闭包情况。闭包情况可写成
                # def test(xxx = xxx):
                #     # TODO 业务逻辑 使用 xxx
                # 这么写不会导致xxx为循环结束后的最后一个值
                callbacks.append(request)
                continue

            priority = request.priority

            # 如果需要去重并且库中已重复 则continue
            if self.is_exist_request(request):
                continue
            request_list.append(str(request.to_dict))
            prioritys.append(priority)

            if len(request_list) > MAX_URL_COUNT:
                self._db.zadd(self._table_request, request_list, prioritys)
                request_list = []
                prioritys = []

        # 入库
        if request_list:
            self._db.zadd(self._table_request, request_list, prioritys)

        for callback in callbacks:
            try:
                callback()
            except Exception as e:
                log.exception(e)

        self._delete_done_requests(request_list)
        self._is_adding_to_db = False

    def _delete_done_requests(self, just_added: list[str]) -> None:
        """从 Redis 中删除已完成的 request。

        Args:
            just_added: 本轮最后一批刚写入的 request，避免把它们误删。
        """
        if not self._del_requests_deque:
            return

        request_done_list = []
        while self._del_requests_deque:
            request_done_list.append(self._del_requests_deque.popleft())

        request_done_list = list(set(request_done_list) - set(just_added))
        if request_done_list:
            self._db.zrem(self._table_request, request_done_list)
