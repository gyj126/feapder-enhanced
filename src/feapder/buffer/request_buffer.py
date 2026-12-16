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
from typing import TYPE_CHECKING, ClassVar, NamedTuple

from redis.exceptions import RedisError

import feapder.utils.tools as tools
from feapder import _scope
from feapder.buffer.delivery import Delivery, current_delivery
from feapder.db.memorydb import MemoryDB
from feapder.db.redisdb import RedisDB
from feapder.dedup import Dedup
from feapder.utils.log import log
from feapder.utils.records import parse_record

if TYPE_CHECKING:
    from feapder.network.request import Request

MAX_URL_COUNT = 1000  # 缓存中最大request数


_MATCH_LEASES = """
local members={}
for i=1,#ARGV,2 do members[#members+1]=ARGV[i] end
local scores=redis.pcall('zmscore',KEYS[1],unpack(members))
local active={}
for i,member in ipairs(members) do
    local score=scores[i]
    if scores.err then
        score=redis.call('zscore',KEYS[1],member)
    end
    active[i]=tonumber(score)==tonumber(ARGV[2*i]) and 1 or 0
end
"""


class _Lease(NamedTuple):
    """原始成员和精确的领取分数必须配对使用。"""

    queue: RequestBuffer
    raw: str
    score: float

    def __call__(self, owner: Delivery) -> None:
        self.queue._settle(self.raw, self.score, owner)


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

        if not self.__class__.dedup and _scope.current().REQUEST_FILTER_ENABLE:
            if _scope.current().REQUEST_FILTER_SETTING.get(
                "filter_type"
            ) == Dedup.BloomFilter or _scope.current().REQUEST_FILTER_SETTING.get(
                "name"
            ):
                self.__class__.dedup = Dedup(
                    to_md5=False, **_scope.current().REQUEST_FILTER_SETTING
                )
            else:
                self.__class__.dedup = Dedup(
                    to_md5=False,
                    name=dedup_name,
                    **_scope.current().REQUEST_FILTER_SETTING,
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
            and _scope.current().REQUEST_FILTER_ENABLE
            and self.__class__.dedup is not None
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

        self._runtime_settings = _scope.current()
        self._thread_stop = False
        self._is_adding_to_db = False

        self._flush_lock = threading.RLock()
        self._requests_deque: collections.deque[
            tuple[Request | Callable[[], object], Delivery | None]
        ] = collections.deque()
        self._acks: collections.deque[tuple[str, float]] = collections.deque()
        self._del_requests_deque: collections.deque[str] = collections.deque()

        self._table_request = _scope.current().TAB_REQUESTS.format(redis_key=redis_key)
        self._table_failed_request = _scope.current().TAB_FAILED_REQUESTS.format(
            redis_key=redis_key
        )

    @_scope.isolated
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
        delivery = current_delivery()
        if delivery:
            if callable(request):
                delivery.callbacks.append(request)
                return
            delivery.register()
        self._requests_deque.append((request, delivery))

        if self.get_requests_count() > MAX_URL_COUNT:  # 超过最大缓存，主动调用
            self.flush()

    def put_del_request(self, request: str) -> None:
        """登记需要从任务表中删除的已完成 request。

        Args:
            request: 任务表中 request 的原始字符串。
        """
        self._del_requests_deque.append(request)

    def put_failed_request(self, request: Request, table: str | None = None) -> None:
        """将失败的 request 写入失败表，出错时保留原任务。

        Args:
            request: 失败的请求。
            table: 失败表名，默认为该爬虫的失败 request 表。
        """
        try:
            request_dict = request.to_dict
            self._db.zadd(
                table or self._table_failed_request, request_dict, request.priority
            )
        except (RedisError, RuntimeError, OSError, ValueError, TypeError) as error:
            log.exception(error)
            raise

    def delivery(self, raw: str, lease: float | None) -> Delivery:
        """绑定原始任务及领取分数，重试时不改变业务请求字段。"""
        if lease is None:
            return Delivery(lambda owner: self._settle(raw, None, owner))
        return Delivery(_Lease(self, raw, lease))

    def _check_leases(self, leases: list[_Lease]) -> list[int]:
        """一次往返核对成员，旧 Redis 在脚本内逐个查分数。"""
        script = _MATCH_LEASES + "return active"
        result = self._db.get_redis_obj().eval(
            script,
            1,
            self._table_request,
            *(arg for lease in leases for arg in (lease.raw, lease.score)),
        )
        if not isinstance(result, list) or len(result) != len(leases):
            raise RuntimeError("领取凭据校验结果不完整")
        return result

    def _settle(self, raw: str, lease: float | None, delivery: Delivery) -> None:
        needs_check = delivery.failed or delivery.commits or delivery.callbacks
        if (
            lease is not None
            and needs_check
            and self._db.get_redis_obj().zscore(self._table_request, raw) != lease
        ):
            return
        delivery.commit()
        if not delivery.failed:
            if lease is None:
                self.put_del_request(raw)
            else:
                self._acks.append((raw, lease))
            return

        if lease is None:
            # 手工传入、没有领取凭据的请求不能覆盖已重新派发的任务。
            return
        record = parse_record(raw)
        retries = record.pop("__feapder_export_retry__", 0)
        if retries >= _scope.current().EXPORT_DATA_MAX_RETRY_TIMES:
            self._db.zadd(self._table_failed_request, record, 300)
            self._acks.append((raw, lease))
            log.error("导出失败，原请求已记录到 %s", self._table_failed_request)
            return

        record["__feapder_export_retry__"] = retries + 1
        # 先写入新任务，脚本意外失败时仍保留恢复依据。
        script = """
        if tonumber(redis.call('zscore',KEYS[1],ARGV[1])) == tonumber(ARGV[2]) then
            redis.call('zadd',KEYS[1],'NX',300,ARGV[3])
            redis.call('zrem',KEYS[1],ARGV[1])
        end
        """
        self._db.get_redis_obj().eval(
            script, 1, self._table_request, raw, lease, str(record)
        )

    def _acknowledge(self) -> None:
        script = (
            _MATCH_LEASES
            + """
        local done={}
        for i,member in ipairs(members) do
            if active[i]==1 then
                done[#done+1]=member
            end
        end
        if #done>0 then redis.call('zrem',KEYS[1],unpack(done)) end
        """
        )
        while self._acks:
            batch = [
                self._acks.popleft() for _ in range(min(MAX_URL_COUNT, len(self._acks)))
            ]
            self._db.get_redis_obj().eval(
                script, 1, self._table_request, *(arg for pair in batch for arg in pair)
            )

    def flush(self) -> None:
        """立即将缓冲中的 request 写入 Redis，出错时保留原任务。"""
        try:
            self.__add_request_to_db()
        except Exception as e:
            log.exception(e)

    def get_requests_count(self) -> int:
        """返回缓冲中待写入的 request 数量。"""
        return len(self._requests_deque) + len(self._acks)

    def is_adding_to_db(self) -> bool:
        """返回是否正在写入 Redis。"""
        return self._is_adding_to_db

    def __add_request_to_db(self) -> None:
        with self._flush_lock:
            self._is_adding_to_db = True
            try:
                just_added = set()
                while self._requests_deque:
                    self._write_batch(just_added)
                self._delete_done_requests(list(just_added))
                self._acknowledge()
            finally:
                self._is_adding_to_db = False

    def _write_batch(self, just_added: set[str]) -> None:
        batch = [
            self._requests_deque.popleft()
            for _ in range(min(MAX_URL_COUNT + 1, len(self._requests_deque)))
        ]
        try:
            self._persist(batch, just_added)
        except (RedisError, OSError, RuntimeError, TypeError, ValueError):
            self._requests_deque.extendleft(reversed(batch))
            raise
        for request, delivery in batch:
            if delivery:
                delivery.complete()
            elif callable(request):
                try:
                    request()
                except (
                    RedisError,
                    OSError,
                    RuntimeError,
                    TypeError,
                    ValueError,
                ) as error:
                    log.exception(error)
                    self._del_requests_deque.clear()

    def _persist(
        self,
        batch: list[tuple[Request | Callable[[], object], Delivery | None]],
        just_added: set[str],
    ) -> None:
        raw_requests = []
        priorities: list[float] = []
        fingerprints: set[str] = set()
        dedup = self.dedup if _scope.current().REQUEST_FILTER_ENABLE else None
        for request, _ in batch:
            if callable(request):
                continue
            if dedup and request.filter_repeat:
                fingerprint = request.fingerprint
                if fingerprint in fingerprints or dedup.get(fingerprint):
                    continue
                fingerprints.add(fingerprint)
            raw_requests.append(str(request.to_dict))
            priorities.append(request.priority)
        if raw_requests:
            # 大批量派发不需要每个成员的插入标志，单条 ZADD 避免逐条构造事务命令。
            if len(raw_requests) >= 32:
                self._db.get_redis_obj().zadd(
                    self._table_request, dict(zip(raw_requests, priorities))
                )
            else:
                self._db.zadd(self._table_request, raw_requests, priorities)
            just_added.update(raw_requests)
            if fingerprints and dedup:
                dedup.add(list(fingerprints), skip_check=True)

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
