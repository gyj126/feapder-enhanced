"""将失败的 request 重新放回任务表。

Created on 2018-08-13 11:43:01
@author: Boris
@email:  boris_liu@foxmail.com
"""

from __future__ import annotations

from typing import Any

from redis.exceptions import RedisError

import feapder.setting as setting
from feapder.buffer.request_buffer import RequestBuffer
from feapder.db.redisdb import RedisDB
from feapder.network.request import Request
from feapder.utils.log import log
from feapder.utils.records import parse_record


class _FailedBatch(list[dict[str, Any]]):
    """把原文绑定到本次读取，防止并发查询改变重放确认的成员。"""

    def __init__(self, sources: list[str]) -> None:
        super().__init__(parse_record(value) for value in sources)
        self.sources = sources


class HandleFailedRequests:
    """读取 redis 中失败的 request，重置重试次数后重新入任务表。"""

    def __init__(self, redis_key: str) -> None:
        """初始化。

        Args:
            redis_key: 爬虫的 redis key，也可直接传失败 request 表名。
        """
        if redis_key.endswith(":z_failed_requests"):
            redis_key = redis_key.replace(":z_failed_requests", "")

        self._redisdb = RedisDB()
        self._request_buffer = RequestBuffer(redis_key)

        self._table_failed_request = setting.TAB_FAILED_REQUESTS.format(
            redis_key=redis_key
        )

    def get_failed_requests(
        self, count: int = 10000, *, is_pop: bool = True
    ) -> list[dict[str, Any]]:
        """弹出失败的 request。

        Args:
            count: 弹出的数量。
            is_pop: 成功解析后是否移除，内部重放等待写入完成。

        Returns:
            request 字典列表。
        """
        raw = self._redisdb.zget(self._table_failed_request, count=count, is_pop=False)
        records = _FailedBatch(raw)
        if not raw or not is_pop:
            return records
        # 先完成解析，避免坏记录被弹出。并发读取者只能返回自己删除的成员。
        pipe = self._redisdb.get_redis_obj().pipeline()
        for source in raw:
            pipe.zrem(self._table_failed_request, source)
        return [record for record, removed in zip(records, pipe.execute()) if removed]

    def reput_failed_requests_to_requests(self) -> None:
        """目标表持久化后才移除失败记录，故障后可再次重放。"""
        try:
            while records := self.get_failed_requests(is_pop=False):
                for record in records:
                    record.update(
                        retry_times=0, is_abandoned=False, filter_repeat=False
                    )
                    record.pop("__feapder_export_retry__", None)
                    self._request_buffer.put_request(Request.from_dict(record))
                self._request_buffer.flush()
                if self._request_buffer.get_requests_count():
                    log.error("目标队列写入未完成，保留失败记录")
                    return
                if not isinstance(records, _FailedBatch):
                    log.error("无法确认重放来源，保留失败请求")
                    return
                self._redisdb.zrem(self._table_failed_request, records.sources)
        except (RedisError, ValueError, TypeError, OSError, RuntimeError) as error:
            log.error("重放中断，保留失败请求 %s", type(error).__name__)
