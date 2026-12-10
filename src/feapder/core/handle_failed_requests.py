"""将失败的 request 重新放回任务表。

Created on 2018-08-13 11:43:01
@author: Boris
@email:  boris_liu@foxmail.com
"""

from __future__ import annotations

from typing import Any

import feapder.setting as setting
from feapder.buffer.request_buffer import RequestBuffer
from feapder.db.redisdb import RedisDB
from feapder.network.request import Request
from feapder.utils.log import log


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

    def get_failed_requests(self, count: int = 10000) -> list[dict[str, Any]]:
        """弹出失败的 request。

        Args:
            count: 弹出的数量。

        Returns:
            request 字典列表。
        """
        failed_requests = self._redisdb.zget(self._table_failed_request, count=count)
        return [eval(failed_request) for failed_request in failed_requests]

    def reput_failed_requests_to_requests(self) -> None:
        """将失败的 request 重置重试次数后放回任务表。"""
        log.debug("正在重置失败的requests...")
        total_count = 0
        while True:
            try:
                failed_requests = self.get_failed_requests()
                if not failed_requests:
                    break

                for request in failed_requests:
                    request["retry_times"] = 0
                    request_obj = Request.from_dict(request)
                    self._request_buffer.put_request(request_obj)

                    total_count += 1
            except Exception as e:
                log.exception(e)

        self._request_buffer.flush()

        log.debug("重置%s条失败requests为待抓取requests", total_count)
