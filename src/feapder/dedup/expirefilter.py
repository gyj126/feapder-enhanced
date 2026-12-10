"""带有有效期的去重集合。

Created on 2018/12/13 9:44 PM
@author: Boris
@email: boris_liu@foxmail.com
"""

from __future__ import annotations

import time
from typing import Any, cast

from feapder.db.redisdb import RedisDB
from feapder.dedup.basefilter import BaseFilter


class ExpireFilter(BaseFilter):
    """基于 Redis 有序集合的去重过滤器，成员的分数为写入时间，过期后自动清理。"""

    redis_db: RedisDB | None = None

    def __init__(
        self,
        name: str,
        expire_time: int,
        expire_time_record_key: str | None = None,
        redis_url: str | None = None,
    ) -> None:
        """初始化过滤器，并清理已过期的数据。

        Args:
            name: 有序集合的 Redis key。
            expire_time: 过期时间，单位秒。
            expire_time_record_key: 记录各过滤器过期时间的 Redis Hash，
                为 None 时不记录。
            redis_url: Redis 连接地址，为 None 时读取 setting 中的配置。
                仅在所有实例共享的连接尚未创建时生效。

        Raises:
            ValueError: name 或 expire_time 为空。
        """
        if not name:
            raise ValueError("name cant't be None")
        if not expire_time:
            raise ValueError("please set expire time, units is seconds")

        if not self.__class__.redis_db:
            self.__class__.redis_db = RedisDB(url=redis_url)

        self.name = name
        self.expire_time = expire_time
        self.expire_time_record_key = expire_time_record_key
        self.del_expire_key_time = None

        self.record_expire_time()

        self.del_expire_key()

    def _redis(self) -> RedisDB:
        """返回共享的 Redis 连接。

        Raises:
            RuntimeError: 连接尚未创建。
        """
        redis_db = self.__class__.redis_db
        if redis_db is None:
            raise RuntimeError("Redis 连接未初始化")
        return redis_db

    def __repr__(self) -> str:
        """返回包含 Redis key 的描述。"""
        return f"<ExpireSet: {self.name}>"

    @property
    def current_timestamp(self) -> int:
        """当前时间戳，单位秒。"""
        return int(time.time())

    def add(self, keys: list[str] | str, *args: Any, **kwargs: Any) -> list[int] | int:
        """添加数据，距上次清理超过过期时间时先清理过期数据。

        Args:
            keys: 单个值或列表。
            *args: 未使用，与基类签名保持一致。
            **kwargs: 未使用，与基类签名保持一致。

        Returns:
            与 keys 形式一致的单个值或列表，数据已存在返回 0，否则返回 1。
            已存在的数据会刷新写入时间。
        """
        # del_expire_key_time 在 __init__ 中已由 del_expire_key 赋值为 int
        if (
            self.current_timestamp - cast(int, self.del_expire_key_time)
            > self.expire_time
        ):
            self.del_expire_key()

        return self._redis().zadd(self.name, keys, self.current_timestamp)

    def get(self, keys: list[str] | str) -> list[int] | int:
        """检查数据是否存在。

        Args:
            keys: 单个值或列表。列表中重复出现的值，除第一次外都视为已存在。

        Returns:
            与 keys 形式一致的单个值或列表，数据已存在返回 1，否则返回 0。
        """
        if not isinstance(keys, list):
            return self._redis().zexists(self.name, keys)

        is_exist = self._redis().zexists(self.name, keys)
        # 判断数据本身是否重复
        temp_set = set()
        for i, key in enumerate(keys):
            if key in temp_set:
                is_exist[i] = 1
            else:
                temp_set.add(key)

        return is_exist

    def del_expire_key(self) -> None:
        """删除已过期的数据，并记录本次清理时间。"""
        self._redis().zremrangebyscore(
            self.name, "-inf", self.current_timestamp - self.expire_time
        )
        self.del_expire_key_time = self.current_timestamp

    def record_expire_time(self) -> None:
        """将过期时间记录到 expire_time_record_key 指定的 Redis Hash 中。"""
        if self.expire_time_record_key:
            self._redis().hset(
                self.expire_time_record_key, key=self.name, value=self.expire_time
            )
