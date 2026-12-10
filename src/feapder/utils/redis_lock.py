"""基于 Redis 的超时锁。

Created on 2019/11/5 5:25 PM
@author: Boris
@email: boris_liu@foxmail.com
"""

from __future__ import annotations

import threading
import time
from types import TracebackType

import redis
from redis.cluster import RedisCluster

from feapder.db.redisdb import RedisDB
from feapder.utils.log import log


class RedisLock:
    """Redis 超时锁，加锁成功后由后台线程持续续期。

    Examples:
        >>> with RedisLock(key="test") as lock:  # doctest: +SKIP
        ...     if lock.locked:
        ...         pass  # 加锁成功后执行
    """

    redis_cli: redis.Redis | RedisCluster | None = None

    def __init__(
        self,
        key: str,
        *,
        wait_timeout: float = 0,
        lock_timeout: float = 86400,
        redis_cli: redis.Redis | RedisCluster | None = None,
        redis_url: str | None = None,
    ) -> None:
        """初始化锁。

        Args:
            key: 锁名，实际存储的 key 为 ``redis_lock:{key}``。
            wait_timeout: 等待加锁的超时时间（秒），为 0 时加锁失败立即返回。
            lock_timeout: 锁的超时时间（秒），为 0 时不超时，直到释放或进程退出。
            redis_cli: Redis 客户端，所有 RedisLock 实例共享。
            redis_url: Redis 连接地址，未传 redis_cli 时使用。
        """
        self.redis_conn = redis_cli
        self.redis_url = redis_url
        self.lock_key = f"redis_lock:{key}"
        self.lock_timeout = lock_timeout
        self.wait_timeout = wait_timeout
        self.locked = False
        self.stop_prolong_life = False

    @property
    def redis_conn(self) -> redis.Redis | RedisCluster:
        """所有实例共享的 Redis 客户端，首次使用时按 redis_url 创建。"""
        cli = self.__class__.redis_cli
        if not cli:
            cli = RedisDB(url=self.redis_url).get_redis_obj()
            self.__class__.redis_cli = cli

        return cli

    @redis_conn.setter
    def redis_conn(self, cli: redis.Redis | RedisCluster | None) -> None:
        if cli:
            self.__class__.redis_cli = cli

    def __enter__(self) -> RedisLock:
        """加锁，成功后启动续期线程。"""
        if not self.locked:
            self.acquire()
            if self.locked:
                thread = threading.Thread(target=self.prolong_life)
                thread.daemon = True
                thread.start()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        """停止续期并释放锁。"""
        self.stop_prolong_life = True
        self.release()

    def __repr__(self) -> str:
        """返回锁的 key。"""
        return f"<RedisLock: {self.lock_key} >"

    def acquire(self) -> None:
        """尝试加锁，结果记录在 ``locked`` 上。

        wait_timeout 为 0 时只尝试一次，否则在超时前每 1 秒（超时大于 10 秒时
        每 5 秒）重试一次。
        """
        start = time.time()
        while True:
            if self.redis_conn.set(self.lock_key, time.time(), nx=True, ex=5):
                self.locked = True
                break

            if self.wait_timeout > 0:
                if time.time() - start > self.wait_timeout:
                    log.debug("获取锁失败")
                    break
            else:
                log.debug("获取锁失败")
                break
            log.debug("等待锁: %s wait:%s", self, time.time() - start)
            if self.wait_timeout > 10:
                time.sleep(5)
            else:
                time.sleep(1)

    def release(self) -> None:
        """释放自己持有的锁；未加锁成功时不做任何操作。"""
        if self.locked:
            self.redis_conn.delete(self.lock_key)
            self.locked = False

    def prolong_life(self) -> None:
        """在锁过期前持续续期，超过 lock_timeout 后释放锁。"""
        spend_time = 0
        while not self.stop_prolong_life:
            expire = self.redis_conn.ttl(self.lock_key)
            if expire < 0:  # key 不存在
                time.sleep(1)
                continue
            self.redis_conn.expire(self.lock_key, expire + 5)  # 延长5秒
            time.sleep(expire)  # 临过期5秒前，再次延长
            spend_time += expire
            if self.lock_timeout and spend_time > self.lock_timeout:
                log.info("锁超时，释放")
                self.redis_conn.delete(self.lock_key)
                break
