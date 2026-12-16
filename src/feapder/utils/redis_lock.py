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
from redis.exceptions import LockNotOwnedError, RedisError
from redis.lock import Lock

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
        self._lease: Lock | None = None
        self._stopped = threading.Event()
        self._guard = threading.RLock()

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
        self.release()

    def __repr__(self) -> str:
        """返回锁的 key。"""
        return f"<RedisLock: {self.lock_key} >"

    def acquire(self) -> None:
        """尝试加锁，结果记录在 ``locked`` 上。

        wait_timeout 为 0 时只尝试一次，否则在超时前每 1 秒（超时大于 10 秒时
        每 5 秒）重试一次。
        """
        # 每次加锁使用独立的令牌，后台线程与持锁线程共享本次令牌。
        lease = self.redis_conn.lock(self.lock_key, timeout=5, thread_local=False)
        deadline = time.monotonic() + self.wait_timeout
        interval = 5 if self.wait_timeout > 10 else 1
        while not lease.acquire(blocking=False):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                log.debug("获取锁失败 %s", self)
                return
            time.sleep(min(interval, remaining))
        with self._guard:
            self._lease = lease
            self._stopped = threading.Event()
            self.stop_prolong_life = False
            self.locked = True

    def release(self) -> None:
        """仅释放本次取得的锁，过期后不影响后继持有者。"""
        with self._guard:
            lease = self._lease
            if lease is None:
                return
            self._stopped.set()
            self.stop_prolong_life = True
            try:
                lease.release()
            except LockNotOwnedError:
                log.warning("释放时锁已过期或易主 %s", self)
            finally:
                self._lease = None
                self.locked = False

    def prolong_life(self) -> None:
        """核对持有者并续期，超过 lock_timeout 或失去锁时停止。"""
        lease = self._lease
        if lease is None:
            return
        stopped = self._stopped
        deadline = time.monotonic() + self.lock_timeout if self.lock_timeout else None
        while not self.stop_prolong_life:
            with self._guard:
                if lease is not self._lease:
                    return
                remaining = deadline - time.monotonic() if deadline else 2
                try:
                    if remaining <= 0:
                        self.release()
                        return
                    lease.reacquire()
                except RedisError as error:
                    self._lease = None
                    self.locked = False
                    log.error("锁续期或释放失败 %s %s", self, type(error).__name__)
                    return
            if stopped.wait(min(2, remaining)):
                return
