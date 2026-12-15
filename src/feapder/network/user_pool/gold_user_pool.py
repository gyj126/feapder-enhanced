"""账号昂贵、限制查询次数及使用时间的用户池。

Created on 2018/12/27 11:32 AM
@author: Boris
@email:  boris_liu@foxmail.com
"""

from __future__ import annotations

import os
import random
import time
from enum import Enum, unique

from feapder import setting
from feapder.db.redisdb import RedisDB
from feapder.network.user_pool.base_user_pool import GoldUser, UserPoolInterface
from feapder.utils import metrics
from feapder.utils.log import log
from feapder.utils.records import parse_record
from feapder.utils.redis_lock import RedisLock
from feapder.utils.tools import send_msg


@unique
class GoldUserStatus(Enum):
    """用户状态，用于打点统计。"""

    # 使用状态
    USED = "used"
    SUCCESS = "success"
    OVERDUE = "overdue"  # cookie 过期
    SLEEP = "sleep"
    EXCEPTION = "exception"
    # 登陆状态
    LOGIN_SUCCESS = "login_success"
    LOGIN_FALIED = "login_failed"


class GoldUserPool(UserPoolInterface):
    """账号昂贵、限制查询次数的用户的UserPool"""

    def __init__(
        self,
        redis_key: str,
        *,
        users: list[GoldUser],
        keep_alive: bool = False,
    ) -> None:
        """初始化用户池，并与 redis 中缓存的用户信息双向同步。

        Args:
            redis_key: user 存放在 redis 中的 key 前缀。
            users: 账号信息。
            keep_alive: 是否保持常驻，以便 user 不足时立即补充。

        Raises:
            ValueError: users 为空。
        """
        self._tab_user_pool = setting.TAB_USER_POOL.format(
            redis_key=redis_key, user_type="gold"
        )

        self.users = users
        self._keep_alive = keep_alive

        self._redisdb = RedisDB()
        self._users_id: list[str] = []

        if not users:
            raise ValueError("not users")

        # 给user的类属性复制
        self.users[0].__class__.redisdb = self._redisdb
        self.users[0].__class__.redis_key = self._tab_user_pool

        self.__init_metrics()
        self.__sync_users_base_info()
        self.__sycn_users_info()

    def __init_metrics(self) -> None:
        metrics.init(**setting.METRICS_OTHER_ARGS)

    def __sync_users_base_info(self) -> None:
        # 本地同步基本信息到redis, 注 只能在初始化函数内同步
        for user in self.users:
            cache_user = self.get_user_by_id(user.user_id)
            if cache_user:
                for key, value in user.to_dict().items():
                    if not key.startswith("_"):
                        setattr(cache_user, key, value)
                cache_user.sycn_to_redis()

    def __sycn_users_info(self) -> None:
        # redis同步登录信息到本地
        for index, user in enumerate(self.users):
            cache_user = self.get_user_by_id(user.user_id)
            if cache_user:
                self.users[index] = cache_user

    def _load_users_id(self) -> None:
        self._users_id = self._redisdb.hkeys(self._tab_user_pool)
        if self._users_id:
            random.shuffle(self._users_id)

    def _get_user_id(self) -> str | None:
        if not self._users_id:
            self._load_users_id()

        if self._users_id:
            return self._users_id.pop()
        return None

    def login(self, user: GoldUser) -> GoldUser:
        """登录，生产 cookie，需由子类实现。

        Args:
            user: 待登录的用户。

        Returns:
            登录后的用户，登录成功时需设置 cookies。

        Raises:
            NotImplementedError: 子类未实现。
        """
        raise NotImplementedError

    def get_user_by_id(self, user_id: str) -> GoldUser | None:
        """从 redis 读取指定用户。

        Args:
            user_id: 用户 id。

        Returns:
            用户；redis 中不存在时返回 None。
        """
        user_str = self._redisdb.hget(self._tab_user_pool, user_id)
        if user_str:
            return GoldUser(**parse_record(user_str))
        return None

    def get_user(
        self,
        block: bool = True,
        username: str | None = None,
        used_for_spider_name: str | None = None,
        not_limit_use_interval: bool = False,
    ) -> GoldUser | None:
        """获取可用的用户，用户未登录时会先登录。

        Args:
            block: 无用户时是否等待。
            username: 获取指定的用户。
            used_for_spider_name: 独享式使用，独享爬虫的名字，其他爬虫在独占时长内
                不可抢占。
            not_limit_use_interval: 不限制使用频率。

        Returns:
            用户；不等待且没有可用用户或用户不在工作时间时返回 None。
        """
        if not block:
            candidates = (
                [username] if username else self._redisdb.hkeys(self._tab_user_pool)
            )
            if not username:
                random.shuffle(candidates)
            return self._available_user(
                candidates, used_for_spider_name, not_limit_use_interval
            )

        while True:
            try:
                user_str = self._fetch_user_str(username)
                if not user_str:
                    self._keep_alive = False
                    self.run(username)
                    continue

                user = GoldUser(**parse_record(user_str))
                if self._is_exclusive_to_other(user, used_for_spider_name):
                    time.sleep(1)
                    continue

                if not user.is_overwork() and user.is_at_work_time():
                    ready_user = self._use_user(
                        user, username, used_for_spider_name, not_limit_use_interval
                    )
                    if ready_user is not None:
                        return ready_user
                    continue

                if not user.is_at_work_time():
                    log.info("用户 %s 不在工作时间 sleep 60s", user.username)
                    time.sleep(60)

            except Exception as e:
                log.exception(e)
                time.sleep(1)

    def _available_user(
        self, candidates: list[str], spider: str | None, ignore_interval: bool
    ) -> GoldUser | None:
        for candidate in candidates:
            raw = self._fetch_user_str(candidate)
            if not raw:
                continue
            user = GoldUser(**parse_record(raw))
            if (
                self._is_exclusive_to_other(user, spider)
                or user.is_overwork()
                or not user.is_at_work_time()
            ):
                continue
            if not user.cookies or (not ignore_interval and not user.is_time_to_use()):
                continue
            user.set_used_for_spider_name(spider)
            self.record_user_status(user.user_id, GoldUserStatus.USED)
            return user
        return None

    def _fetch_user_str(self, username: str | None) -> str | None:
        """从 redis 取指定用户或随机一个用户的序列化信息，没有时返回 None。"""
        user_id = username or self._get_user_id()
        if not user_id:
            return None
        return self._redisdb.hget(self._tab_user_pool, user_id)

    @staticmethod
    def _is_exclusive_to_other(
        user: GoldUser, used_for_spider_name: str | None
    ) -> bool:
        """判断用户是否正被其他爬虫独占且尚未超过独占时长。"""
        owner = user.get_used_for_spider_name()
        if not owner or owner == used_for_spider_name:
            return False

        wait_time = time.time() - user.get_last_use_time()
        if wait_time >= user.exclusive_time:
            return False

        log.info(
            "用户%s 被 %s 爬虫独占，需等待 %s 秒后才可使用",
            user.username,
            owner,
            user.exclusive_time - wait_time,
        )
        return True

    def _use_user(
        self,
        user: GoldUser,
        username: str | None,
        used_for_spider_name: str | None,
        not_limit_use_interval: bool,
    ) -> GoldUser | None:
        """尝试使用工作时间内的用户，暂不可用时返回 None。

        未登录的用户会先触发登录；使用间隔过短时等待 1 秒。
        """
        if not user.cookies:
            log.debug("用户 %s 未登录，尝试登录", user.username)
            self._keep_alive = False
            self.run(username)
            return None

        if not_limit_use_interval or user.is_time_to_use():
            user.set_used_for_spider_name(used_for_spider_name)
            log.debug("使用用户 %s", user.username)
            self.record_user_status(user.user_id, GoldUserStatus.USED)
            return user

        log.debug("%s 用户使用间隔过短 查看下一个用户", user.username)
        time.sleep(1)
        return None

    def del_user(self, user_id: str) -> None:
        """清除用户的 cookie，使其下次使用前重新登录。

        Args:
            user_id: 用户 id。
        """
        user = self.get_user_by_id(user_id)
        if user:
            user.set_cookies(None)
            self.record_user_status(user.user_id, GoldUserStatus.OVERDUE)

    def add_user(self, user: GoldUser) -> None:
        """把用户写入 redis。

        Args:
            user: 用户。
        """
        user.sycn_to_redis()

    def delay_use(self, user_id: str, delay_seconds: int) -> None:
        """延时使用用户，用于等待解封。

        Args:
            user_id: 用户 id。
            delay_seconds: 距上次使用多少秒后才可再次使用。
        """
        user = self.get_user_by_id(user_id)
        if user:
            user.set_delay_use(delay_seconds)

        self.record_user_status(user_id, GoldUserStatus.SLEEP)

    def record_success_user(self, user_id: str) -> None:
        """记录用户使用成功。

        Args:
            user_id: 用户 id。
        """
        self.record_user_status(user_id, GoldUserStatus.SUCCESS)

    def record_exception_user(self, user_id: str) -> None:
        """记录用户使用异常。

        Args:
            user_id: 用户 id。
        """
        self.record_user_status(user_id, GoldUserStatus.EXCEPTION)

    def run(self, username: str | None = None) -> None:
        """登录未登录的用户，keep_alive 时常驻循环。

        Args:
            username: 只登录指定的用户，默认登录全部用户。
        """
        while True:
            try:
                with RedisLock(
                    key=self._tab_user_pool, lock_timeout=3600, wait_timeout=0
                ) as _lock:
                    if _lock.locked:
                        self.__sycn_users_info()
                        online_user = 0
                        for user in self.users:
                            if username and username != user.username:
                                continue
                            if self._ensure_login(user):
                                online_user += 1
                        log.info("当前在线user数为 %s", online_user)

                if self._keep_alive:
                    time.sleep(10)
                else:
                    break

            except Exception as e:
                log.exception(e)
                time.sleep(1)

    def _ensure_login(self, user: GoldUser) -> bool:
        """确保用户已登录，返回登录后是否在线。

        未实现 login 方法时直接退出进程；登录异常会告警。
        """
        try:
            if user.cookies:
                return True

            if not user.is_time_to_login():
                log.info(
                    "账号%s与上次登录时间间隔过短，暂不登录: 将在%s登录使用",
                    user.username,
                    user.next_login_time(),
                )
                return False

            user = self.login(user)
            if not user.cookies:
                log.info("登录失败 %s", user.username)
                self.record_user_status(user.user_id, GoldUserStatus.LOGIN_FALIED)
                return False

            user.set_login_time()
            self.add_user(user)
            self.record_user_status(user.user_id, GoldUserStatus.LOGIN_SUCCESS)
            log.debug("登录成功 %s", user.username)
            return True
        except NotImplementedError:
            log.error(
                "%s must be implementation login method！",
                self.__class__.__name__,
            )
            os._exit(0)
        except Exception as e:
            log.exception(e)
            msg = f"{user.username} 账号登陆失败 exception: {e!s}"
            log.info(msg)
            self.record_user_status(user.user_id, GoldUserStatus.LOGIN_FALIED)

            send_msg(
                msg=msg,
                level="warning",
                message_prefix=f"{user.username} 账号登陆失败",
            )
            return False

    def record_user_status(self, user_id: str, status: GoldUserStatus) -> None:
        """按状态为用户打点计数。

        Args:
            user_id: 用户 id。
            status: 用户状态。
        """
        metrics.emit_counter(user_id, 1, classify=f"users_{status.value}")
