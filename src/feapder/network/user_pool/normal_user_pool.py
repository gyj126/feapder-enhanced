"""普通用户池，适用于账号成本低且大量的场景。

Created on 2018/12/27 11:32 AM
@author: Boris
@email:  boris_liu@foxmail.com
"""

from __future__ import annotations

import os
import random
from collections.abc import Iterable

import feapder.utils.tools as tools
from feapder import setting
from feapder.db.mysqldb import MysqlDB
from feapder.db.redisdb import RedisDB
from feapder.network.user_pool.base_user_pool import NormalUser, UserPoolInterface
from feapder.utils.log import log
from feapder.utils.redis_lock import RedisLock


class NormalUserPool(UserPoolInterface):
    """普通用户池，适用于账号成本低且大量的场景"""

    def __init__(
        self,
        redis_key: str,
        *,
        table_userbase: str,
        login_state_key: str = "login_state",
        lock_state_key: str = "lock_state",
        username_key: str = "username",
        password_key: str = "password",
        login_retry_times: int = 1,
        keep_alive: bool = False,
    ) -> None:
        """初始化用户池，用户表不存在时自动创建。

        Args:
            redis_key: 项目名。
            table_userbase: 用户表名。
            login_state_key: 登录状态列名。
            lock_state_key: 封锁状态列名。
            username_key: 登录名列名。
            password_key: 密码列名。
            login_retry_times: 登录失败重试次数。
            keep_alive: 是否保持常驻，以便 user 不足时立即补充。
        """
        self._tab_user_pool = setting.TAB_USER_POOL.format(
            redis_key=redis_key, user_type="normal"
        )

        self._login_retry_times = login_retry_times
        self._table_userbase = table_userbase
        self._login_state_key = login_state_key
        self._lock_state_key = lock_state_key
        self._username_key = username_key
        self._password_key = password_key
        self._keep_alive = keep_alive

        self._users_id: list[str] = []

        self._redisdb = RedisDB()
        self._mysqldb = MysqlDB()

        self._create_userbase()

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

    def _create_userbase(self) -> None:
        sql = f"""
            CREATE TABLE IF NOT EXISTS `{self._table_userbase}` (
              `id` int(10) unsigned NOT NULL AUTO_INCREMENT,
              `{self._username_key}` varchar(50) DEFAULT NULL COMMENT '用户名',
              `{self._password_key}` varchar(255) DEFAULT NULL COMMENT '密码',
              `{self._login_state_key}` int(11) DEFAULT '0'
                COMMENT '登录状态（0未登录 1已登录）',
              `{self._lock_state_key}` int(11) DEFAULT '0'
                COMMENT '账号是否被封（0 未封 1 被封）',
              PRIMARY KEY (`id`),
              UNIQUE KEY `username` (`username`) USING BTREE
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
        """
        self._mysqldb.execute(sql)

    def _load_user(self) -> Iterable[NormalUser]:
        """读取未封且未登录的用户。

        Yields:
            用户，user_id 为用户表的 id。
        """
        sql = (
            f"select id, {self._username_key}, {self._password_key} from "
            f"{self._table_userbase} where {self._lock_state_key} != 1 and "
            f"{self._login_state_key} != 1"
        )

        for id, username, password in self._mysqldb.find(sql):
            yield NormalUser(user_id=id, username=username, password=password)

    def handle_login_failed_user(self, user: NormalUser) -> None:
        """处理登录失败的 user，默认不做处理，可以重写。

        Args:
            user: 登录失败的用户。
        """

    def handel_exception(self, e: Exception) -> None:
        """处理登录时的异常，默认记录日志，可以重写。

        Args:
            e: 异常。
        """
        log.exception(e)

    def login(self, user: NormalUser) -> NormalUser | None:
        """登录，生产 cookie，需由子类实现。

        Args:
            user: 待登录的用户。

        Returns:
            带 cookie 的用户；登录失败时返回 None，交由 handle_login_failed_user 处理。

        Raises:
            NotImplementedError: 子类未实现。
        """
        raise NotImplementedError

    def add_user(self, user: NormalUser) -> None:
        """把用户写入 redis，并在用户表中标记为已登录。

        Args:
            user: 用户，user_id 为用户表的 id。
        """
        log.debug("add %s", user)
        self._redisdb.hset(self._tab_user_pool, user.user_id, user.to_dict())

        sql = (
            f"update {self._table_userbase} set {self._login_state_key} = 1 where id = "
            f"{user.user_id}"
        )
        self._mysqldb.update(sql)

    def get_user(self, block: bool = True) -> NormalUser | None:
        """获取用户，无用户且 block 时先登录用户表中的账号。

        Args:
            block: 无用户时是否等待。

        Returns:
            用户；不等待且无用户时返回 None。
        """
        while True:
            try:
                user_id = self._get_user_id()
                user_str = None
                if user_id:
                    user_str = self._redisdb.hget(self._tab_user_pool, user_id)
                    # 如果没取到user，可能是其他爬虫将此用户删除了，
                    # 需要重刷新本地缓存的用户id
                    if not user_str:
                        self._load_users_id()
                        continue

                if not user_id and block:
                    self._keep_alive = False
                    self.run()
                    continue

                return user_str and NormalUser(**eval(user_str))
            except Exception as e:
                log.exception(e)
                tools.delay_time(1)

    def del_user(self, user_id: int) -> None:
        """删除失效的 user，并在用户表中标记为未登录。

        Args:
            user_id: 用户表的 id。
        """
        self._redisdb.hdel(self._tab_user_pool, user_id)
        self._load_users_id()

        sql = (
            f"update {self._table_userbase} set {self._login_state_key} = 0 where id = "
            f"{user_id}"
        )

        self._mysqldb.update(sql)

    def tag_user_locked(self, user_id: int) -> None:
        """在用户表中标记用户被封。

        Args:
            user_id: 用户表的 id。
        """
        sql = (
            f"update {self._table_userbase} set {self._lock_state_key} = 1 where id = "
            f"{user_id}"
        )

        self._mysqldb.update(sql)

    def run(self) -> None:
        """登录用户表中未封且未登录的账号，keep_alive 时常驻循环。"""
        while True:
            try:
                try:
                    with RedisLock(
                        key=self._tab_user_pool, lock_timeout=3600, wait_timeout=0
                    ) as _lock:
                        if _lock.locked:
                            for user in self._load_user():
                                retry_times = 0
                                while retry_times <= self._login_retry_times:
                                    try:
                                        login_user = self.login(user)
                                        if login_user:
                                            self.add_user(login_user)
                                        else:
                                            self.handle_login_failed_user(user)
                                        break
                                    except NotImplementedError:
                                        log.error(
                                            "%s must be implementation login method！",
                                            self.__class__.__name__,
                                        )
                                        os._exit(0)
                                    except Exception as e:
                                        self.handel_exception(e)
                                    log.debug(
                                        "login failed, user: %s retry_times: %s",
                                        user,
                                        retry_times,
                                    )
                                    retry_times += 1
                                else:
                                    self.handle_login_failed_user(user)

                            now_user_count = self._redisdb.hget_count(
                                self._tab_user_pool
                            )
                            log.info("当前在线user数为 %s", now_user_count)

                except Exception as e:
                    log.exception(e)

                if self._keep_alive:
                    tools.delay_time(10)
                else:
                    break

            except Exception as e:
                log.exception(e)
                tools.delay_time(1)
