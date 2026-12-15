"""访客用户池，不需要登录。

Created on 2018/12/27 11:32 AM
@author: Boris
@email:  boris_liu@foxmail.com
"""

from __future__ import annotations

import random
from collections.abc import Sequence
from typing import Any

import feapder.utils.tools as tools
from feapder import setting
from feapder.db.redisdb import RedisDB
from feapder.network.user_pool.base_user_pool import GuestUser, UserPoolInterface
from feapder.utils.log import log
from feapder.utils.records import parse_record
from feapder.utils.webdriver import WebDriver


class GuestUserPool(UserPoolInterface):
    """访客用户池 不需要登陆"""

    def __init__(
        self,
        redis_key: str,
        page_url: str | None = None,
        min_users: int = 1,
        must_contained_keys: Sequence[str] = (),
        keep_alive: bool = False,
        **kwargs: Any,
    ) -> None:
        """初始化访客用户池。

        Args:
            redis_key: user 存放在 redis 中的 key 前缀。
            page_url: 生产 user 的 url。
            min_users: 最小 user 数。
            must_contained_keys: cookie 中必须包含的 key，用于校验 cookie 是否正确。
            keep_alive: 是否保持常驻，以便 user 不足时立即补充。
            **kwargs: WebDriver 的参数，如：

                - load_images: 是否加载图片，默认 False。
                - user_agent: 字符串或无参函数，返回值为 user_agent。
                - proxy: ``ip:port`` 或无参函数，返回值为代理地址。
                - headless: 是否启用无头模式，默认 True。
                - driver_type: CHROME、EDGE 或 PHANTOMJS、FIREFOX。
                - timeout: 请求超时时间。
                - window_size: 窗口大小。
                - executable_path: 浏览器路径，默认为默认路径。
        """
        self._redisdb = RedisDB()

        self._tab_user_pool = setting.TAB_USER_POOL.format(
            redis_key=redis_key, user_type="guest"
        )
        self._page_url = page_url
        self._min_users = min_users
        self._must_contained_keys = must_contained_keys
        self._keep_alive = keep_alive

        self._kwargs = kwargs
        self._kwargs.setdefault("load_images", False)
        self._kwargs.setdefault("headless", True)

        self._users_id: list[str] = []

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

    def login(self) -> GuestUser | None:
        """用浏览器打开 page_url 生产 cookie，可以重写。

        Returns:
            带 cookie 的用户；cookie 缺少 must_contained_keys 中的 key 时返回 None。

        Raises:
            ValueError: 未传入 page_url。
        """
        if not self._page_url:
            raise ValueError("GuestUserPool 默认的 login 需要传入 page_url")
        with WebDriver(**self._kwargs) as driver:
            driver.get(self._page_url)

            cookies = driver.cookies

            for key in self._must_contained_keys:
                if key not in cookies:
                    break
            else:
                return GuestUser(user_agent=driver.user_agent, cookies=cookies)

            log.error("获取cookie失败 cookies = %s", cookies)
            return None

    def add_user(self, user: GuestUser) -> None:
        """把用户写入 redis。

        Args:
            user: 用户。
        """
        log.debug("add %s", user)
        self._redisdb.hset(self._tab_user_pool, user.user_id, user.to_dict())

    def get_user(self, block: bool = True) -> GuestUser | None:
        """获取用户，无用户且 block 时先生产一个。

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
                    self._min_users = 1
                    self.run()
                    continue

                return user_str and GuestUser(**parse_record(user_str))
            except Exception as e:
                log.exception(e)
                tools.delay_time(1)

    def del_user(self, user_id: str) -> None:
        """从用户池删除用户。

        Args:
            user_id: 用户 id。
        """
        self._redisdb.hdel(self._tab_user_pool, user_id)
        self._load_users_id()

    def run(self) -> None:
        """生产用户直到数量达到 min_users，keep_alive 时常驻循环。"""
        while True:
            try:
                now_user_count = self._redisdb.hget_count(self._tab_user_pool)
                need_user_count = self._min_users - now_user_count

                if need_user_count > 0:
                    log.info(
                        "当前在线user数为 %s 小于 %s, 生产user",
                        now_user_count,
                        self._min_users,
                    )
                    try:
                        user = self.login()
                        if user:
                            self.add_user(user)
                    except Exception as e:
                        log.exception(e)
                else:
                    log.debug("当前user数为 %s 数量足够 暂不生产", now_user_count)

                    if self._keep_alive:
                        tools.delay_time(10)
                    else:
                        break

            except Exception as e:
                log.exception(e)
                tools.delay_time(1)
