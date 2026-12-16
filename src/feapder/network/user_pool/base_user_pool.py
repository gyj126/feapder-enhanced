"""用户池的用户模型与用户池接口。"""

from __future__ import annotations

import abc
import json
import random
import time
from datetime import datetime
from typing import TYPE_CHECKING, Any

from feapder.db.redisdb import RedisDB
from feapder.utils.log import log
from feapder.utils.tools import get_md5, timestamp_to_date

if TYPE_CHECKING:
    from typing_extensions import Self


class GuestUser:
    """访客用户，只携带 user_agent、代理和 cookie，不需要登录。"""

    def __init__(
        self,
        user_agent: str | None = None,
        proxies: dict[str, str] | None = None,
        cookies: dict[str, str] | None = None,
        **kwargs: Any,
    ) -> None:
        """初始化访客用户。

        Args:
            user_agent: 浏览器 user_agent。
            proxies: 代理，如 ``{"http": "http://xxx:port"}``。
            cookies: cookie 字典。
            **kwargs: 其他自定义属性，原样设置到实例上；可通过 ``user_id``
                指定用户 id，未指定时取 user_agent、proxies、cookies 的 md5。
        """
        self.__dict__.update(kwargs)
        self.user_agent = user_agent
        self.proxies = proxies
        self.cookies = cookies
        self.user_id = kwargs.get("user_id") or get_md5(user_agent, proxies, cookies)

    def __str__(self) -> str:
        """日志只显示用户标识，登录名兼作标识时仅显示摘要。"""
        user_id = self.user_id
        if user_id == getattr(self, "username", None):
            user_id = get_md5(user_id)[:12]
        return f"<{self.__class__.__name__}>: " + json.dumps(
            {"user_id": user_id}, ensure_ascii=False
        )

    def __repr__(self) -> str:
        """返回与 ``__str__`` 相同的描述。"""
        return self.__str__()

    def to_dict(self) -> dict[str, Any]:
        """导出值不为 None 的实例属性。

        Returns:
            属性名到值的字典，可作为关键字参数重新构造用户。
        """
        data = {}
        for key, value in self.__dict__.items():
            if value is not None:
                data[key] = value
        return data

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Self:
        """用 data 构造新的用户实例。

        Args:
            data: 构造参数字典，通常来自 ``to_dict``。

        Returns:
            调用类的新实例。
        """
        return cls(**data)


class NormalUser(GuestUser):
    """需要账号密码登录的普通用户。"""

    def __init__(self, username: str, password: str, **kwargs: Any) -> None:
        """初始化普通用户。

        Args:
            username: 登录名，未指定 ``user_id`` 时作为用户 id。
            password: 密码。
            **kwargs: 透传给 GuestUser 的参数，如 user_agent、cookies、user_id。
        """
        super().__init__(**kwargs)
        self.username = username
        self.password = password
        self.user_id = kwargs.get("user_id") or self.username  # 用户名作为user_id


class GoldUser(NormalUser):
    """昂贵的账号。

    状态变更会同步到 redis，``redisdb`` 与 ``redis_key`` 由 GoldUserPool 初始化时
    注入为类属性。
    """

    redisdb: RedisDB | None = None
    redis_key: str | None = None

    def __init__(
        self,
        max_use_times: int,
        use_interval: int | tuple[int, int] | list[int] = 0,
        work_time: tuple[int, int] = (7, 23),
        login_interval: float = 30 * 60,
        exclusive_time: float | None = None,
        **kwargs: Any,
    ) -> None:
        """初始化昂贵账号。

        Args:
            max_use_times: 每天最大使用次数。
            use_interval: 使用时间间隔，单位秒。支持元组指定间隔的时间范围，
                如 (5, 10) 即 5 到 10 秒；或直接传整数。
            work_time: 工作时间，左闭右开的小时范围，默认 7 点到 23 点。
            login_interval: 登录时间间隔，单位秒，防止频繁登录导致账号被封。
            exclusive_time: 独占时长，单位秒，默认为最大使用间隔的 5 倍。
            **kwargs: 透传给 NormalUser 的参数，需包含 username、password；
                也可包含以下划线开头的运行状态，用于从 redis 恢复。
        """
        super().__init__(**kwargs)
        self.max_use_times = max_use_times
        self.use_interval = use_interval
        self.work_time = work_time
        self.login_interval = login_interval
        self.exclusive_time = exclusive_time or (
            use_interval[-1] * 5
            if isinstance(use_interval, (tuple, list))
            else use_interval * 5
        )

        self._delay_use = kwargs.get("_delay_use", 0)  # 延时使用，用于等待解封的用户
        self._login_time = kwargs.get("_login_time", 0)
        self._use_times = kwargs.get("_use_times", 0)
        self._last_use_time = kwargs.get("_last_use_time", 0)
        self._used_for_spider_name = kwargs.get("_used_for_spider_name")
        self._reset_use_times_date = kwargs.get("_reset_use_times_date")

    def __eq__(self, other: GoldUser) -> bool:  # ty: ignore[incompatible-method-override]  只与 GoldUser 比较，按用户名判等
        """按用户名判断是否为同一账号。"""
        return self.username == other.username

    def update(self, ohter: GuestUser) -> None:
        """用另一个用户的属性覆盖当前用户。

        Args:
            ohter: 提供属性的用户。
        """
        self.__dict__.update(ohter.to_dict())

    def sycn_to_redis(self) -> None:
        """把当前用户信息写入 redis。

        Raises:
            RuntimeError: GoldUserPool 尚未把 redis 连接注入到类上。
        """
        redisdb = self.redisdb
        redis_key = self.redis_key
        if redisdb is None or redis_key is None:
            raise RuntimeError("GoldUser 尚未绑定 redis")
        redisdb.hset(redis_key, self.user_id, self.to_dict())

    def set_delay_use(self, seconds: float) -> None:
        """设置延时使用并同步到 redis。

        Args:
            seconds: 距上次使用多少秒后才可再次使用，用于等待解封。
        """
        self._delay_use = seconds
        self.sycn_to_redis()

    def set_cookies(self, cookies: dict[str, str] | None) -> None:
        """设置 cookie 并同步到 redis。

        Args:
            cookies: cookie 字典，None 表示登录失效。
        """
        self.cookies = cookies
        self.sycn_to_redis()

    def set_login_time(self, _login_time: float | None = None) -> None:
        """设置登录时间并同步到 redis。

        Args:
            _login_time: 登录时间戳，默认为当前时间。
        """
        self._login_time = _login_time or time.time()
        self.sycn_to_redis()

    def get_login_time(self) -> float:
        """返回上次登录的时间戳。"""
        return self._login_time

    def get_last_use_time(self) -> float:
        """返回上次使用的时间戳。"""
        return self._last_use_time

    def get_used_for_spider_name(self) -> str | None:
        """返回独占该用户的爬虫名。"""
        return self._used_for_spider_name

    def set_used_for_spider_name(self, name: str | None) -> None:
        """记录一次使用并同步到 redis。

        Args:
            name: 独占该用户的爬虫名，None 表示不独占。
        """
        self._used_for_spider_name = name
        self._use_times += 1
        self._last_use_time = time.time()
        self.sycn_to_redis()

    def is_time_to_login(self) -> bool:
        """判断距上次登录是否已超过登录间隔。"""
        return time.time() - self.get_login_time() > self.login_interval

    def next_login_time(self) -> str:
        """返回下次允许登录的时间，格式为 ``%Y-%m-%d %H:%M:%S``。"""
        return timestamp_to_date(int(self.login_interval + self.get_login_time()))

    def is_time_to_use(self) -> bool:
        """判断距上次使用是否已超过使用间隔。

        设置了延时使用时以延时为准，到期后清除延时。
        """
        if self._delay_use:
            is_time = time.time() - self._last_use_time > self._delay_use
            if is_time:
                self._delay_use = 0  # 不用同步了，使用用户时会同步

        else:
            is_time = time.time() - self._last_use_time > (
                random.randint(*self.use_interval)
                if isinstance(self.use_interval, (tuple, list))
                else self.use_interval
            )

        return is_time

    def reset_use_times(self) -> None:
        """把使用次数清零，记录重置日期并同步到 redis。"""
        self._use_times = 0
        self._reset_use_times_date = datetime.now().strftime("%Y-%m-%d")
        self.sycn_to_redis()

    @property
    def use_times(self) -> int:
        """当天的使用次数，跨天时先清零。"""
        current_date = datetime.now().strftime("%Y-%m-%d")
        if current_date != self._reset_use_times_date:
            self.reset_use_times()

        return self._use_times

    def is_overwork(self) -> bool:
        """判断当天使用次数是否超过上限。"""
        if self.use_times > self.max_use_times:
            log.info("账号 %s 请求次数超限制", self)
            return True

        return False

    def is_at_work_time(self) -> bool:
        """判断当前时间是否在工作时间内。"""
        if datetime.now().hour in list(range(*self.work_time)):
            return True

        log.info("账号 %s 不在工作时间内", self)
        return False


class UserPoolInterface(metaclass=abc.ABCMeta):
    """用户池接口。"""

    @abc.abstractmethod
    def login(self, *args: Any, **kwargs: Any) -> GuestUser | None:
        """登录，生产 cookie。

        Args:
            *args: 由子类定义。
            **kwargs: 由子类定义。

        Returns:
            带 cookie 的用户，登录失败时可返回 None。
        """
        raise NotImplementedError

    @abc.abstractmethod
    def add_user(self, *args: Any, **kwargs: Any) -> None:
        """将带有 cookie 的用户添加到用户池。

        Args:
            *args: 由子类定义。
            **kwargs: 由子类定义。
        """
        raise NotImplementedError

    @abc.abstractmethod
    def get_user(self, block: bool = True) -> GuestUser | None:
        """获取用户使用。

        Args:
            block: 无用户时是否等待。

        Returns:
            用户；不等待且无可用用户时返回 None。
        """
        raise NotImplementedError

    @abc.abstractmethod
    def del_user(self, *args: Any, **kwargs: Any) -> None:
        """删除用户。

        Args:
            *args: 由子类定义。
            **kwargs: 由子类定义。
        """
        raise NotImplementedError

    @abc.abstractmethod
    def run(self) -> None:
        """维护一定数量的用户。"""
        raise NotImplementedError
