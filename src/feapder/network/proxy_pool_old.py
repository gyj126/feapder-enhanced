"""旧版代理池，保留以兼容老代码。"""

from __future__ import annotations

import datetime
import json
import os
import random
import socket
import time
from typing import TYPE_CHECKING, Any, cast
from urllib import parse

import redis
import requests

from feapder import setting
from feapder.utils import tools
from feapder.utils.log import log

if TYPE_CHECKING:
    import logging

    from feapder.utils.log import Log

# 建立本地缓存代理文件夹
proxy_path = os.path.join(os.path.dirname(__file__), "proxy_file")
if not os.path.exists(proxy_path):
    os.makedirs(proxy_path, exist_ok=True)


def get_proxies_by_host(host: str, port: int | str) -> dict[str, str]:
    """根据主机和端口生成代理字典。

    Args:
        host: 代理主机。
        port: 代理端口。

    Returns:
        代理字典，格式如 ``{"http": "http://host:port", "https": "http://host:port"}``。
    """
    proxy_id = f"{host}:{port}"
    return get_proxies_by_id(proxy_id)


def get_proxies_by_id(proxy_id: str) -> dict[str, str]:
    """根据代理 id 生成代理字典。

    Args:
        proxy_id: 代理 id，格式为 ``host:port`` 或 ``user:password@host:port``。

    Returns:
        代理字典，格式如 ``{"http": "http://proxy_id", "https": "http://proxy_id"}``。
    """
    return {
        "http": f"http://{proxy_id}",
        "https": f"http://{proxy_id}",
    }


def get_proxy_from_url(**kwargs: Any) -> list[dict[str, str]]:
    """获取指定url的代理。

    Args:
        **kwargs: 必须包含 ``proxy_source_url``（字符串或列表，支持 http 和 redis
            地址），其余参数透传给具体的获取函数。

    Returns:
        打乱顺序后的代理字典列表。

    Raises:
        ValueError: 未指定 ``proxy_source_url``。
    """
    proxy_source_url = kwargs.get("proxy_source_url", [])
    if not isinstance(proxy_source_url, list):
        proxy_source_url = [proxy_source_url]
        proxy_source_url = [x for x in proxy_source_url if x]
    if not proxy_source_url:
        raise ValueError(f"no specify proxy_source_url: {proxy_source_url}")
    kwargs = kwargs.copy()
    kwargs.pop("proxy_source_url")
    proxies_list = []
    for url in proxy_source_url:
        if url.startswith("http"):
            proxies_list.extend(get_proxy_from_http(url, **kwargs))
        elif url.startswith("redis"):
            proxies_list.extend(get_proxy_from_redis(url, **kwargs))

    if proxies_list:
        # 顺序打乱
        random.shuffle(proxies_list)

    return proxies_list


def get_proxy_from_http(proxy_source_url: str, **kwargs: Any) -> list[dict[str, str]]:
    """从指定 http 地址获取代理。

    结果会缓存到本地文件，缓存未过期时直接读取文件。

    Args:
        proxy_source_url: 代理文件地址。
        **kwargs: 支持 ``local_proxy_file_cache_timeout``，本地缓存超时时间，单位秒，
            默认 60，为 0 时强制更新。

    Returns:
        代理字典列表。
    """
    filename = tools.get_md5(proxy_source_url) + ".txt"
    abs_filename = os.path.join(proxy_path, filename)
    update_interval = kwargs.get("local_proxy_file_cache_timeout", 60)
    update_flag = 0
    if not update_interval:
        # 强制更新
        update_flag = 1
    elif not os.path.exists(abs_filename):
        # 文件不存在则更新
        update_flag = 1
    elif time.time() - os.stat(abs_filename).st_mtime > update_interval:
        # 超过更新间隔
        update_flag = 1
    if update_flag:
        response = requests.get(proxy_source_url, timeout=20)
        with open(os.path.join(proxy_path, filename), "w") as f:
            f.write(response.text)
    return get_proxy_from_file(filename)


def get_proxy_from_file(filename: str, **kwargs: Any) -> list[dict[str, str]]:
    """从指定本地文件获取代理。

    文件格式::

        ip:port:https
        ip:port:http
        ip:port

    Args:
        filename: 代理缓存目录下的文件名。
        **kwargs: 未使用。

    Returns:
        代理字典列表。
    """
    proxies_list = []
    with open(os.path.join(proxy_path, filename)) as f:
        lines = f.readlines()

    for line in lines:
        line = line.strip()
        if not line:
            continue
        # 解析
        auth = ""
        if "@" in line:
            auth, line = line.split("@")
        #
        items = line.split(":")
        if len(items) < 2:
            continue

        ip, port, *protocol = items
        if not all([port, ip]):
            continue
        if auth:
            ip = f"{auth}@{ip}"
        if not protocol:
            proxies = {
                "https": f"http://{ip}:{port}",
                "http": f"http://{ip}:{port}",
            }
        else:
            proxies = {protocol[0]: f"{protocol[0]}://{ip}:{port}"}
        proxies_list.append(proxies)

    return proxies_list


def get_proxy_from_redis(proxy_source_url: str, **kwargs: Any) -> list[dict[str, str]]:
    """从指定 redis 地址获取代理。

    redis 存储结构为 zset，成员为 ``ip:port``，分值为时间戳。

    Args:
        proxy_source_url: redis 地址，如 ``redis://:passwd@host:ip/db``。
        **kwargs: 必须包含 ``redis_proxies_key``，即存储代理的 zset 键名。

    Returns:
        代理字典列表，如
        ``[{'http':'http://xxx.xxx.xxx:xxx', 'https':'http://xxx.xxx.xxx.xxx:xxx'}]``。

    Raises:
        AssertionError: 未指定 ``redis_proxies_key``。
    """
    redis_conn = redis.Redis.from_url(proxy_source_url)
    key = kwargs.get("redis_proxies_key")
    assert key, "从redis中获取代理 需要指定 redis_proxies_key"
    proxies = redis_conn.zrange(key, 0, -1)
    proxies_list = []
    for proxy in proxies:
        if isinstance(proxy, bytes):
            proxy = proxy.decode()
        proxies_list.append({"https": f"http://{proxy}", "http": f"http://{proxy}"})
    return proxies_list


def check_proxy(
    ip: str = "",
    port: int | str = "",
    proxies: dict[str, str] | None = None,
    type: int = 0,
    timeout: float = 5,
    logger: Log | logging.Logger | None = None,
    show_error_log: bool = True,
    **kwargs: Any,
) -> int:
    """代理有效性检查。

    Args:
        ip: 代理 ip。
        port: 代理端口。
        proxies: 代理字典，按 requests 方式检测且为空时由 ip 和 port 生成。
        type: 检测方式，0 为 socket 连接（需同时提供 ip 和 port），1 为 requests 请求。
        timeout: 超时时间，单位秒。
        logger: 日志处理器，默认 ``log``。
        show_error_log: 检测失败时是否输出日志。
        **kwargs: 未使用。

    Returns:
        1 表示有效，0 表示无效。
    """
    if not logger:
        logger = log
    ok = 0
    if type == 0 and ip and port:
        # socket检测成功 不代表代理一定可用 Connection closed by foreign host.
        # 这种情况就不行
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sk:
            sk.settimeout(timeout)
            try:
                # 必须检测 否则代理永远不刷新
                sk.connect((ip, int(port)))
                ok = 1
            except Exception as e:
                if show_error_log:
                    logger.debug("check proxy failed: %s %s:%s", e, ip, port)
            sk.close()
    else:
        if not proxies:
            proxies = {
                "http": f"http://{ip}:{port}",
                "https": f"http://{ip}:{port}",
            }
        try:
            r = requests.get(
                "http://www.baidu.com", proxies=proxies, timeout=timeout, stream=True
            )
            ok = 1
            r.close()
        except Exception as e:
            if show_error_log:
                logger.debug("check proxy failed: %s %s:%s %s", e, ip, port, proxies)
    return ok


class ProxyItem:
    """单个代理对象"""

    # 代理标记
    proxy_tag_list = (-1, 0, 1)

    def __init__(
        self,
        proxies: dict[str, str] | None = None,
        valid_timeout: float = 20,
        check_interval: float = 180,
        max_proxy_use_num: int = 10000,
        delay: float = 30,
        use_interval: float | None = None,
        **kwargs: Any,
    ) -> None:
        """初始化代理对象。

        Args:
            proxies: 代理字典，如 ``{"http": ..., "https": ...}``。
            valid_timeout: 代理检测超时时间，单位秒，小于等于 0 时不检测有效性。
            check_interval: 检测间隔，单位秒。
            max_proxy_use_num: 最大被使用次数，小于等于 0 时不限制。
            delay: 被标记为延迟使用后的延迟时间，单位秒。
            use_interval: 使用间隔，单位秒，默认不限制。
            **kwargs: 未使用，兼容代理池透传的参数。
        """
        # {"http": ..., "https": ...}
        self.proxies = proxies
        # 检测超时时间 秒
        self.valid_timeout = valid_timeout
        # 检测间隔 秒
        self.check_interval = check_interval

        # 标记  0:正常 -1:丢弃  1: 待会再用 ...
        self.flag = 0
        # 上次状态变化时间
        self.flag_ts = 0
        # 上次更新时间 有效时间
        self.update_ts = 0
        # 最大被使用次数
        self.max_proxy_use_num = max_proxy_use_num
        # 被使用次数记录
        self.use_num = 0
        # 延迟使用时间
        self.delay = delay
        # 使用间隔 单位秒
        self.use_interval = use_interval
        # 使用时间
        self.use_ts: float = 0

        self.proxy_args = self.parse_proxies(self.proxies)
        self.proxy_ip = self.proxy_args["ip"]
        self.proxy_port = self.proxy_args["port"]
        self.proxy_ip_port = f"{self.proxy_ip}:{self.proxy_port}"
        if self.proxy_args["user"]:
            self.proxy_id = "{user}:{password}@{ip}:{port}".format(**self.proxy_args)
        else:
            self.proxy_id = self.proxy_ip_port

        # 日志处理器
        self.logger = log

    def get_proxies(self) -> dict[str, str] | None:
        """获取代理字典并累加使用次数。

        Returns:
            代理字典。
        """
        self.use_num += 1
        return self.proxies

    def is_delay(self) -> bool:
        """是否被标记为延迟使用。

        Returns:
            被标记为延迟使用时为 True。
        """
        return self.flag == 1

    def is_valid(self, force: int = 0, type: int = 0) -> int:
        """检测代理是否有效。

        Args:
            force: 是否忽略检测间隔强制检测。
            type: 检测方式，见 ``check_proxy``。

        Returns:
            1 有效，2 延时使用，0 无效（直接在代理池删除）。
        """
        if self.use_num > self.max_proxy_use_num > 0:
            self.logger.debug("代理达到最大使用次数: %s %s", self.use_num, self.proxies)
            return 0
        if self.flag == -1:
            self.logger.debug("代理被标记 -1 丢弃 %s", self.proxies)
            return 0
        if self.delay > 0 and self.flag == 1:
            if time.time() - self.flag_ts < self.delay:
                self.logger.debug("代理被标记 1 延迟 %s", self.proxies)
                return 2
            self.flag = 0
            self.logger.debug("延迟代理释放: %s", self.proxies)
        if self.use_interval and time.time() - self.use_ts < self.use_interval:
            return 2
        if not force and time.time() - self.update_ts < self.check_interval:
            return 1
        if self.valid_timeout > 0:
            ok = check_proxy(
                proxies=self.proxies,
                type=type,
                timeout=self.valid_timeout,
                logger=self.logger,
            )
        else:
            ok = 1
        self.update_ts = time.time()
        return ok

    @classmethod
    def parse_proxies(
        cls, proxies: dict[str, str] | str | bytes | None
    ) -> dict[str, str | list[str]]:
        """分解代理组成部分。

        Args:
            proxies: 代理字典或其 JSON 字符串。

        Returns:
            包含 protocol、ip、port、user、password、ip_port 的字典，
            代理为空时返回空字典。
        """
        if not proxies:
            return {}
        if isinstance(proxies, (str, bytes)):
            proxies = json.loads(proxies)
        protocol = list(proxies.keys())
        if not protocol:
            return {}
        _url = cast(str, proxies.get(protocol[0]))
        if not _url.startswith("http"):
            _url = "http://" + _url
        _url_parse = parse.urlparse(_url)
        netloc = _url_parse.netloc
        if "@" in netloc:
            netloc_auth, netloc_host = netloc.split("@")
        else:
            netloc_auth, netloc_host = "", netloc
        ip, *port = netloc_host.split(":")
        port = port[0] if port else "80"
        user, *password = netloc_auth.split(":")
        password = password[0] if password else ""
        return {
            "protocol": protocol,
            "ip": ip,
            "port": port,
            "user": user,
            "password": password,
            "ip_port": f"{ip}:{port}",
        }


class ProxyPoolBase:
    """旧版代理池基类。"""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        """初始化代理池，基类不做处理。

        Args:
            *args: 未使用。
            **kwargs: 未使用。
        """

    def get(self, *args: Any, **kwargs: Any) -> dict[str, str] | None:
        """获取代理。

        Args:
            *args: 由子类定义。
            **kwargs: 由子类定义。

        Returns:
            代理字典。

        Raises:
            NotImplementedError: 子类未实现。
        """
        raise NotImplementedError


class ProxyPool(ProxyPoolBase):
    """代理池"""

    def __init__(self, **kwargs: Any) -> None:
        """初始化代理池。

        Args:
            **kwargs: 代理池参数，同时透传给 ``ProxyItem`` 和 ``get_proxy_from_url``：

                - size: 代理池大小，-1 为不限制。
                - proxy_source_url: 代理文件地址，支持列表，默认 ``PROXY_EXTRACT_API``。
                - proxy_instance: 提供代理的实例。
                - reset_interval: 代理池重置间隔，最小间隔。
                - reset_interval_max: 代理池重置间隔，最大间隔，默认 180 秒。
                - check_valid: 是否在获取代理时进行检测有效性。
                - local_proxy_file_cache_timeout: 本地缓存的代理文件超时时间。
                - logger: 日志处理器，默认 ``log``。
        """
        kwargs.setdefault("size", -1)
        kwargs.setdefault("proxy_source_url", setting.PROXY_EXTRACT_API)

        super().__init__(**kwargs)
        # 队列最大长度
        self.max_queue_size = kwargs.get("size", -1)
        # 实际代理数量
        self.real_max_proxy_count = 1000
        # 代理可用最大次数
        # 代理获取地址 http://localhost/proxy.txt
        self.proxy_source_url = kwargs.get("proxy_source_url", [])
        if not isinstance(self.proxy_source_url, list):
            self.proxy_source_url = [self.proxy_source_url]
            self.proxy_source_url = [x for x in self.proxy_source_url if x]
            self.proxy_source_url = list(set(self.proxy_source_url))
            kwargs.update({"proxy_source_url": self.proxy_source_url})
        # 处理日志
        self.logger = kwargs.get("logger") or log
        kwargs["logger"] = self.logger
        if not self.proxy_source_url:
            self.logger.warning("need set proxy_source_url or proxy_instance")

        # 代理池重置间隔
        self.reset_interval = kwargs.get("reset_interval", 5)
        # 强制重置一下代理 添加新的代理进来 防止一直使用旧的被封的代理
        self.reset_interval_max = kwargs.get("reset_interval_max", 180)
        # 是否监测代理有效性
        self.check_valid = kwargs.get("check_valid", True)

        # 代理队列
        self.proxy_queue = None
        # {代理id: ProxyItem, ...}
        self.proxy_dict = {}
        # 失效代理队列
        self.invalid_proxy_dict = {}

        self.kwargs = kwargs

        # 重置代理池锁
        self.reset_lock = None
        # 重置时间
        self.last_reset_time = 0
        # 重置的太快了  计数
        self.reset_fast_count = 0
        # 计数 获取代理重试3次仍然失败 次数
        self.no_valid_proxy_times = 0

        # 上次获取代理时间
        self.last_get_ts = time.time()

        # 记录ProxyItem的update_ts 防止由于重置太快导致重复检测有效性
        self.proxy_item_update_ts_dict = {}

        # 警告
        self.warn_flag = False

    def warn(self) -> None:
        """首次调用时设置告警标记。"""
        if not self.warn_flag:
            for url in self.proxy_source_url:
                if "zhima" in url:
                    continue
            self.warn_flag = True
        return

    @property
    def queue_size(self) -> int:
        """当前代理池中代理数量。"""
        return self.proxy_queue.qsize() if self.proxy_queue is not None else 0

    def clear(self) -> None:
        """清空代理池，并清理过期的失效代理和检测时间记录。"""
        self.proxy_queue = None
        # {代理ip: ProxyItem, ...}
        self.proxy_dict = {}
        # 清理失效代理集合
        _limit = datetime.datetime.now() - datetime.timedelta(minutes=10)
        self.invalid_proxy_dict = {
            k: v for k, v in self.invalid_proxy_dict.items() if v > _limit
        }
        # 清理超时的update_ts记录
        _limit = time.time() - 600
        self.proxy_item_update_ts_dict = {
            k: v for k, v in self.proxy_item_update_ts_dict.items() if v > _limit
        }
        return

    def get(self, retry: int = 0) -> dict[str, str] | None:
        """从代理池中获取代理。

        Args:
            retry: 已重试次数，内部递归使用。

        Returns:
            代理字典，重试 3 次仍无可用代理时返回 None。
        """
        retry += 1
        if retry > 3:
            self.no_valid_proxy_times += 1
            return None
        if time.time() - self.last_get_ts > 3 * 60:
            # 3分钟没有获取过 重置一下
            self._reset_proxy_pool_logged()
        self.last_get_ts = time.time()
        self.warn()

        proxy_item = self.get_random_proxy()
        if proxy_item:
            proxies = self._take_proxy(proxy_item)
            if proxies is not None:
                return proxies
        else:
            self._reset_proxy_pool_logged()

        if self.no_valid_proxy_times >= 5:
            # 解决bug: 当爬虫仅剩一个任务时 由于只有一个线程检测代理
            # 而不可用代理又刚好很多（时间越长越多） 可能出现一直获取不到代理的情况
            # 导致爬虫烂尾
            self._reset_proxy_pool_logged()
        return self.get(retry)

    get_proxy = get

    def _reset_proxy_pool_logged(self) -> None:
        """重置代理池，失败时只记录日志，不影响本次获取。"""
        try:
            self.reset_proxy_pool()
        except Exception as e:
            self.logger.exception(e)

    def _take_proxy(self, proxy_item: ProxyItem) -> dict[str, str] | None:
        """检查代理并取用，代理暂不可用时返回 None。

        可用或无需检测的代理会被放回代理池；失效代理移入失效集合。
        """
        if not self.check_valid:
            proxies = proxy_item.get_proxies()
            self.put_proxy_item(proxy_item)
            return proxies

        is_valid = proxy_item.is_valid()
        if not is_valid:
            self.proxy_dict.pop(proxy_item.proxy_id, "")
            self.invalid_proxy_dict[proxy_item.proxy_id] = datetime.datetime.now()
            return None

        self.proxy_item_update_ts_dict[proxy_item.proxy_id] = proxy_item.update_ts
        proxies = proxy_item.get_proxies()
        self.put_proxy_item(proxy_item)
        if is_valid != 1:
            return None
        if proxy_item.use_interval:
            proxy_item.use_ts = time.time()
        return proxies

    def get_random_proxy(self) -> ProxyItem | None:
        """随机获取代理。

        Returns:
            代理对象，代理池为空时返回 None。
        """
        if self.proxy_queue is not None:
            if random.random() < 0.5:
                # 一半概率检查 这是个高频操作 优化一下
                if time.time() - self.last_reset_time > self.reset_interval_max:
                    self.reset_proxy_pool(force=True)
                else:
                    min_q_size = (
                        min(self.max_queue_size / 2, self.real_max_proxy_count / 2)
                        if self.max_queue_size > 0
                        else self.real_max_proxy_count / 2
                    )
                    if self.proxy_queue.qsize() < min_q_size:
                        self.reset_proxy_pool()
            try:
                return self.proxy_queue.get_nowait()
            except Exception:
                pass
        return None

    def append_proxies(
        self, proxies_list: list[dict[str, str]] | dict[str, str]
    ) -> int:
        """添加代理到代理池。

        Args:
            proxies_list: 代理字典或其列表，已存在或已失效的代理会被跳过。

        Returns:
            实际添加的代理数量。
        """
        count = 0
        if not isinstance(proxies_list, list):
            proxies_list = [proxies_list]
        for proxies in proxies_list:
            if proxies:
                proxy_item = ProxyItem(proxies=proxies, **self.kwargs)
                # 增加失效判断 2018/12/18
                if proxy_item.proxy_id in self.invalid_proxy_dict:
                    continue
                if proxy_item.proxy_id not in self.proxy_dict:
                    # 补充update_ts
                    if not proxy_item.update_ts:
                        proxy_item.update_ts = self.proxy_item_update_ts_dict.get(
                            proxy_item.proxy_id, 0
                        )
                    self.put_proxy_item(proxy_item)
                    self.proxy_dict[proxy_item.proxy_id] = proxy_item
                    count += 1
        return count

    def put_proxy_item(self, proxy_item: ProxyItem) -> None:
        """添加 ProxyItem 到代理池。

        Args:
            proxy_item: 代理对象。
        """
        if self.proxy_queue is None:
            raise RuntimeError("代理池尚未初始化，请先调用 reset_proxy_pool")
        self.proxy_queue.put_nowait(proxy_item)

    def reset_proxy_pool(self, force: bool = False) -> None:
        """重置代理池。

        Args:
            force: 是否强制重置代理池。
        """
        if not self.reset_lock:
            # 必须用时调用 否则 可能存在 gevent patch前 threading就已经被导入
            # 导致的Rlock patch失效
            import threading

            self.reset_lock = threading.RLock()
        with self.reset_lock:
            if (
                force
                or self.proxy_queue is None
                or (
                    self.max_queue_size > 0
                    and self.proxy_queue.qsize() < self.max_queue_size / 2
                )
                or (
                    self.max_queue_size < 0
                    and self.proxy_queue.qsize() < self.real_max_proxy_count / 2
                )
                or self.no_valid_proxy_times >= 5
            ):
                if time.time() - self.last_reset_time < self.reset_interval:
                    self.reset_fast_count += 1
                    if self.reset_fast_count % 10 == 0:
                        self.logger.debug(
                            "代理池重置的太快了:) %s", self.reset_fast_count
                        )
                        time.sleep(1)
                else:
                    self.clear()
                    if self.proxy_queue is None:
                        import queue

                        self.proxy_queue = queue.Queue()
                    # TODO 这里获取到的可能重复
                    proxies_list = get_proxy_from_url(**self.kwargs)
                    self.real_max_proxy_count = len(proxies_list)
                    if 0 < self.max_queue_size < self.real_max_proxy_count:
                        proxies_list = random.sample(proxies_list, self.max_queue_size)
                    _valid_count = self.append_proxies(proxies_list)
                    self.last_reset_time = time.time()
                    self.no_valid_proxy_times = 0
                    self.logger.debug(
                        "重置代理池成功: 获取%s, 成功添加%s, 失效%s,  当前代理数%s,",
                        len(proxies_list),
                        _valid_count,
                        len(self.invalid_proxy_dict),
                        len(self.proxy_dict),
                    )
        return

    def tag_proxy(
        self,
        proxies_list: list[dict[str, str]] | dict[str, str],
        flag: int,
        *,
        delay: float = 30,
    ) -> bool:
        """对代理进行标记。

        Args:
            proxies_list: 代理字典或其列表。
            flag: 标记，-1 废弃，1 延迟使用，0 正常。
            delay: 延迟时间，单位秒。

        Returns:
            标记无效或代理为空时返回 False，否则返回 True。
        """
        if int(flag) not in ProxyItem.proxy_tag_list or not proxies_list:
            return False
        if not isinstance(proxies_list, list):
            proxies_list = [proxies_list]
        for proxies in proxies_list:
            if not proxies:
                continue
            proxy_id = ProxyItem(proxies).proxy_id
            if proxy_id not in self.proxy_dict:
                continue
            self.proxy_dict[proxy_id].flag = flag
            self.proxy_dict[proxy_id].flag_ts = time.time()
            self.proxy_dict[proxy_id].delay = delay

        return True

    def get_proxy_item(
        self, proxy_id: str = "", proxies: dict[str, str] | None = None
    ) -> ProxyItem | None:
        """获取代理对象。

        Args:
            proxy_id: 代理 id，优先使用。
            proxies: 代理字典。

        Returns:
            代理对象，不存在时返回 None。
        """
        if proxy_id:
            return self.proxy_dict.get(proxy_id)
        if proxies:
            proxy_id = ProxyItem(proxies).proxy_id
            return self.proxy_dict.get(proxy_id)
        return None

    def copy(self) -> ProxyPool:
        """用相同参数创建一个新的代理池。

        Returns:
            新的代理池。
        """
        return ProxyPool(**self.kwargs)

    def all(self) -> list[dict[str, str]]:
        """获取当前代理池中的全部代理。

        Returns:
            代理字典列表，每次调用都会重新从代理源获取。
        """
        return get_proxy_from_url(**self.kwargs)
