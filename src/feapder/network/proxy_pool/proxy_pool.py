"""通过 API 提取代理的内存代理池。

Created on 2022/10/19 10:40 AM
@author: Boris
@email: boris_liu@foxmail.com
"""

from __future__ import annotations

from queue import Queue
from typing import Any

import requests

import feapder.setting as setting
from feapder.network.proxy_pool.base import BaseProxyPool
from feapder.utils import metrics, tools


class ProxyPool(BaseProxyPool):
    r"""通过API提取代理，存储在内存中，无代理时会自动提取。

    API返回的代理以 \r\n 分隔。
    """

    def __init__(self, proxy_api: str | None = None, **kwargs: Any) -> None:
        """初始化代理池。

        Args:
            proxy_api: 代理提取地址，为空时使用配置 ``PROXY_EXTRACT_API``。
            **kwargs: 未使用，兼容其他代理池的参数。
        """
        self.proxy_api = proxy_api or setting.PROXY_EXTRACT_API
        self.proxy_queue: Queue[str] = Queue()

    def format_proxy(self, proxy: str) -> dict[str, str]:
        """把 ``ip:port`` 格式的代理转为 requests 使用的代理字典。

        Args:
            proxy: 代理，格式为 ``ip:port``。

        Returns:
            代理字典，格式如 ``{"http": "http://ip:port", "https": "http://ip:port"}``。
        """
        return {"http": "http://" + proxy, "https": "http://" + proxy}

    @tools.retry(3, interval=5)
    def pull_proxies(self) -> list[str]:
        r"""从代理 API 提取一批代理，失败时重试 3 次。

        Returns:
            ``ip:port`` 格式的代理列表，按 ``\r\n`` 分隔得到。

        Raises:
            ValueError: 未配置代理提取接口。
            Exception: API 返回为空或返回了 JSON（通常是错误信息）。
        """
        if not self.proxy_api:
            raise ValueError("未配置代理提取接口 PROXY_EXTRACT_API")
        resp = requests.get(self.proxy_api)
        proxies = resp.text.strip()
        resp.close()
        if "{" in proxies or not proxies:
            raise Exception("获取代理失败", proxies)
        # 使用 /r/n 分隔
        return proxies.split("\r\n")

    def get_proxy(self) -> dict[str, str]:
        """轮流获取代理，代理池为空时先从 API 提取。

        Returns:
            代理字典，格式如 ``{"http": "http://ip:port", "https": "http://ip:port"}``。

        Raises:
            Exception: 获取代理失败，同时会发送告警消息。
        """
        try:
            if self.proxy_queue.empty():
                proxies = self.pull_proxies()
                for proxy in proxies:
                    self.proxy_queue.put_nowait(proxy)
                    metrics.emit_counter("total", 1, classify="proxy")

            proxy = self.proxy_queue.get_nowait()
            self.proxy_queue.put_nowait(proxy)

            metrics.emit_counter("used_times", 1, classify="proxy")

            return self.format_proxy(proxy)
        except Exception as e:
            # pull_proxies 失败时抛出的就是 Exception，无法再收窄
            tools.send_msg("获取代理失败", level="warning")
            raise Exception("获取代理失败", e) from e

    def del_proxy(self, proxy: str) -> None:
        """删除代理。

        Args:
            proxy: 代理，格式为 ``ip:port``。
        """
        if proxy in self.proxy_queue.queue:
            self.proxy_queue.queue.remove(proxy)
            metrics.emit_counter("invalid", 1, classify="proxy")
