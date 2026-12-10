"""基于 requests 的下载器。

Created on 2022/4/10 5:57 下午
@author: Boris
@email: boris_liu@foxmail.com
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import requests
from requests.adapters import HTTPAdapter

from feapder.network.downloader.base import Downloader
from feapder.network.response import Response

if TYPE_CHECKING:
    from feapder.network.request import Request


class RequestsDownloader(Downloader):
    """每次请求都通过 ``requests.request`` 发起的下载器。"""

    def download(self, request: Request) -> Response:
        """下载请求。

        Args:
            request: 待下载的请求。

        Returns:
            下载得到的响应。
        """
        response = requests.request(
            request.method,  # ty: ignore[invalid-argument-type]  下载前 make_requests_kwargs 已将 method 设为字符串
            request.url,
            **request.requests_kwargs,
        )
        return Response(response)


class RequestsSessionDownloader(Downloader):
    """所有实例共享同一个 ``requests.Session`` 的下载器。"""

    session: requests.Session | None = None

    @property
    def _session(self) -> requests.Session:
        if not self.__class__.session:
            self.__class__.session = requests.Session()
            # pool_connections: 缓存的 urllib3 连接池个数  pool_maxsize:
            # 连接池中保存的最大连接数
            http_adapter = HTTPAdapter(pool_connections=1000, pool_maxsize=1000)
            # 任何使用该session会话的 HTTP 请求，只要其 URL 是以给定的前缀开头，
            # 该传输适配器就会被使用到。
            self.__class__.session.mount("http", http_adapter)

        return self.__class__.session

    def download(self, request: Request) -> Response:
        """使用共享会话下载请求。

        Args:
            request: 待下载的请求。

        Returns:
            下载得到的响应。
        """
        response = self._session.request(
            request.method,  # ty: ignore[invalid-argument-type]  下载前 make_requests_kwargs 已将 method 设为字符串
            request.url,
            **request.requests_kwargs,
        )
        return Response(response)
