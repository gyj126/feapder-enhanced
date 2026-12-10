"""下载器基类。"""

from __future__ import annotations

import abc
from abc import ABC
from typing import TYPE_CHECKING

from feapder.network.response import Response

if TYPE_CHECKING:
    from feapder.network.request import Request
    from feapder.utils.webdriver.webdirver import WebDriver


class Downloader:
    """下载器基类，负责把请求转换为响应。"""

    @abc.abstractmethod
    def download(self, request: Request) -> Response:
        """下载请求。

        Args:
            request: 待下载的请求。

        Returns:
            下载得到的响应。

        Raises:
            NotImplementedError: 子类未实现。
        """
        raise NotImplementedError

    def close(self, response: Response) -> None:
        """释放响应占用的资源，默认不做处理。

        Args:
            response: 待释放的响应。
        """


class RenderDownloader(Downloader, ABC):
    """浏览器渲染下载器基类。"""

    def put_back(self, driver: WebDriver) -> None:
        """释放浏览器对象。

        Args:
            driver: 待归还的浏览器。
        """

    def close(self, driver: WebDriver | None) -> None:  # ty: ignore[incompatible-method-override]  上游公开的扩展点，渲染下载器关闭的是浏览器而非响应
        """关闭浏览器。

        Args:
            driver: 待关闭的浏览器，为空时不处理。
        """

    def close_all(self) -> None:
        """关闭所有浏览器。"""
