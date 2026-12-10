"""浏览器驱动的公共基类与拦截数据结构。

Created on 2022/9/7 4:27 PM
@author: Boris
@email: boris_liu@foxmail.com
"""

from __future__ import annotations

import abc
from typing import Any, Callable

from feapder import setting


class InterceptRequest:
    """被拦截的请求。"""

    def __init__(self, url: str, data: Any, headers: dict) -> None:  # noqa: ANN401 请求体格式由页面决定
        """初始化请求。

        Args:
            url: 请求地址。
            data: 请求体。
            headers: 请求头。
        """
        self.url = url
        self.data = data
        self.headers = headers


class InterceptResponse:
    """被拦截的响应。"""

    def __init__(
        self,
        request: InterceptRequest,
        url: str,
        headers: dict,
        content: Any,  # noqa: ANN401 响应体格式由页面决定
        status_code: int,
    ) -> None:
        """初始化响应。

        Args:
            request: 对应的请求。
            url: 响应地址。
            headers: 响应头。
            content: 响应体。
            status_code: 状态码。
        """
        self.request = request
        self.url = url
        self.headers = headers
        self.content = content
        self.status_code = status_code


class WebDriver:
    """浏览器驱动的公共参数，支持 chrome、edge、phantomjs 和 firefox。"""

    def __init__(
        self,
        load_images: bool = True,
        user_agent: str | Callable[[], str] | None = None,
        proxy: str | Callable[[], str] | None = None,
        headless: bool = False,
        driver_type: str | None = None,
        timeout: float = 16,
        window_size: tuple[int, int] | None = (1024, 800),
        executable_path: str | None = None,
        custom_argument: list[str] | None = None,
        download_path: str | None = None,
        auto_install_driver: bool = True,
        use_stealth_js: bool = True,
        **kwargs: Any,
    ) -> None:
        """初始化公共参数。

        Args:
            load_images: 是否加载图片。
            user_agent: user_agent 字符串，或返回 user_agent 的无参函数。
            proxy: ``xxx.xxx.xxx.xxx:xxxx`` 形式的代理，或返回代理地址的无参函数。
            headless: 是否启用无头模式。
            driver_type: 浏览器类型，CHROME、EDGE、PHANTOMJS 或 FIREFOX。
            timeout: 请求超时时间（秒）。
            window_size: 窗口大小，为 None 时不设置。
            executable_path: 浏览器路径，默认为默认路径。
            custom_argument: 自定义浏览器启动参数。
            download_path: 文件下载保存路径，指定后不再出现“保留/放弃”提示，
                仅对 Chrome 有效。
            auto_install_driver: 是否自动下载浏览器驱动，支持 chrome 和 firefox。
            use_stealth_js: 是否使用 stealth.min.js 隐藏浏览器特征。
            **kwargs: 子类使用的其他参数。
        """
        self._load_images = load_images
        self._user_agent = user_agent or setting.DEFAULT_USERAGENT
        self._proxy = proxy
        self._headless = headless
        self._timeout = timeout
        self._window_size = window_size
        self._executable_path = executable_path
        self._custom_argument = custom_argument
        self._download_path = download_path
        self._auto_install_driver = auto_install_driver
        self._use_stealth_js = use_stealth_js
        self._driver_type = driver_type
        self._kwargs = kwargs

    @abc.abstractmethod
    def quit(self) -> None:
        """关闭浏览器。"""
