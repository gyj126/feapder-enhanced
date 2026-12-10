"""基于 Playwright 的浏览器驱动。

Created on 2022/9/7 4:11 PM
@author: Boris
@email: boris_liu@foxmail.com
"""

from __future__ import annotations

import json
import os
import re
from collections import defaultdict
from types import TracebackType
from typing import TYPE_CHECKING, Any, Callable, Literal, cast

from playwright.sync_api import (
    Browser,
    BrowserContext,
    Page,
    Playwright,
    ProxySettings,
    Response,
    ViewportSize,
    sync_playwright,
)

from feapder.utils import tools
from feapder.utils.log import log
from feapder.utils.webdriver.webdirver import (
    InterceptRequest,
    InterceptResponse,
    WebDriver,
)

if TYPE_CHECKING:
    from playwright._impl._api_structures import SetCookieParam


class PlaywrightDriver(WebDriver):
    """基于 Playwright 的浏览器驱动，支持拦截接口响应。"""

    # 均在 __init__ 调用的 _setup 中创建
    driver: Playwright
    browser: Browser
    context: BrowserContext
    page: Page

    def __init__(
        self,
        *,
        page_on_event_callback: dict[str, Callable] | None = None,
        storage_state_path: str | None = None,
        driver_type: Literal["chromium", "firefox", "webkit"] = "chromium",
        url_regexes: list[str] | None = None,
        save_all: bool = False,
        **kwargs: Any,
    ) -> None:
        """初始化并启动浏览器。

        Args:
            page_on_event_callback: ``page.on()`` 事件的回调，
                如 ``{"dialog": lambda dialog: dialog.accept()}``。
            storage_state_path: 保存浏览器状态的路径。
            driver_type: 浏览器类型，chromium、firefox 或 webkit。
            url_regexes: 需要拦截的接口地址正则。
            save_all: 是否保存所有拦截的响应，默认只保存最后一个。
            **kwargs: 透传给 WebDriver 的公共参数。
        """
        super().__init__(**kwargs)
        self.url = None
        self.storage_state_path = storage_state_path

        self._browser_type = driver_type or "chromium"
        self._page_on_event_callback = page_on_event_callback
        self._url_regexes = url_regexes
        self._save_all = save_all

        if self._save_all and self._url_regexes:
            log.warning(
                "获取完拦截的数据后, "
                "请主动调用PlaywrightDriver的clear_cache()方法清空拦截的数据，"
                "否则数据会一直累加，导致内存溢出"
            )
            self._cache_data: dict[str, Any] = defaultdict(list)
        else:
            self._cache_data = {}

        self._setup()

    def _setup(self) -> None:
        # 处理参数
        if self._proxy:
            raw_proxy = self._proxy if isinstance(self._proxy, str) else self._proxy()
            proxy = self.format_context_proxy(raw_proxy)
        else:
            proxy = None

        user_agent = (
            self._user_agent() if callable(self._user_agent) else self._user_agent
        )

        view_size = (
            ViewportSize(width=self._window_size[0], height=self._window_size[1])
            if self._window_size
            else None
        )

        # 初始化浏览器对象
        self.driver = sync_playwright().start()
        self.browser = getattr(self.driver, self._browser_type).launch(
            headless=self._headless,
            args=["--no-sandbox"],
            proxy=proxy,
            executable_path=self._executable_path,
            downloads_path=self._download_path,
        )

        if self.storage_state_path and os.path.exists(self.storage_state_path):
            self.context = self.browser.new_context(
                user_agent=user_agent,
                screen=view_size,
                viewport=view_size,
                proxy=proxy,
                storage_state=self.storage_state_path,
            )
        else:
            self.context = self.browser.new_context(
                user_agent=user_agent,
                screen=view_size,
                viewport=view_size,
                proxy=proxy,
            )

        if self._use_stealth_js:
            path = os.path.join(os.path.dirname(__file__), "../js/stealth.min.js")
            self.context.add_init_script(path=path)

        self.page = self.context.new_page()
        self.page.set_default_timeout(self._timeout * 1000)

        if self._page_on_event_callback:
            for event, callback in self._page_on_event_callback.items():
                self.page.on(event, callback)

        if self._url_regexes:
            self.page.on("response", self.on_response)

    def __enter__(self) -> PlaywrightDriver:
        """返回自身。"""
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> bool:
        """记录异常并关闭浏览器；返回 True，with 块中的异常不会向外抛出。"""
        if exc_val:
            log.error(exc_val)

        self.quit()
        return True

    def format_context_proxy(self, proxy: str) -> ProxySettings:
        """把代理字符串转为 Playwright 的代理配置。

        Args:
            proxy: ``username:password@ip:port`` 或 ``ip:port``。

        Returns:
            包含 server，以及可选 username、password 的代理配置。
            server 形如 ``http://ip:port`` 或 ``socks5://ip:port``，
            简写 ``ip:port`` 视为 HTTP 代理。
        """
        if "@" in proxy:
            certification, _proxy = proxy.split("@")
            username, password = certification.split(":")

            context_proxy = ProxySettings(
                server=_proxy,
                username=username,
                password=password,
            )
        else:
            context_proxy = ProxySettings(server=proxy)

        return context_proxy

    def save_storage_stage(self) -> None:
        """把浏览器状态保存到 storage_state_path。"""
        if self.storage_state_path:
            os.makedirs(os.path.dirname(self.storage_state_path), exist_ok=True)
            self.context.storage_state(path=self.storage_state_path)

    def quit(self) -> None:
        """关闭页面、上下文与浏览器。"""
        self.page.close()
        self.context.close()
        self.browser.close()
        self.driver.stop()

    @property
    def domain(self) -> str:
        """当前页面的域名。"""
        return tools.get_domain(self.url or self.page.url)

    @property
    def cookies(self) -> dict[str, str]:
        """当前上下文的 cookie，形如 ``{name: value}``。"""
        cookies_json = {}
        for cookie in self.page.context.cookies():
            cookies_json[cookie["name"]] = cookie["value"]

        return cookies_json

    @cookies.setter
    def cookies(self, val: dict | list[dict]) -> None:
        # val 为 {name: value}，或 Playwright 的 cookie 列表：
        # [{name, value, url, domain, path, expires, httpOnly, secure, sameSite}]
        if isinstance(val, list):
            self.page.context.add_cookies(cast("list[SetCookieParam]", val))
        else:
            cookies: list[SetCookieParam] = [
                {"name": key, "value": value, "url": self.url or self.page.url}
                for key, value in val.items()
            ]
            self.page.context.add_cookies(cookies)

    @property
    def user_agent(self) -> str:
        """当前页面的 user_agent。"""
        return self.page.evaluate("() => navigator.userAgent")

    def on_response(self, response: Response) -> None:
        """缓存地址匹配 url_regexes 的响应。"""
        for regex in self._url_regexes or ():
            if re.search(regex, response.request.url):
                intercept_request = InterceptRequest(
                    url=response.request.url,
                    headers=response.request.headers,
                    data=response.request.post_data,
                )

                intercept_response = InterceptResponse(
                    request=intercept_request,
                    url=response.url,
                    headers=response.headers,
                    content=response.body(),
                    status_code=response.status,
                )
                if self._save_all:
                    self._cache_data[regex].append(intercept_response)
                else:
                    self._cache_data[regex] = intercept_response

    def get_response(self, url_regex: str) -> InterceptResponse | None:
        """返回最近一次拦截到的匹配响应，没有时返回 None。"""
        if self._save_all:
            response_list = self._cache_data.get(url_regex)
            if response_list:
                return response_list[-1]
        return self._cache_data.get(url_regex)

    def get_all_response(self, url_regex: str) -> list[InterceptResponse]:
        """返回所有拦截到的匹配响应，仅在 save_all=True 时有效。"""
        response_list = self._cache_data.get(url_regex, [])
        if not isinstance(response_list, list):
            return [response_list]
        return response_list

    def get_text(self, url_regex: str) -> str | None:
        """返回最近一次匹配响应的文本，没有时返回 None。"""
        response = self.get_response(url_regex)
        return response.content.decode() if response else None

    def get_all_text(self, url_regex: str) -> list[str]:
        """返回所有匹配响应的文本，仅在 save_all=True 时有效。"""
        return [
            response.content.decode() for response in self.get_all_response(url_regex)
        ]

    def get_json(self, url_regex: str) -> Any:  # noqa: ANN401 JSON 结构由接口决定
        """返回最近一次匹配响应解析后的 JSON，没有时返回 None。"""
        text = self.get_text(url_regex)
        return json.loads(text) if text is not None else None

    def get_all_json(self, url_regex: str) -> list[Any]:
        """返回所有匹配响应解析后的 JSON，仅在 save_all=True 时有效。"""
        return [json.loads(text) for text in self.get_all_text(url_regex)]

    def clear_cache(self) -> None:
        """清空拦截缓存。"""
        self._cache_data = defaultdict(list)
