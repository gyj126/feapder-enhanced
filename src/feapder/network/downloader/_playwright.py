"""基于 Playwright 的浏览器渲染下载器。

Created on 2022/9/7 4:05 PM
@author: Boris
@email: boris_liu@foxmail.com
"""

from __future__ import annotations

from typing import TYPE_CHECKING, cast

import feapder.setting as setting
import feapder.utils.tools as tools
from feapder.network.downloader.base import RenderDownloader
from feapder.network.response import Response
from feapder.utils.webdriver import PlaywrightDriver, WebDriverPool

if TYPE_CHECKING:
    from feapder.network.request import Request
    from feapder.utils.webdriver.webdirver import WebDriver


class PlaywrightDownloader(RenderDownloader):
    """使用 Playwright 浏览器渲染页面的下载器，每个线程独享一个浏览器。"""

    webdriver_pool: WebDriverPool | None = None

    @property
    def _webdriver_pool(self) -> WebDriverPool:
        if not self.__class__.webdriver_pool:
            self.__class__.webdriver_pool = WebDriverPool(
                **setting.PLAYWRIGHT, driver_cls=PlaywrightDriver, thread_safe=True
            )

        return self.__class__.webdriver_pool

    def download(self, request: Request) -> Response:
        """用浏览器打开请求地址并把渲染后的页面封装为响应。

        代理和 user_agent 的优先级均为：请求自定义 > 配置文件 > 随机。

        Args:
            request: 待下载的请求。

        Returns:
            响应，状态码取自页面导航结果，``driver`` / ``browser`` 属性为所用浏览器。

        Raises:
            Exception: 浏览器操作失败，此时浏览器已从池中移除。
        """
        # 代理优先级 自定义 > 配置文件 > 随机
        if request.custom_proxies:
            proxy = request.get_proxy()
        elif setting.PLAYWRIGHT.get("proxy"):
            proxy = setting.PLAYWRIGHT.get("proxy")
        else:
            proxy = request.get_proxy()

        # user_agent优先级 自定义 > 配置文件 > 随机
        if request.custom_ua:
            user_agent = request.get_user_agent()
        elif setting.PLAYWRIGHT.get("user_agent"):
            user_agent = setting.PLAYWRIGHT.get("user_agent")
        else:
            user_agent = request.get_user_agent()

        cookies = request.get_cookies()
        url = request.url
        render_time = request.render_time or setting.PLAYWRIGHT.get("render_time")
        wait_until = setting.PLAYWRIGHT.get("wait_until") or "domcontentloaded"
        if request.get_params():
            url = tools.joint_url(url, request.get_params())

        # 浏览器池按 driver=PlaywrightDriver 创建
        driver = cast(
            PlaywrightDriver,
            self._webdriver_pool.get(user_agent=user_agent, proxy=proxy),
        )
        try:
            if cookies:
                driver.url = url
                driver.cookies = cookies
            http_response = driver.page.goto(url, wait_until=wait_until)
            if http_response is None:
                raise Exception(f"页面没有返回导航响应 url: {url}")
            status_code = http_response.status

            if render_time:
                tools.delay_time(render_time)

            html = driver.page.content()
            response = Response.from_dict(
                {
                    "url": driver.page.url,
                    "cookies": driver.cookies,
                    "_content": html.encode(),
                    "status_code": status_code,
                    "elapsed": 666,
                    "headers": {
                        "User-Agent": driver.user_agent,
                        "Cookie": tools.cookies2str(driver.cookies),
                    },
                }
            )

            response.driver = driver
            response.browser = driver
            return response
        except Exception as e:
            self._webdriver_pool.remove(driver)
            raise e

    def close(self, driver: WebDriver | None) -> None:
        """关闭浏览器并从池中移除。

        Args:
            driver: 待关闭的浏览器，为空时不处理。
        """
        if driver:
            self._webdriver_pool.remove(driver)

    def put_back(self, driver: WebDriver) -> None:
        """释放浏览器对象。

        Args:
            driver: 待归还到池中的浏览器。
        """
        self._webdriver_pool.put(driver)

    def close_all(self) -> None:
        """关闭所有浏览器，当前不支持，不做处理。"""
        # 不支持
        # self._webdriver_pool.close()
