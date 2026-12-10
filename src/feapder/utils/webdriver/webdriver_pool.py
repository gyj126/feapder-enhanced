"""浏览器驱动池。

Created on 2021/3/18 4:59 下午
@author: Boris
@email: boris_liu@foxmail.com
"""

from __future__ import annotations

import queue
import threading
from typing import Any, cast

from feapder.utils.log import log
from feapder.utils.tools import singleton
from feapder.utils.webdriver.selenium_driver import SeleniumDriver
from feapder.utils.webdriver.webdirver import WebDriver


@singleton
class WebDriverPool:
    """浏览器驱动池（单例），按需创建驱动并在线程间复用。"""

    def __init__(
        self,
        pool_size: int = 5,
        driver_cls: type[WebDriver] = SeleniumDriver,
        thread_safe: bool = False,
        **kwargs: Any,
    ) -> None:
        """初始化驱动池。

        Args:
            pool_size: 驱动池的大小。
            driver_cls: 驱动类。
            thread_safe: 是否线程安全。为 True 时每个线程拥有一个驱动，
                pool_size 无效，驱动数量等于线程数；否则各线程从池中获取驱动。
            **kwargs: 创建驱动时透传给 driver_cls 的参数。
        """
        self.pool_size = pool_size
        self.driver_cls = driver_cls
        self.thread_safe = thread_safe
        self.kwargs = kwargs

        self.queue: queue.Queue[WebDriver] = queue.Queue(maxsize=pool_size)
        self.lock = threading.RLock()
        self.driver_count = 0
        self.ctx = threading.local()

    @property
    def driver(self) -> WebDriver | None:
        """线程安全模式下当前线程的驱动。"""
        if not hasattr(self.ctx, "driver"):
            self.ctx.driver = None
        return self.ctx.driver

    @driver.setter
    def driver(self, driver: WebDriver | None) -> None:
        self.ctx.driver = driver

    @property
    def is_full(self) -> bool:
        """已创建的驱动数是否达到池大小。"""
        return self.driver_count >= self.pool_size

    def create_driver(
        self, user_agent: str | None = None, proxy: str | None = None
    ) -> WebDriver:
        """创建一个新的驱动。

        Args:
            user_agent: 覆盖默认参数中的 user_agent。
            proxy: 覆盖默认参数中的代理。

        Returns:
            新创建的驱动。
        """
        kwargs = self.kwargs.copy()
        if user_agent:
            kwargs["user_agent"] = user_agent
        if proxy:
            kwargs["proxy"] = proxy
        return self.driver_cls(**kwargs)

    def get(self, user_agent: str | None = None, proxy: str | None = None) -> WebDriver:
        """获取驱动，池未满时先创建新驱动。

        Args:
            user_agent: 创建新驱动时使用的 user_agent。
            proxy: 创建新驱动时使用的代理，如 ``xxx.xxx.xxx.xxx:xxxx``。

        Returns:
            驱动。非线程安全模式下池中无空闲驱动时阻塞等待。
        """
        if not self.is_full and not self.thread_safe:
            with self.lock:
                if not self.is_full:
                    driver = self.create_driver(user_agent, proxy)
                    self.queue.put(driver)
                    self.driver_count += 1
        elif self.thread_safe and not self.driver:
            driver = self.create_driver(user_agent, proxy)
            self.driver = driver
            self.driver_count += 1

        if not self.thread_safe:
            return self.queue.get()
        # 上面的分支保证线程安全模式下驱动已经创建
        return cast(WebDriver, self.driver)

    def put(self, driver: WebDriver) -> None:
        """归还驱动；线程安全模式下驱动归线程所有，无需归还。"""
        if not self.thread_safe:
            self.queue.put(driver)

    def remove(self, driver: WebDriver) -> None:
        """关闭并移除驱动。"""
        if self.thread_safe:
            if self.driver:
                self.driver.quit()
                self.driver = None
        else:
            driver.quit()
        self.driver_count -= 1

    def close(self) -> None:
        """关闭池中全部驱动；线程安全模式下的驱动暂不支持关闭。"""
        if self.thread_safe:
            log.info("暂不支持关闭需线程安全的driver")

        while not self.queue.empty():
            driver = self.queue.get()
            driver.quit()
            self.driver_count -= 1
