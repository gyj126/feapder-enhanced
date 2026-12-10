"""基于 Selenium 4 的浏览器驱动。

Created on 2021/3/18 4:59 下午
@author: Boris
@email: boris_liu@foxmail.com
"""

from __future__ import annotations

import inspect
import json
import logging
import os
from types import TracebackType
from typing import Any, ClassVar

from selenium import webdriver
from selenium.webdriver.remote.webdriver import WebDriver as RemoteWebDriver
from webdriver_manager.chrome import ChromeDriverManager
from webdriver_manager.firefox import GeckoDriverManager

from feapder.utils import tools
from feapder.utils.log import OTHERS_LOG_LEVAL, log
from feapder.utils.webdriver.webdirver import (
    InterceptRequest,
    InterceptResponse,
    WebDriver,
)

# 屏蔽webdriver_manager日志
logging.getLogger("WDM").setLevel(OTHERS_LOG_LEVAL)


class SeleniumDriver(WebDriver, RemoteWebDriver):
    """基于 Selenium 4 的浏览器驱动，支持 chrome、edge 与 firefox。

    未定义的属性会代理到底层的 selenium WebDriver。
    """

    CHROME = "CHROME"
    EDGE = "EDGE"
    PHANTOMJS = "PHANTOMJS"
    FIREFOX = "FIREFOX"

    __DRIVER_ATTRS__: ClassVar[set[str]] = {"keep_alive"}

    def __init__(self, xhr_url_regexes: list[str] | None = None, **kwargs: Any) -> None:
        """初始化并启动浏览器。

        Args:
            xhr_url_regexes: 需要拦截的 xhr 接口地址正则，仅支持 chrome。
            **kwargs: 透传给 WebDriver 的公共参数，以及 selenium 的
                options、service、capabilities 等参数。

        Raises:
            Exception: 非 chrome 浏览器设置了 xhr_url_regexes。
            TypeError: 不支持的 driver_type。
        """
        super().__init__(**kwargs)
        self._xhr_url_regexes = xhr_url_regexes
        self._driver_type = self._driver_type or SeleniumDriver.CHROME

        if self._xhr_url_regexes and self._driver_type != SeleniumDriver.CHROME:
            raise Exception(
                "xhr_url_regexes only support by chrome now! eg: "
                "driver_type=SeleniumDriver.CHROME"
            )

        if self._driver_type == SeleniumDriver.CHROME:
            self.driver = self.chrome_driver()

        elif self._driver_type == SeleniumDriver.EDGE:
            self.driver = self.edge_driver()

        elif self._driver_type == SeleniumDriver.PHANTOMJS:
            self.driver = self.phantomjs_driver()

        elif self._driver_type == SeleniumDriver.FIREFOX:
            self.driver = self.firefox_driver()

        else:
            raise TypeError(
                "dirver_type must be one of CHROME or PHANTOMJS or FIREFOX, but "
                f"received {type(self._driver_type)}"
            )

        # driver.get(url)一直不返回，但也不报错的问题，这时程序会卡住，
        # 设置超时选项能解决这个问题。
        self.driver.set_page_load_timeout(self._timeout)
        # 设置10秒脚本超时时间
        self.driver.set_script_timeout(self._timeout)
        self.url = None

    def __enter__(self) -> SeleniumDriver:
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

    def filter_kwargs(self, kwargs: dict, driver_attrs: set[str]) -> dict:
        """只保留 driver_attrs 中列出的参数。"""
        if not kwargs:
            return {}

        data = {}
        for key, value in kwargs.items():
            if key in driver_attrs:
                data[key] = value

        return data

    def get_options(self, default_options: Any, *option_keys: str) -> Any:  # noqa: ANN401 各浏览器的 Options 类型不同
        """返回用户通过 option_keys 之一传入的 options，否则返回默认值。"""
        for option_key in option_keys:
            options = self._kwargs.get(option_key)
            if options is not None:
                return options

        return default_options

    def get_driver_kwargs(self) -> dict:
        """返回需要透传给 selenium WebDriver 构造函数的参数。"""
        return self.filter_kwargs(self._kwargs, self.__DRIVER_ATTRS__)

    def apply_capabilities(self, options: Any, *capability_keys: str) -> Any:  # noqa: ANN401 各浏览器的 Options 类型不同
        """把用户传入的 capabilities 设置到 options 上，并返回 options。"""
        for capability_key in capability_keys:
            capabilities = self._kwargs.get(capability_key)
            if not capabilities:
                continue

            for key, value in capabilities.items():
                options.set_capability(key, value)

        return options

    def build_service(
        self, service_cls: type, driver_manager_cls: type | None = None
    ) -> Any:  # noqa: ANN401 各浏览器的 Service 类型不同
        """创建浏览器驱动服务。

        优先使用用户传入的 service；其次用 executable_path，或在开启自动安装时
        下载驱动；都没有时返回 None，由 selenium 自行查找驱动。

        Args:
            service_cls: selenium 的 Service 类。
            driver_manager_cls: webdriver_manager 的驱动下载类。

        Returns:
            Service 实例，或 None。
        """
        service = self._kwargs.get("service")
        if service is not None:
            return service

        service_kwargs = {}
        service_args = self._kwargs.get("service_args")
        if service_args is not None:
            service_kwargs["service_args"] = service_args

        port = self._kwargs.get("port")
        if port is not None:
            service_kwargs["port"] = port

        log_path = self._kwargs.get("service_log_path")
        if log_path is None:
            log_path = self._kwargs.get("log_path")
        if log_path is not None:
            log_param = (
                "log_output"
                if "log_output" in inspect.signature(service_cls).parameters
                else "log_path"
            )
            service_kwargs[log_param] = log_path

        if self._executable_path:
            return service_cls(self._executable_path, **service_kwargs)

        if self._auto_install_driver and driver_manager_cls is not None:
            return service_cls(driver_manager_cls().install(), **service_kwargs)

        if service_kwargs:
            return service_cls(**service_kwargs)

        return None

    def create_driver(
        self,
        driver_cls: type[RemoteWebDriver],
        options: Any,  # noqa: ANN401 各浏览器的 Options 类型不同
        service: Any,  # noqa: ANN401 各浏览器的 Service 类型不同
    ) -> RemoteWebDriver:
        """创建 selenium WebDriver。"""
        kwargs = self.get_driver_kwargs()
        if service is not None:
            kwargs["service"] = service

        return driver_cls(options=options, **kwargs)

    def get_proxy(self) -> str | None:
        """返回代理地址，代理为函数时调用它获取。"""
        if self._proxy is None or isinstance(self._proxy, str):
            return self._proxy
        return self._proxy()

    def get_user_agent(self) -> str | None:
        """返回 user_agent，user_agent 为函数时调用它获取。"""
        if self._user_agent is None or isinstance(self._user_agent, str):
            return self._user_agent
        return self._user_agent()

    def get_driver(self) -> RemoteWebDriver:
        """返回底层的 selenium WebDriver。"""
        return self.driver

    def firefox_driver(self) -> RemoteWebDriver:
        """创建 Firefox 浏览器驱动。"""
        from selenium.webdriver.firefox.service import Service

        firefox_options = self.get_options(
            webdriver.FirefoxOptions(), "options", "firefox_options"
        )
        firefox_profile = self._kwargs.get("firefox_profile")
        if firefox_profile is not None:
            firefox_options.profile = firefox_profile
        firefox_binary = self._kwargs.get("firefox_binary")
        if firefox_binary is not None:
            firefox_options.binary_location = (
                getattr(firefox_binary, "path", None)
                or getattr(firefox_binary, "_start_cmd", None)
                or firefox_binary
            )

        self.apply_capabilities(firefox_options, "desired_capabilities", "capabilities")
        if self._proxy:
            proxy = self.get_proxy()
            firefox_options.set_capability(
                "proxy",
                {
                    "proxyType": "MANUAL",
                    "httpProxy": proxy,
                    "ftpProxy": proxy,
                    "sslProxy": proxy,
                },
            )

        if self._user_agent:
            firefox_options.set_preference(
                "general.useragent.override", self.get_user_agent()
            )

        if not self._load_images:
            firefox_options.set_preference("permissions.default.image", 2)

        if self._headless:
            firefox_options.add_argument("--headless")
            firefox_options.add_argument("--disable-gpu")

        # 添加自定义的配置参数
        if self._custom_argument:
            for arg in self._custom_argument:
                firefox_options.add_argument(arg)

        service = self.build_service(Service, GeckoDriverManager)
        driver = self.create_driver(webdriver.Firefox, firefox_options, service)

        if self._window_size:
            driver.set_window_size(*self._window_size)

        return driver

    def chrome_driver(self) -> RemoteWebDriver:
        """创建 Chrome 浏览器驱动。"""
        chrome_options = self.get_options(
            webdriver.ChromeOptions(), "options", "chrome_options"
        )
        # 此步骤很重要，设置为开发者模式，防止被各大网站识别出来使用了Selenium
        chrome_options.add_experimental_option("excludeSwitches", ["enable-automation"])
        chrome_options.add_experimental_option("useAutomationExtension", False)
        # docker 里运行需要
        chrome_options.add_argument("--no-sandbox")
        from selenium.webdriver.chrome.service import Service

        self.apply_capabilities(chrome_options, "desired_capabilities")

        if self._proxy:
            chrome_options.add_argument(f"--proxy-server={self.get_proxy()}")
        if self._user_agent:
            chrome_options.add_argument(f"user-agent={self.get_user_agent()}")
        if not self._load_images:
            chrome_options.add_experimental_option(
                "prefs", {"profile.managed_default_content_settings.images": 2}
            )

        if self._headless:
            chrome_options.add_argument("--headless")
            chrome_options.add_argument("--disable-gpu")

        if self._window_size:
            chrome_options.add_argument(
                f"--window-size={self._window_size[0]},{self._window_size[1]}"
            )

        if self._download_path:
            os.makedirs(self._download_path, exist_ok=True)
            prefs = {
                "download.prompt_for_download": False,
                "download.default_directory": self._download_path,
            }
            chrome_options.add_experimental_option("prefs", prefs)

        # 添加自定义的配置参数
        if self._custom_argument:
            for arg in self._custom_argument:
                chrome_options.add_argument(arg)

        service = self.build_service(Service, ChromeDriverManager)
        driver = self.create_driver(webdriver.Chrome, chrome_options, service)

        # 隐藏浏览器特征
        if self._use_stealth_js:
            with open(
                os.path.join(os.path.dirname(__file__), "../js/stealth.min.js")
            ) as f:
                js = f.read()
                driver.execute_cdp_cmd(
                    "Page.addScriptToEvaluateOnNewDocument", {"source": js}
                )

        if self._xhr_url_regexes:
            assert isinstance(self._xhr_url_regexes, list)
            with open(
                os.path.join(os.path.dirname(__file__), "../js/intercept.js")
            ) as f:
                js = f.read()
            driver.execute_cdp_cmd(
                "Page.addScriptToEvaluateOnNewDocument", {"source": js}
            )
            js = f"window.__urlRegexes = {self._xhr_url_regexes}"
            driver.execute_cdp_cmd(
                "Page.addScriptToEvaluateOnNewDocument", {"source": js}
            )

        if self._download_path:
            driver.execute_cdp_cmd(
                "Page.setDownloadBehavior",
                {"behavior": "allow", "downloadPath": self._download_path},
            )

        return driver

    def edge_driver(self) -> RemoteWebDriver:
        """创建 Edge 浏览器驱动。"""
        edge_options = self.get_options(
            webdriver.EdgeOptions(), "options", "edge_options"
        )
        # 此步骤很重要，设置为开发者模式，防止被各大网站识别出来使用了Selenium
        edge_options.add_experimental_option("excludeSwitches", ["enable-automation"])
        edge_options.add_experimental_option("useAutomationExtension", False)
        # docker 里运行需要
        edge_options.add_argument("--no-sandbox")
        from selenium.webdriver.edge.service import Service

        self.apply_capabilities(edge_options, "desired_capabilities")

        if self._proxy:
            edge_options.add_argument(f"--proxy-server={self.get_proxy()}")
        if self._user_agent:
            edge_options.add_argument(f"user-agent={self.get_user_agent()}")
        if not self._load_images:
            edge_options.add_experimental_option(
                "prefs", {"profile.managed_default_content_settings.images": 2}
            )

        if self._headless:
            edge_options.add_argument("--headless")
            edge_options.add_argument("--disable-gpu")

        if self._window_size:
            edge_options.add_argument(
                f"--window-size={self._window_size[0]},{self._window_size[1]}"
            )

        if self._download_path:
            os.makedirs(self._download_path, exist_ok=True)
            prefs = {
                "download.prompt_for_download": False,
                "download.default_directory": self._download_path,
            }
            edge_options.add_experimental_option("prefs", prefs)

        # 添加自定义的配置参数
        if self._custom_argument:
            for arg in self._custom_argument:
                edge_options.add_argument(arg)

        service = self.build_service(Service)
        driver = self.create_driver(webdriver.Edge, edge_options, service)

        # 隐藏浏览器特征
        if self._use_stealth_js:
            with open(
                os.path.join(os.path.dirname(__file__), "../js/stealth.min.js")
            ) as f:
                js = f.read()
                driver.execute_cdp_cmd(
                    "Page.addScriptToEvaluateOnNewDocument", {"source": js}
                )

        if self._xhr_url_regexes:
            assert isinstance(self._xhr_url_regexes, list)
            with open(
                os.path.join(os.path.dirname(__file__), "../js/intercept.js")
            ) as f:
                js = f.read()
            driver.execute_cdp_cmd(
                "Page.addScriptToEvaluateOnNewDocument", {"source": js}
            )
            js = f"window.__urlRegexes = {self._xhr_url_regexes}"
            driver.execute_cdp_cmd(
                "Page.addScriptToEvaluateOnNewDocument", {"source": js}
            )

        if self._download_path:
            driver.execute_cdp_cmd(
                "Page.setDownloadBehavior",
                {"behavior": "allow", "downloadPath": self._download_path},
            )

        return driver

    def phantomjs_driver(self) -> RemoteWebDriver:
        """Selenium 4 已不支持 PhantomJS，调用时抛出 NotImplementedError。"""
        raise NotImplementedError(
            "PhantomJS is not supported by Selenium 4. "
            "Please use CHROME, EDGE, or FIREFOX."
        )

    @property
    def domain(self) -> str:
        """当前页面的域名。"""
        return tools.get_domain(self.url or self.driver.current_url)

    @property
    def cookies(self) -> dict[str, str]:
        """当前页面的 cookie，形如 ``{name: value}``。"""
        cookies_json = {}
        for cookie in self.driver.get_cookies():
            cookies_json[cookie["name"]] = cookie["value"]

        return cookies_json

    @cookies.setter
    def cookies(self, val: dict | list[dict]) -> None:
        # val 为 {name: value}，或包含 name、value、domain、path、expires、
        # secure 的 cookie 列表
        if isinstance(val, list):
            for cookie in val:
                # "path", "domain", "secure", "expiry"
                _cookie = {
                    "name": cookie.get("name"),
                    "value": cookie.get("value"),
                    "domain": cookie.get("domain"),
                    "path": cookie.get("path"),
                    "expires": cookie.get("expires"),
                    "secure": cookie.get("secure"),
                }
                self.driver.add_cookie(_cookie)
        else:
            for key, value in val.items():
                self.driver.add_cookie({"name": key, "value": value})

    @property
    def user_agent(self) -> str:
        """当前页面的 user_agent。"""
        return self.driver.execute_script("return navigator.userAgent;")

    def xhr_response(self, xhr_url_regex: str) -> InterceptResponse | None:
        """返回拦截到的 xhr 响应，没有时返回 None。"""
        data = self.driver.execute_script(
            f'return window.__ajaxData["{xhr_url_regex}"];'
        )
        if not data:
            return None

        request = InterceptRequest(**data["request"])
        return InterceptResponse(request, **data["response"])

    def xhr_data(self, xhr_url_regex: str) -> str | dict | None:
        """返回拦截到的 xhr 响应内容，没有时返回 None。"""
        response = self.xhr_response(xhr_url_regex)
        if not response:
            return None
        return response.content

    def xhr_text(self, xhr_url_regex: str) -> str | None:
        """返回拦截到的 xhr 响应文本，dict 内容会序列化为 JSON，没有时返回 None。"""
        response = self.xhr_response(xhr_url_regex)
        if not response:
            return None
        if isinstance(response.content, dict):
            return json.dumps(response.content, ensure_ascii=False)
        return response.content

    def xhr_json(self, xhr_url_regex: str) -> dict | None:
        """返回拦截到的 xhr 响应解析后的 JSON。"""
        text = self.xhr_text(xhr_url_regex)
        return json.loads(text)

    def __getattr__(self, name: str) -> Any:  # noqa: ANN401 动态代理到 selenium WebDriver
        """代理到底层 selenium WebDriver 的同名属性。"""
        if self.driver:
            return getattr(self.driver, name)
        raise AttributeError
