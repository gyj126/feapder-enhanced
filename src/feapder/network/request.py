"""请求结构体。

Created on 2018-07-25 11:49:08
---------
@author: Boris
@email:  boris_liu@foxmail.com
"""

from __future__ import annotations

import copy
import os
import re
from typing import TYPE_CHECKING, Any, ClassVar

import requests
from requests.cookies import RequestsCookieJar
from requests.packages.urllib3.exceptions import InsecureRequestWarning

import feapder.setting as setting
import feapder.utils.tools as tools
from feapder.db.redisdb import RedisDB
from feapder.network import user_agent
from feapder.network.downloader.base import Downloader, RenderDownloader
from feapder.network.proxy_pool import BaseProxyPool
from feapder.network.response import Response
from feapder.utils.log import log

if TYPE_CHECKING:
    from typing import Protocol

    from typing_extensions import Self

    class _NamedCallable(Protocol):
        """带 ``__name__`` 的可调用对象，如函数与方法；序列化时只保存其名字。"""

        __name__: str

        def __call__(self, *args: Any, **kwargs: Any) -> object: ...


# 屏蔽warning信息
requests.packages.urllib3.disable_warnings(InsecureRequestWarning)


class Request:
    """待抓取的请求，同时承载框架参数与 requests 参数。

    除框架参数外的关键字参数都会成为实例属性，其中属于 requests 的参数会同步到
    ``requests_kwargs``。
    """

    user_agent_pool = user_agent
    proxies_pool: BaseProxyPool | None = None

    cache_db: RedisDB | None = None  # redis / pika
    cached_redis_key: str | None = (
        None  # 缓存response的文件文件夹 response_cached:cached_redis_key:md5
    )
    cached_expire_time = 1200  # 缓存过期时间

    # 下载器
    downloader: Downloader | None = None
    session_downloader: Downloader | None = None
    render_downloader: RenderDownloader | None = None

    __REQUEST_ATTRS__: ClassVar[set[str]] = {
        # "method",
        # "url",
        "params",
        "data",
        "headers",
        "cookies",
        "files",
        "auth",
        "timeout",
        "allow_redirects",
        "proxies",
        "hooks",
        "stream",
        "verify",
        "cert",
        "json",
    }

    _DEFAULT_KEY_VALUE_: ClassVar[dict[str, object]] = {
        "url": "",
        "method": None,
        "retry_times": 0,
        "priority": 300,
        "parser_name": None,
        "callback": None,
        "validate": None,
        "filter_repeat": True,
        "auto_request": True,
        "request_sync": False,
        "use_session": None,
        "random_user_agent": True,
        "download_midware": None,
        "is_abandoned": False,
        "render": False,
        "render_time": 0,
        "make_absolute_links": None,
    }

    _CUSTOM_PROPERTIES_: ClassVar[set[str]] = {
        "requests_kwargs",
        "custom_ua",
        "custom_proxies",
    }

    def __init__(
        self,
        url: str = "",
        retry_times: int = 0,
        priority: int = 300,
        parser_name: str | None = None,
        callback: _NamedCallable | str | None = None,
        validate: _NamedCallable | str | None = None,
        filter_repeat: bool = True,
        auto_request: bool = True,
        request_sync: bool = False,
        use_session: bool | None = None,
        random_user_agent: bool = True,
        download_midware: _NamedCallable
        | str
        | list[_NamedCallable | str]
        | tuple[_NamedCallable | str, ...]
        | None = None,
        is_abandoned: bool = False,
        render: bool = False,
        render_time: float = 0,
        make_absolute_links: bool | None = None,
        **kwargs: Any,
    ) -> None:
        """初始化请求。

        Args:
            url: 待抓取 url。
            retry_times: 当前重试次数。
            priority: 优先级，越小越优先，默认 300。
            parser_name: 回调函数所在的类名，默认为当前类。
            callback: 回调函数，可以是函数也可以是函数名（如想跨类回调，
                ``parser_name`` 指定那个类名，``callback`` 指定那个类想回调的
                方法名即可）。
            validate: 该请求专属的响应校验函数，可以是函数也可以是函数名，
                不传时使用 parser 中的 validate。适用于同一爬虫内不同请求的响应性质
                不同的场景（如接口 JSON 响应与文件二进制响应各有各的校验规则），
                避免把多套校验逻辑挤在一个 validate 里做分支判断。
            filter_repeat: 是否需要去重，``setting.REQUEST_FILTER_ENABLE`` 为 True
                时生效，默认 True。
            auto_request: 是否需要自动请求下载网页，默认是。设置为 False 时返回的
                response 为空，需要自己去请求网页。
            request_sync: 是否同步请求下载网页，默认异步。如果该请求 url 过期时间快，
                可设置为 True，相当于 yield 的 request 会立即响应，而不是去排队。
            use_session: 是否使用 session 方式，为 None 时使用 ``setting.USE_SESSION``。
            random_user_agent: 是否随机 User-Agent，``setting.RANDOM_HEADERS`` 为 True
                时生效，默认 True。
            download_midware: 下载中间件，默认为 parser 中的 download_midware。
            is_abandoned: 当发生异常时是否放弃重试，默认 False。
            render: 是否用浏览器渲染。
            render_time: 渲染时长，即打开网页等待指定时间后再获取源码。
            make_absolute_links: 是否转成绝对链接，为 None 时使用
                ``setting.MAKE_ABSOLUTE_LINKS``。
            **kwargs: 其他值，如 ``Request(item=item)`` 则 item 可直接用
                ``request.item`` 取出。以下参数与 requests 用法一致，会同时存入
                ``requests_kwargs``：

                - method: 请求方式，如 POST 或 GET，默认根据 data 是否为空来判断。
                - params: 请求参数。
                - data: 请求 body。
                - json: 请求 json 字符串，同 ``json.dumps(data)``。
                - headers: 请求头。
                - cookies: 字典或 CookieJar 对象。
                - files: 上传的文件。
                - auth: 认证信息。
                - timeout: 等待服务器数据的超时限制，是一个浮点数，或是一个
                  (connect timeout, read timeout) 元组。
                - allow_redirects: 为 True 时允许跟踪 POST/PUT/DELETE 方法的重定向。
                - proxies: 代理，如 ``{"http": "http://xxx", "https": "https://xxx"}``。
                - verify: 为 True 时将会验证 SSL 证书。
                - stream: 如果为 False，将会立即下载响应内容。
                - cert: 客户端证书。
        """
        self.url = url
        self.method = None
        self.retry_times = retry_times
        self.priority = priority
        self.parser_name = parser_name
        self.callback = callback
        self.validate = validate
        self.filter_repeat = filter_repeat
        self.auto_request = auto_request
        self.request_sync = request_sync
        self.use_session = use_session
        self.random_user_agent = random_user_agent
        self.download_midware = download_midware
        self.is_abandoned = is_abandoned
        self.render = render
        self.render_time = render_time
        self.make_absolute_links = (
            make_absolute_links
            if make_absolute_links is not None
            else setting.MAKE_ABSOLUTE_LINKS
        )

        # 自定义属性，不参与序列化
        self.requests_kwargs: dict[str, Any] = {}
        for key, value in kwargs.items():
            if key in self.__class__.__REQUEST_ATTRS__:  # 取requests参数
                self.requests_kwargs[key] = value

            self.__dict__[key] = value

        self.custom_ua = False
        self.custom_proxies = False

    if TYPE_CHECKING:
        # 构造时传入的任意关键字参数都会成为实例属性
        def __getattr__(self, name: str) -> Any: ...  # noqa: ANN401, D105

    def __repr__(self) -> str:
        """返回包含 url 的字符串。"""
        try:
            return f"<Request {self.url}>"
        except AttributeError:
            # __init__ 中途出错时实例上还没有 url，此时打印实例不应再抛异常
            return f"<Request {str(self.to_dict)[:40]}>"

    def __setattr__(self, key: str, value: object) -> None:
        """设置属性，属于 requests 的参数会同步更新到 ``requests_kwargs``。

        Args:
            key: 属性名。
            value: 属性值。
        """
        self.__dict__[key] = value

        if key in self.__class__.__REQUEST_ATTRS__:
            self.requests_kwargs[key] = value

    # def __getattr__(self, item):
    #     try:
    #         return self.__dict__[item]
    #     except:
    #         raise AttributeError("Request has no attribute %s" % item)

    def __lt__(self, other: Request) -> bool:
        """按优先级比较，值越小越优先。

        Args:
            other: 另一个请求。

        Returns:
            当前请求的优先级值是否更小。
        """
        return self.priority < other.priority

    @property
    def _proxies_pool(self) -> BaseProxyPool:
        """代理池，首次访问时按 ``setting.PROXY_POOL`` 创建。"""
        if not self.__class__.proxies_pool:
            self.__class__.proxies_pool = tools.import_cls(setting.PROXY_POOL)()

        return self.__class__.proxies_pool

    @property
    def _downloader(self) -> Downloader:
        """下载器，首次访问时按 ``setting.DOWNLOADER`` 创建。"""
        if not self.__class__.downloader:
            self.__class__.downloader = tools.import_cls(setting.DOWNLOADER)()

        return self.__class__.downloader

    @property
    def _session_downloader(self) -> Downloader:
        """Session 下载器，首次访问时按 ``setting.SESSION_DOWNLOADER`` 创建。"""
        if not self.__class__.session_downloader:
            self.__class__.session_downloader = tools.import_cls(
                setting.SESSION_DOWNLOADER
            )()

        return self.__class__.session_downloader

    @property
    def _render_downloader(self) -> RenderDownloader:
        """渲染下载器，首次访问时按 ``setting.RENDER_DOWNLOADER`` 创建。

        缺少渲染依赖时记录日志并退出进程。
        """
        if not self.__class__.render_downloader:
            try:
                self.__class__.render_downloader = tools.import_cls(
                    setting.RENDER_DOWNLOADER
                )()
            except AttributeError:
                log.error('当前是渲染模式，请安装 pip install "feapder[render]"')
                os._exit(0)

        return self.__class__.render_downloader

    @property
    def to_dict(self) -> dict[str, Any]:
        """可序列化的请求字典，可用 :meth:`from_dict` 还原。

        取值与默认值相同的属性会被省略；callback、validate 与 download_midware
        中的方法会被原地替换为方法名；其他非基础类型的值会用 pickle 序列化。
        """
        request_dict = {}

        self.callback = (
            self.callback.__name__ if callable(self.callback) else self.callback  # ty: ignore[missing-union-attribute]  str 不可调用，callable() 已排除 str
        )

        # validate 与 callback 同样只存方法名，bound method 无法 pickle
        self.validate = (
            self.validate.__name__ if callable(self.validate) else self.validate  # ty: ignore[missing-union-attribute]  str 不可调用，callable() 已排除 str
        )

        if isinstance(self.download_midware, (tuple, list)):
            self.download_midware = [
                download_midware.__name__  # ty: ignore[missing-union-attribute]  str 不可调用，callable() 已排除 str
                if callable(download_midware)
                and download_midware.__class__.__name__ == "method"
                else download_midware
                for download_midware in self.download_midware
            ]
        else:
            self.download_midware = (
                self.download_midware.__name__  # ty: ignore[missing-union-attribute]  str 不可调用，callable() 已排除 str
                if callable(self.download_midware)
                and self.download_midware.__class__.__name__ == "method"
                else self.download_midware
            )

        for key, value in self.__dict__.items():
            if (
                key in self.__class__._DEFAULT_KEY_VALUE_
                and self.__class__._DEFAULT_KEY_VALUE_.get(key) == value
            ) or key in self.__class__._CUSTOM_PROPERTIES_:
                continue

            if value is not None:
                if key in self.__class__.__REQUEST_ATTRS__:
                    if not isinstance(
                        value, (bool, float, int, str, tuple, list, dict)
                    ):
                        value = tools.dumps_obj(value)
                else:
                    if not isinstance(value, (bool, float, int, str)):
                        value = tools.dumps_obj(value)

            request_dict[key] = value

        return request_dict

    @property
    def callback_name(self) -> str | None:
        """回调函数名。"""
        return self.callback.__name__ if callable(self.callback) else self.callback  # ty: ignore[missing-union-attribute]  str 不可调用，callable() 已排除 str

    def make_requests_kwargs(self) -> None:
        """补齐 requests 参数的默认值。

        包括超时、stream、证书校验、请求方法、User-Agent 与代理。
        """
        # 设置超时默认时间
        self.requests_kwargs.setdefault(
            "timeout", setting.REQUEST_TIMEOUT
        )  # connect=22 read=22

        # 设置stream
        # 默认情况下，当你进行网络请求后，响应体会立即被下载。
        # stream=True是，调用Response.content 才会下载响应体，默认只返回header。
        # 缺点： stream 设为 True，Requests 无法将连接释放回连接池，
        # 除非消耗了所有的数据，或者调用了 Response.close。
        # 这样会带来连接效率低下的问题。
        self.requests_kwargs.setdefault("stream", True)

        # 关闭证书验证
        self.requests_kwargs.setdefault("verify", False)

        # 设置请求方法
        method = self.__dict__.get("method")
        if not method:
            if "data" in self.requests_kwargs or "json" in self.requests_kwargs:
                method = "POST"
            else:
                method = "GET"
        self.method = method

        # 设置user—agent
        headers = self.requests_kwargs.get("headers", {})
        if "user-agent" not in headers and "User-Agent" not in headers:
            if self.random_user_agent and setting.RANDOM_HEADERS:
                # 随机user—agent
                ua = self.__class__.user_agent_pool.get(setting.USER_AGENT_TYPE)
                headers.update({"User-Agent": ua})
                self.requests_kwargs.update(headers=headers)
            else:
                # 使用默认的user—agent
                self.requests_kwargs.setdefault(
                    "headers", {"User-Agent": setting.DEFAULT_USERAGENT}
                )
        else:
            self.custom_ua = True

        # 代理
        proxies = self.requests_kwargs.get("proxies", -1)
        if proxies == -1 and setting.PROXY_ENABLE and setting.PROXY_EXTRACT_API:
            while True:
                proxies = self._proxies_pool.get_proxy()
                if proxies:
                    self.requests_kwargs.update(proxies=proxies)
                    break
                log.debug("暂无可用代理 ...")
        else:
            self.custom_proxies = True

    def get_response(self, save_cached: bool = False) -> Response:
        """下载并返回带有 selector 功能的 response。

        Args:
            save_cached: 是否把 response 缓存到 redis，方便调试时不用每次都重新下载。

        Returns:
            下载得到的响应。
        """
        self.make_requests_kwargs()

        log.debug(
            """
                -------------- %srequest for ----------------
                url  = %s
                method = %s
                args = %s
                """,
            ""
            if not self.parser_name
            else "{}.{} ".format(
                self.parser_name,
                (
                    (
                        self.callback
                        and callable(self.callback)
                        and self.callback.__name__  # ty: ignore[missing-union-attribute]  str 不可调用，callable() 已排除 str
                    )
                    or self.callback
                )
                or "parse",
            ),
            self.url,
            self.method,
            self.requests_kwargs,
        )

        # def hooks(response, *args, **kwargs):
        #     print(response.url)
        #
        # self.requests_kwargs.update(hooks={'response': hooks})

        # self.use_session 优先级高
        use_session = (
            setting.USE_SESSION if self.use_session is None else self.use_session
        )

        if self.render:
            response = self._render_downloader.download(self)
        elif use_session:
            response = self._session_downloader.download(self)
        else:
            response = self._downloader.download(self)

        response.make_absolute_links = self.make_absolute_links

        if save_cached:
            self.save_cached(response, expire_time=self.__class__.cached_expire_time)

        return response

    def get_params(self) -> Any:  # noqa: ANN401 requests 的 params 可以是字典、元组列表或字节等
        """返回请求参数 params。"""
        return self.requests_kwargs.get("params")

    def get_proxies(self) -> dict[str, str] | None:
        """返回代理。

        Returns:
            形如 ``{"https": "https://ip:port", "http": "http://ip:port"}`` 的代理，
            未设置时为 None。
        """
        return self.requests_kwargs.get("proxies")

    def get_proxy(self) -> str | None:
        """返回去掉协议的代理地址。

        Returns:
            形如 ``ip:port`` 的代理，未设置时为 None。
        """
        proxies = self.get_proxies()
        if proxies:
            return re.sub(
                "http.*?//", "", proxies.get("http", "") or proxies.get("https", "")
            )
        return None

    def del_proxy(self) -> None:
        """从代理池中删除当前代理，并从请求参数中移除。"""
        proxy = self.get_proxy()
        if proxy:
            self._proxies_pool.del_proxy(proxy)
            del self.requests_kwargs["proxies"]

    def get_headers(self) -> dict[str, str]:
        """返回请求头，未设置时为空字典。"""
        return self.requests_kwargs.get("headers", {})

    def get_user_agent(self) -> str | None:
        """返回请求头中的 User-Agent，未设置时为 None。"""
        return self.get_headers().get("user_agent") or self.get_headers().get(
            "User-Agent"
        )

    def get_cookies(self) -> dict[str, str] | None:
        """返回 cookies。

        优先取 cookies 参数，为空时解析请求头中的 Cookie。

        Returns:
            cookies 字典，都未设置时为 None。
        """
        cookies = self.requests_kwargs.get("cookies")
        if cookies and isinstance(cookies, RequestsCookieJar):
            cookies = cookies.get_dict()

        if not cookies:
            cookie_str = self.get_headers().get("Cookie") or self.get_headers().get(
                "cookie"
            )
            if cookie_str:
                cookies = tools.get_cookies_from_str(cookie_str)
        return cookies

    @property
    def fingerprint(self) -> str:
        """请求的唯一标识，由归一化的 url 与请求参数计算得到。"""
        url = self.__dict__.get("url", "")
        # url 归一化
        url = tools.canonicalize_url(url)
        args = [url]

        for arg in ["params", "data", "files", "auth", "cert", "json"]:
            if self.requests_kwargs.get(arg):
                args.append(self.requests_kwargs.get(arg))

        return tools.get_md5(*args)

    @property
    def _cache_db(self) -> RedisDB:
        """缓存 response 使用的 redis，首次访问时创建。"""
        if not self.__class__.cache_db:
            self.__class__.cache_db = RedisDB()  # .from_url(setting.pika_spider_1_uri)

        return self.__class__.cache_db

    @property
    def _cached_redis_key(self) -> str:
        """当前请求的 response 缓存键。"""
        if self.__class__.cached_redis_key:
            return (
                f"response_cached:{self.__class__.cached_redis_key}:{self.fingerprint}"
            )
        return f"response_cached:test:{self.fingerprint}"

    def save_cached(self, response: Response, expire_time: int = 1200) -> None:
        """使用 redis 保存 response，用于调试，不用每回都下载。

        Args:
            response: 待缓存的响应。
            expire_time: 过期时间，单位秒。
        """
        self._cache_db.strset(self._cached_redis_key, response.to_dict, ex=expire_time)

    def get_response_from_cached(self, save_cached: bool = True) -> Response:
        """从缓存中获取 response，无缓存时直接下载。

        注意，从缓存还原的 response 中：

        - raw（urllib3.response.HTTPResponse）、connection
          （requests.adapters.HTTPAdapter）与 history 为空。
        - request 由 requests 的请求改为 Request。

        Args:
            save_cached: 无缓存直接下载时，下载完是否保存缓存。

        Returns:
            缓存或新下载的响应。
        """
        response_dict = self._cache_db.strget(self._cached_redis_key)
        if not response_dict:
            log.info("无response缓存  重新下载")
            response_obj = self.get_response(save_cached=save_cached)
        else:
            response_dict = eval(response_dict)
            response_obj = Response.from_dict(response_dict)
        return response_obj

    def del_response_cached(self) -> None:
        """删除当前请求的 response 缓存。"""
        self._cache_db.clear(self._cached_redis_key)

    @classmethod
    def from_dict(cls, request_dict: dict[str, Any]) -> Self:
        """由 :attr:`to_dict` 生成的字典构造请求。

        Args:
            request_dict: 请求字典，其中 pickle 序列化的值会被原地反序列化。

        Returns:
            构造的请求。
        """
        for key, value in request_dict.items():
            if isinstance(value, bytes):  # 反序列化 如item
                request_dict[key] = tools.loads_obj(value)

        return cls(**request_dict)

    def copy(self) -> Self:
        """返回经过序列化再还原的请求副本。

        Returns:
            新的请求。
        """
        return self.__class__.from_dict(copy.deepcopy(self.to_dict))
