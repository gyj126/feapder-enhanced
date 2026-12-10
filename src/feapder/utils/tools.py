"""通用工具函数。

涵盖网页解析、URL 处理、JSON、文件、时间、加密、SQL 拼接与报警等辅助函数。

Created on 2018-09-06 14:21
Author: Boris <boris_liu@foxmail.com>
"""

from __future__ import annotations

import asyncio
import base64
import calendar
import codecs
import configparser  # 读配置文件的
import contextlib
import datetime
import decimal
import functools
import hashlib
import hmac
import html
import importlib
import json
import os
import pickle
import random
import re
import signal
import socket
import ssl
import string
import sys
import time
import traceback
import urllib
import urllib.parse
import uuid
import weakref
from collections.abc import (
    Awaitable,
    Callable,
    Container,
    Hashable,
    Iterable,
    Iterator,
    Mapping,
    Sequence,
)
from functools import partial, wraps
from hashlib import md5
from pprint import pformat, pprint
from types import FrameType, FunctionType
from typing import TYPE_CHECKING, Any, NoReturn
from urllib import request
from urllib.parse import urljoin

import redis
import requests
import six
from requests.cookies import RequestsCookieJar
from w3lib.url import canonicalize_url as _canonicalize_url

import feapder.setting as setting
from feapder.db.redisdb import RedisDB
from feapder.utils.email_sender import EmailSender
from feapder.utils.log import log

if TYPE_CHECKING:
    from concurrent.futures import Executor

    from feapder.network.selector import Selector

with contextlib.suppress(ImportError):
    import execjs  # pip install PyExecJS

os.environ["EXECJS_RUNTIME"] = "Node"  # 设置使用node执行js

# 全局取消ssl证书验证
ssl._create_default_https_context = ssl._create_unverified_context

TIME_OUT = 30
TIMER_TIME = 5

redisdb = None


def get_redisdb() -> RedisDB:
    """获取模块共享的 RedisDB 实例，首次调用时创建。

    Returns:
        RedisDB 实例。
    """
    global redisdb
    if not redisdb:
        redisdb = RedisDB()
    return redisdb


# 装饰器
class Singleton:
    """单例类装饰器，被装饰的类只会实例化一次。"""

    def __init__(self, cls: type) -> None:
        """记录被装饰的类。

        Args:
            cls: 被装饰的类。
        """
        self._cls = cls
        self._instance = {}

    def __call__(self, *args: Any, **kwargs: Any) -> Any:  # noqa: ANN401 返回被装饰类的实例
        """返回被装饰类的唯一实例，首次调用时用传入参数创建。

        Args:
            *args: 首次创建实例时透传给类的位置参数。
            **kwargs: 首次创建实例时透传给类的关键字参数。

        Returns:
            被装饰类的实例。
        """
        if self._cls not in self._instance:
            self._instance[self._cls] = self._cls(*args, **kwargs)
        return self._instance[self._cls]


class LazyProperty:
    """属性延时初始化，且只初始化一次。"""

    def __init__(self, func: FunctionType) -> None:
        """记录计算属性值的函数。

        Args:
            func: 计算属性值的方法，参数为实例。
        """
        self.func = func

    def __get__(self, instance: object, owner: type) -> Any:  # noqa: ANN401 属性值类型由被装饰方法决定
        """计算属性值并缓存到实例上。

        Args:
            instance: 访问属性的实例，通过类访问时为 None。
            owner: 属性所属的类。

        Returns:
            通过类访问时返回描述符本身，否则返回计算得到的属性值。
        """
        if instance is None:
            return self
        value = self.func(instance)
        setattr(instance, self.func.__name__, value)
        return value


def log_function_time(func: FunctionType) -> Callable[..., Any]:
    """记录函数运行耗时的装饰器。

    Args:
        func: 被装饰的函数。

    Returns:
        包装后的函数，返回值与原函数一致。
    """

    @functools.wraps(func)  # 将函数的原来属性付给新函数
    def calculate_time(*args: Any, **kw: Any) -> Any:  # noqa: ANN401 透传被装饰函数的返回值
        began_time = time.time()
        callfunc = func(*args, **kw)
        end_time = time.time()
        log.debug("%s run time  = %s", func.__name__, end_time - began_time)
        return callfunc

    return calculate_time


def run_safe_model(
    module_name: str,
) -> Callable[[FunctionType], Callable[..., Any]]:
    """捕获并记录被装饰函数异常的装饰器工厂。

    被装饰函数抛出异常时记录日志并返回 None。

    Args:
        module_name: 日志中标识所属模块的名称。

    Returns:
        装饰器。
    """

    def inner_run_safe_model(func: FunctionType) -> Callable[..., Any]:
        try:

            @functools.wraps(func)  # 将函数的原来属性付给新函数
            def run_func(*args: Any, **kw: Any) -> Any:  # noqa: ANN401 透传被装饰函数的返回值
                callfunc = None
                try:
                    callfunc = func(*args, **kw)
                except Exception as e:
                    log.error("%s: %s - %s", module_name, func.__name__, e)
                    traceback.print_exc()
                return callfunc

            return run_func
        except Exception as e:
            log.error("%s: %s - %s", module_name, func.__name__, e)
            traceback.print_exc()
            return func

    return inner_run_safe_model


def memoizemethod_noargs(method: Callable[..., Any]) -> Callable[..., Any]:
    """缓存无参方法结果的装饰器，用弱引用按实例缓存。

    Args:
        method: 被装饰的方法。

    Returns:
        包装后的方法。
    """
    cache = weakref.WeakKeyDictionary()

    @functools.wraps(method)
    def new_method(self: object, *args: Any, **kwargs: Any) -> Any:  # noqa: ANN401 透传被装饰方法的返回值
        if self not in cache:
            cache[self] = method(self, *args, **kwargs)
        return cache[self]

    return new_method


def retry(
    retry_times: int = 3, interval: float = 0
) -> Callable[[FunctionType], Callable[..., Any]]:
    """普通函数的重试装饰器。

    Args:
        retry_times: 重试次数。
        interval: 每次重试之间的间隔，单位秒。

    Returns:
        装饰器。最后一次重试仍失败时抛出原异常。
    """

    def _retry(func: FunctionType) -> Callable[..., Any]:
        @functools.wraps(func)  # 将函数的原来属性付给新函数
        def wapper(*args: Any, **kwargs: Any) -> Any:  # noqa: ANN401 透传被装饰函数的返回值
            for i in range(retry_times):
                try:
                    return func(*args, **kwargs)
                except Exception as e:
                    log.error(
                        "函数 %s 执行失败 重试 %s 次. error %s", func.__name__, i + 1, e
                    )
                    time.sleep(interval)
                    if i + 1 >= retry_times:
                        raise e
            return None

        return wapper

    return _retry


def retry_asyncio(
    retry_times: int = 3, interval: float = 0
) -> Callable[[FunctionType], Callable[..., Awaitable[Any]]]:
    """协程的重试装饰器。

    Args:
        retry_times: 重试次数。
        interval: 每次重试之间的间隔，单位秒。

    Returns:
        装饰器。最后一次重试仍失败时抛出原异常。
    """

    def _retry(func: FunctionType) -> Callable[..., Awaitable[Any]]:
        @functools.wraps(func)  # 将函数的原来属性付给新函数
        async def wapper(*args: Any, **kwargs: Any) -> Any:  # noqa: ANN401 透传被装饰协程的返回值
            for i in range(retry_times):
                try:
                    return await func(*args, **kwargs)
                except Exception as e:
                    log.error(
                        "函数 %s 执行失败 重试 %s 次. error %s", func.__name__, i + 1, e
                    )
                    await asyncio.sleep(interval)
                    if i + 1 >= retry_times:
                        raise e
            return None

        return wapper

    return _retry


def func_timeout(timeout: int) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """函数运行时间限制装饰器，基于 SIGALRM 实现，不支持 Windows。

    Args:
        timeout: 超时时间，单位秒。

    Returns:
        装饰器。被装饰函数超时时抛出 TimeoutError。

    Examples:
        @func_timeout(3)
        def test():
            ...
    """

    def wapper(func: Callable[..., Any]) -> Callable[..., Any]:
        # 收到信号 SIGALRM 后的回调函数，
        # 第一个参数是信号的数字，第二个参数是 the interrupted stack frame
        def handle(signum: int, frame: FrameType | None) -> NoReturn:
            raise TimeoutError

        def new_method(*args: Any, **kwargs: Any) -> Any:  # noqa: ANN401 透传被装饰函数的返回值
            signal.signal(signal.SIGALRM, handle)  # 设置信号和回调函数
            signal.alarm(timeout)  # 设置 timeout 秒的闹钟
            r = func(*args, **kwargs)
            signal.alarm(0)  # 关闭闹钟
            return r

        return new_method

    return wapper


########################【网页解析相关】###############################


# @log_function_time
def get_html_by_requests(
    url: str,
    headers: Mapping[str, str] | None = None,
    code: str = "utf-8",
    data: Mapping[str, Any] | str | bytes | None = None,
    proxies: dict[str, str] | None = None,
    with_response: bool = False,
) -> str | tuple[str, requests.Response | None]:
    """请求网页并返回源码，有 data 时发 POST，否则发 GET。

    Args:
        url: 网页地址。
        headers: 请求头。
        code: 响应编码，为空时使用 requests 推断的编码。
        data: POST 请求体。
        proxies: 代理。
        with_response: 是否同时返回响应对象。

    Returns:
        网页源码，请求失败时为空字符串；with_response 为 True 时返回
        (源码, 响应) 元组，请求失败时响应为 None。
    """
    html = ""
    r = None
    try:
        if data:
            r = requests.post(
                url, headers=headers, timeout=TIME_OUT, data=data, proxies=proxies
            )
        else:
            r = requests.get(url, headers=headers, timeout=TIME_OUT, proxies=proxies)

        if code:
            r.encoding = code
        html = r.text

    except Exception as e:
        log.error(e)
    finally:
        r and r.close()

    if with_response:
        return html, r
    return html


def get_json_by_requests(
    url: str,
    params: Mapping[str, Any] | None = None,
    headers: Mapping[str, str] | None = None,
    data: Mapping[str, Any] | str | bytes | None = None,
    proxies: dict[str, str] | None = None,
    with_response: bool = False,
    cookies: dict[str, str] | RequestsCookieJar | None = None,
) -> Any:  # noqa: ANN401 返回任意 JSON，with_response 时为元组
    """请求接口并将响应解析为 JSON，有 data 时发 POST，否则发 GET。

    Args:
        url: 接口地址。
        params: 查询参数。
        headers: 请求头。
        data: POST 请求体。
        proxies: 代理。
        with_response: 是否同时返回响应对象。
        cookies: cookie。

    Returns:
        解析后的 JSON，请求或解析失败时为空字典；with_response 为 True 时
        返回 (JSON, 响应) 元组，请求失败时响应为 None。
    """
    json = {}
    response = None
    try:
        # response = requests.get(url, params = params)
        if data:
            response = requests.post(
                url,
                headers=headers,
                data=data,
                params=params,
                timeout=TIME_OUT,
                proxies=proxies,
                cookies=cookies,
            )
        else:
            response = requests.get(
                url,
                headers=headers,
                params=params,
                timeout=TIME_OUT,
                proxies=proxies,
                cookies=cookies,
            )
        response.encoding = "utf-8"
        json = response.json()
    except Exception as e:
        log.error(e)
    finally:
        response and response.close()

    if with_response:
        return json, response
    return json


def get_cookies(response: requests.Response) -> dict[str, str | None]:
    """从响应中提取 cookie 字典。

    Args:
        response: requests 响应对象。

    Returns:
        cookie 字典，没有值的 cookie 对应 None。
    """
    return requests.utils.dict_from_cookiejar(response.cookies)


def get_cookies_from_str(cookie_str: str) -> dict[str, str]:
    """将 cookie 字符串解析为字典。

    Args:
        cookie_str: 形如 ``key=value; key2=value2; key3=; key4=`` 的字符串。

    Returns:
        cookie 字典。

    Examples:
        >>> get_cookies_from_str("key=value; key2=value2; key3=; key4=; ")
        {'key': 'value', 'key2': 'value2', 'key3': '', 'key4': ''}
    """
    cookies = {}
    for cookie in cookie_str.split(";"):
        cookie = cookie.strip()
        if not cookie:
            continue
        key, value = cookie.split("=", 1)
        key = key.strip()
        value = value.strip()
        cookies[key] = value

    return cookies


def get_cookies_jar(cookies: Iterable[Mapping[str, Any]]) -> RequestsCookieJar:
    """将 selenium 生成的 cookie 列表转为 requests 的 cookie jar。

    用法如 ``requests.get(xxx, cookies=jar)``，
    参考：https://www.cnblogs.com/small-bud/p/9064674.html

    Args:
        cookies: selenium 的 cookie 列表，每项包含 name 与 value。

    Returns:
        cookie jar。
    """
    cookie_jar = RequestsCookieJar()
    for cookie in cookies:
        cookie_jar.set(cookie["name"], cookie["value"])

    return cookie_jar


def get_cookies_from_selenium_cookie(
    cookies: Iterable[Mapping[str, Any]],
) -> dict[str, Any]:
    """将 selenium 生成的 cookie 列表转为 cookie 字典。

    参考：https://www.cnblogs.com/small-bud/p/9064674.html

    Args:
        cookies: selenium 的 cookie 列表，每项包含 name 与 value，
            name 为空的项会被忽略。

    Returns:
        cookie 字典。
    """
    cookie_dict = {}
    for cookie in cookies:
        if cookie.get("name"):
            cookie_dict[cookie["name"]] = cookie["value"]

    return cookie_dict


def cookiesjar2str(cookies: RequestsCookieJar) -> str:
    """将 cookie jar 转为 cookie 字符串。

    Args:
        cookies: cookie jar。

    Returns:
        形如 ``key=value; key2=value2; `` 的字符串。
    """
    str_cookie = ""
    for k, v in requests.utils.dict_from_cookiejar(cookies).items():
        str_cookie += k
        str_cookie += "="
        str_cookie += v
        str_cookie += "; "
    return str_cookie


def cookies2str(cookies: Mapping[str, str]) -> str:
    """将 cookie 字典转为 cookie 字符串。

    Args:
        cookies: cookie 字典。

    Returns:
        形如 ``key=value; key2=value2; `` 的字符串。
    """
    str_cookie = ""
    for k, v in cookies.items():
        str_cookie += k
        str_cookie += "="
        str_cookie += v
        str_cookie += "; "
    return str_cookie


def get_urls(
    html: str,
    stop_urls: str | Sequence[str] | None = (
        "javascript",
        "+",
        ".css",
        ".js",
        ".rar",
        ".xls",
        ".exe",
        ".apk",
        ".doc",
        ".jpg",
        ".png",
        ".flv",
        ".mp4",
    ),
) -> list[str]:
    """提取网页中 a 标签的链接，按出现顺序去重。

    Args:
        html: 网页源码。
        stop_urls: 包含任一片段即被过滤的链接片段，为空时不过滤。

    Returns:
        链接列表。
    """
    # 不匹配javascript、 +、 # 这样的url
    regex = r'<a.*?href.*?=.*?["|\'](.*?)["|\']'

    urls = get_info(html, regex)
    urls = sorted(set(urls), key=urls.index)
    if stop_urls:
        stop_urls = (isinstance(stop_urls, str) and [stop_urls]) or stop_urls
        use_urls = []
        for url in urls:
            for stop_url in stop_urls:
                if stop_url in url:
                    break
            else:
                use_urls.append(url)

        urls = use_urls
    return urls


def get_full_url(root_url: str, sub_url: str) -> str:
    """将相对路径拼接为完整的 url。

    Args:
        root_url: 根 url，即网页的 url。
        sub_url: 子 url，可以是相对路径。

    Returns:
        完整的 url。
    """
    return urljoin(root_url, sub_url)


def joint_url(url: str, params: Mapping[str, Any] | None) -> str:
    """将参数编码后拼接到 url 上。

    Args:
        url: 原 url，已含参数时用 ``&`` 连接。
        params: 参数字典，为空时原样返回 url。

    Returns:
        拼接后的 url。
    """
    # param_str = "?"
    # for key, value in params.items():
    #     value = isinstance(value, str) and value or str(value)
    #     param_str += key + "=" + value + "&"
    #
    # return url + param_str[:-1]

    if not params:
        return url

    params = urlencode(params)
    separator = "?" if "?" not in url else "&"
    return url + separator + params


def canonicalize_url(url: str) -> str:
    """Url 归一化，会对参数排序并去掉锚点。

    Args:
        url: 原 url。

    Returns:
        归一化后的 url。
    """
    return _canonicalize_url(url)


def get_url_md5(url: str) -> str:
    """计算归一化后 url 的 md5，http 与 https 视为相同。

    Args:
        url: 原 url。

    Returns:
        32 位 md5 字符串。
    """
    url = canonicalize_url(url)
    url = re.sub("^http://", "https://", url)
    return get_md5(url)


def fit_url(urls: Iterable[str], identis: str | Iterable[str]) -> list[str]:
    """筛选包含任一标识的 url，结果去重且不保证顺序。

    Args:
        urls: 待筛选的 url。
        identis: 标识或标识列表。

    Returns:
        符合条件的 url 列表。
    """
    identis = (isinstance(identis, str) and [identis]) or identis
    fit_urls = []
    for link in urls:
        for identi in identis:
            if identi in link:
                fit_urls.append(link)
    return list(set(fit_urls))


def get_param(url: str, key: str) -> str | None:
    """取 url 中指定参数的原始值，不做解码。

    Args:
        url: url。
        key: 参数名。

    Returns:
        参数值，参数不存在时返回 None。
    """
    pattern = r"(?:[?&])" + re.escape(key) + r"=([^&]+)"
    match = re.search(pattern, url)
    if match:
        return match.group(1)
    return None


def get_all_params(url: str) -> dict[str, str]:
    """解析 url 中的全部参数，参数值会被解码。

    Args:
        url: url，也可以只有参数部分。

    Returns:
        参数字典，没有值的参数对应空字符串。

    Examples:
        >>> get_all_params("https://www.baidu.com/s?wd=feapder")
        {'wd': 'feapder'}
    """
    params_json = {}
    params = url.split("?", 1)[-1].split("&")
    for param in params:
        key_value = param.split("=", 1)
        if len(key_value) == 2:
            params_json[key_value[0]] = unquote_url(key_value[1])
        else:
            params_json[key_value[0]] = ""

    return params_json


def parse_url_params(url: str) -> tuple[str, dict[str, str]]:
    """解析 url 参数。

    Args:
        url: url，也可以只有参数部分。

    Returns:
        (不含参数的 url, 参数字典) 元组。

    Examples:
        >>> parse_url_params("https://www.baidu.com/s?wd=%E4%BD%A0%E5%A5%BD")
        ('https://www.baidu.com/s', {'wd': '你好'})
        >>> parse_url_params("wd=%E4%BD%A0%E5%A5%BD")
        ('', {'wd': '你好'})
        >>> parse_url_params("https://www.baidu.com/s?wd=%E4%BD%A0%E5%A5%BD&pn=10")
        ('https://www.baidu.com/s', {'wd': '你好', 'pn': '10'})
        >>> parse_url_params("wd=%E4%BD%A0%E5%A5%BD&pn=10")
        ('', {'wd': '你好', 'pn': '10'})
        >>> parse_url_params("https://www.baidu.com")
        ('https://www.baidu.com', {})
        >>> parse_url_params("https://www.spidertools.cn/#/")
        ('https://www.spidertools.cn/#/', {})
    """
    root_url = ""
    params = {}
    if "?" not in url:
        if re.search("[&=]", url) and not re.search("/", url):
            # 只有参数
            params = get_all_params(url)
        else:
            root_url = url

    else:
        root_url = url.split("?", 1)[0]
        params = get_all_params(url)

    return root_url, params


# 默认剥离的签名参数模式集合：
#   - 以 `*` 结尾视为前缀通配（大小写无关），如 "X-Amz-*" 匹配 X-Amz-Signature 等
#   - 其余按精确名匹配（同样大小写无关）
_SIGNATURE_QUERY_PARAM_PATTERNS = frozenset(
    {
        # 阿里云 OSS / CloudFront 常见签名字段
        "Expires",
        "Signature",
        "AWSAccessKeyId",
        "OSSAccessKeyId",
        "security-token",
        "Key-Pair-Id",
        "Policy",
        # AWS S3
        "X-Amz-*",
        # 腾讯云 COS
        "q-ak",
        "q-key-time",
        "q-sign*",
        "q-header-*",
        "q-url-param-*",
    }
)


def _build_query_matchers(
    patterns: Iterable[object] | None,
) -> tuple[set[str], tuple[str, ...]]:
    exact_names = set()
    prefix_set = set()

    for pattern in patterns or []:
        if pattern is None:
            continue

        normalized = str(pattern).strip().lower()
        if not normalized:
            continue

        if normalized.endswith("*"):
            prefix_set.add(normalized[:-1])
        else:
            exact_names.add(normalized)

    return exact_names, tuple(prefix_set)


def _match_query_name(
    name: object, exact_names: Container[str], prefix_names: Iterable[str]
) -> bool:
    normalized = str(name).strip().lower()
    if normalized in exact_names:
        return True

    return any(normalized.startswith(prefix) for prefix in prefix_names)


def normalize_url(
    url: str | None,
    strip_params: Iterable[str] | None = None,
    only_path: bool = False,
) -> str | None:
    """标准化 URL 用于去重，剥离签名等会变动的 query 参数。

    复用 canonicalize_url 的排序与去锚点语义。主要用于 FileSpider.dedup_key
    重写场景：URL 带签名或时间戳时，原始 URL 不稳定，会导致跨任务或任务内
    去重失效，归一化后可恢复去重命中率。

    行为说明：

    - fragment 一律丢弃（fragment 不参与服务端请求，与 canonicalize_url 一致）。
    - query 参数会按字母序重排（canonicalize_url 行为，保证同语义不同顺序的
      URL 得到同一 key）。
    - path 部分大小写敏感、不会归一化（保留服务端可能的大小写区分）。

    Args:
        url: 原始 URL，为空时原样返回。
        strip_params: 要剥离的 query 参数集合或列表，支持大小写无关的精确
            匹配与前缀匹配：

            - 精确匹配：如 "Signature"。
            - 前缀通配：以 ``*`` 结尾，如 {"X-Amz-*", "q-sign*"} 表示匹配该
              前缀下的所有参数。
            - 全部剥离：传 {"*"} 等同剥光全部 query 参数。
            - None 时使用内置的保守云厂商签名字段集合（不含 token、sign、
              timestamp 等可能为业务字段的通用名）。
        only_path: 为 True 时仅保留 scheme://netloc/path，丢弃全部 query
            与 fragment。

    Returns:
        归一化后的 URL。

    Examples:
        >>> normalize_url("https://oss.example.com/img/a.jpg?Expires=1&Signature=x&OSSAccessKeyId=y")
        'https://oss.example.com/img/a.jpg'
        >>> normalize_url("https://bucket.s3.amazonaws.com/a.jpg?page=2&biz=1&X-Amz-Signature=abc")
        'https://bucket.s3.amazonaws.com/a.jpg?biz=1&page=2'
        >>> normalize_url("https://oss.example.com/img/a.jpg?biz=1&t=123", only_path=True)
        'https://oss.example.com/img/a.jpg'
    """  # noqa: E501 doctest 示例需保持完整的单行 URL
    if not url:
        return url

    parts = urllib.parse.urlsplit(url)

    if only_path:
        path_only_url = urllib.parse.urlunsplit(
            (parts.scheme, parts.netloc, parts.path, "", "")
        )
        return canonicalize_url(path_only_url)

    if not parts.query:
        return canonicalize_url(url)

    strip_patterns = (
        _SIGNATURE_QUERY_PARAM_PATTERNS if strip_params is None else strip_params
    )
    exact_names, prefix_names = _build_query_matchers(strip_patterns)

    pairs = urllib.parse.parse_qsl(parts.query, keep_blank_values=True)
    kept = [
        (k, v) for k, v in pairs if not _match_query_name(k, exact_names, prefix_names)
    ]
    normalized_url = urllib.parse.urlunsplit(
        (
            parts.scheme,
            parts.netloc,
            parts.path,
            urllib.parse.urlencode(kept, doseq=True),
            "",
        )
    )
    return canonicalize_url(normalized_url)


def urlencode(params: Mapping[str, Any] | Sequence[tuple[str, Any]]) -> str:
    """将字典类型的参数转为查询字符串。

    Args:
        params: 参数，如 ``{'a': 1, 'b': 2}``。

    Returns:
        查询字符串，如 ``a=1&b=2``。
    """
    return urllib.parse.urlencode(params)


def urldecode(url: str) -> dict[str, str]:
    """将 url 中的参数解析为字典，参数值会被解码。

    Args:
        url: url，如 ``xxx?a=1&b=2``。

    Returns:
        参数字典，如 ``{'a': '1', 'b': '2'}``。

    Raises:
        ValueError: 存在没有 ``=`` 的参数。
    """
    params_json = {}
    params = url.split("?")[-1].split("&")
    for param in params:
        key, value = param.split("=", 1)
        params_json[key] = unquote_url(value)

    return params_json


def unquote_url(url: str, encoding: str = "utf-8") -> str:
    """将 url 解码。

    Args:
        url: 待解码的 url。
        encoding: 编码。

    Returns:
        解码后的 url。
    """
    return urllib.parse.unquote(url, encoding=encoding)


def quote_url(url: str, encoding: str = "utf-8") -> str:
    """将 url 编码，保留 url 中的保留字符。

    编码规则参考 http://www.w3school.com.cn/tags/html_ref_urlencode.html

    Args:
        url: 待编码的 url。
        encoding: 编码。

    Returns:
        编码后的 url。
    """
    return urllib.parse.quote(url, safe="%;/?:@&=+$,", encoding=encoding)


def quote_chinese_word(text: str, encoding: str = "utf-8") -> str:
    """只对文本中的中文做 url 编码。

    Args:
        text: 文本。
        encoding: 编码。

    Returns:
        编码后的文本。
    """

    def quote_chinese_word_func(text: re.Match[str]) -> str:
        chinese_word = text.group(0)
        return urllib.parse.quote(chinese_word, encoding=encoding)

    return re.sub("([\u4e00-\u9fa5]+)", quote_chinese_word_func, text, flags=re.S)


def unescape(str: str) -> str:
    """反转义 html 实体。

    Args:
        str: 待反转义的文本。

    Returns:
        反转义后的文本。
    """
    return html.unescape(str)


def excape(str: str) -> str:
    """转义 html 特殊字符。

    Args:
        str: 待转义的文本。

    Returns:
        转义后的文本。
    """
    return html.escape(str)


_regexs = {}


# @log_function_time
def get_info(
    html: str,
    regexs: str | Iterable[str],
    allow_repeat: bool = True,
    fetch_one: bool = False,
    split: str | None = None,
) -> Any:  # noqa: ANN401 返回值类型取决于 fetch_one 与 split
    """按正则提取信息，依次尝试各正则，使用第一个匹配到结果的正则。

    Args:
        html: 待匹配的文本。
        regexs: 正则或正则列表，空字符串会被跳过。
        allow_repeat: 是否允许结果重复，为 False 时按出现顺序去重。
        fetch_one: 是否只取第一个匹配。
        split: 不为空时用其连接结果并返回字符串。

    Returns:
        fetch_one 为 True 时，只有一个分组返回该分组的字符串，多个分组返回
        元组，未匹配返回空字符串；否则返回 findall 的结果列表，指定 split
        时返回连接后的字符串。
    """
    regexs = (isinstance(regexs, str) and [regexs]) or regexs

    infos = []
    for regex in regexs:
        if regex == "":
            continue

        if regex not in _regexs:
            _regexs[regex] = re.compile(regex, re.S)

        if fetch_one:
            infos = _regexs[regex].search(html)
            if infos:
                infos = infos.groups()
            else:
                continue
        else:
            infos = _regexs[regex].findall(str(html))

        if len(infos) > 0:
            # print(regex)
            break

    if fetch_one:
        infos = infos if infos else ("",)
        return infos if len(infos) > 1 else infos[0]
    infos = (allow_repeat and infos) or sorted(set(infos), key=infos.index)
    return split.join(infos) if split else infos


def table_json(table: Selector, save_one_blank: bool = True) -> dict[str, str]:
    """将表格转为字典，适用于 key、value 在同一行交替排列的表格。

    Args:
        table: 使用 Selector 封装后的表格。
        save_one_blank: 是否把连续空格压缩为一个，为 False 时删除空格。

    Returns:
        表格数据字典，key 为空的项会被忽略。
    """
    data = {}

    trs = table.xpath(".//tr")
    for tr in trs:
        tds = tr.xpath("./td|./th")

        for i in range(0, len(tds), 2):
            if i + 1 > len(tds) - 1:
                break

            key = tds[i].xpath("string(.)").extract_first(default="").strip()
            value = tds[i + 1].xpath("string(.)").extract_first(default="").strip()
            value = replace_str(value, "[\f\n\r\t\v]", "")
            value = replace_str(value, " +", " " if save_one_blank else "")

            if key:
                data[key] = value

    return data


def get_table_row_data(table: Selector) -> list[list[str]]:
    """获取表格里每一行的数据。

    Args:
        table: 使用 Selector 封装后的表格。

    Returns:
        每行单元格文本组成的二维列表。
    """
    datas = []
    rows = table.xpath(".//tr")
    for row in rows:
        cols = row.xpath("./td|./th")
        row_datas = []
        for col in cols:
            data = col.xpath("string(.)").extract_first(default="").strip()
            row_datas.append(data)
        datas.append(row_datas)

    return datas


def rows2json(
    rows: Sequence[Sequence[Any]], keys: Sequence[Any] | None = None
) -> list[dict[Any, Any]]:
    """将行数据转为字典列表。

    Args:
        rows: 每一行的数据。
        keys: 字典的 key，为空时将 rows 的第一行作为 key。

    Returns:
        每行数据对应的字典列表。
    """
    data_start_pos = 0 if keys else 1
    datas = []
    keys = keys or rows[0]
    for values in rows[data_start_pos:]:
        datas.append(dict(zip(keys, values)))

    return datas


def get_form_data(form: Selector) -> dict[str, str | None]:
    """提取 form 中 input 提交的数据。

    Args:
        form: 使用 Selector 封装后的 form。

    Returns:
        name 到 value 的字典，没有 name 的 input 会被忽略。
    """
    data = {}
    inputs = form.xpath(".//input")
    for input in inputs:
        name = input.xpath("./@name").extract_first()
        value = input.xpath("./@value").extract_first()
        if name:
            data[name] = value

    return data


def get_domain(url: str) -> str:
    """获取 url 的域名（含端口）。

    Args:
        url: url。

    Returns:
        域名，url 不含协议时为空字符串。
    """
    return urllib.parse.urlparse(url).netloc


def get_index_url(url: str) -> str:
    """获取 url 的首页地址，即协议加域名。

    Args:
        url: url。

    Returns:
        首页地址。
    """
    return "/".join(url.split("/")[:3])


def get_ip(domain: str) -> str | int:
    """解析域名对应的 IP。

    Args:
        domain: 域名。

    Returns:
        第一个解析结果的 IP，IPv4 与 IPv6 下为字符串。
    """
    return socket.getaddrinfo(domain, "http")[0][4][0]


def get_localhost_ip() -> str:
    """获取本机 IP。

    利用 UDP 协议实现：生成一个 UDP 包，把自己的 IP 放入 UDP 协议头中，
    然后从 UDP 包中获取本机的 IP。这个方法并不会真实地向外部发包，所以
    用抓包工具是看不到的。

    Returns:
        本机 IP，获取失败时为空字符串。
    """
    s = None
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
    except OSError:
        ip = ""
    finally:
        if s:
            s.close()

    return ip


def ip_to_num(ip: str) -> int:
    """将 IPv4 地址转为整数。

    Args:
        ip: IPv4 地址。

    Returns:
        对应的整数。
    """
    import struct

    return socket.ntohl(struct.unpack("I", socket.inet_aton(str(ip)))[0])


def is_valid_proxy(proxy: str, check_url: str | None = None) -> bool:
    """检验代理是否有效。

    Args:
        proxy: 代理地址，如 ``xxx.xxx.xxx:xxx``。
        check_url: 用于检查的目标网站 url。为 None 时用 socket 连接代理
            服务器检查，但不能排除 Connection closed by foreign host。

    Returns:
        代理是否有效。
    """
    is_valid = False

    if check_url:
        proxies = {"http": f"http://{proxy}", "https": f"https://{proxy}"}
        headers = {
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, "
                "like Gecko) Chrome/69.0.3497.100 Safari/537.36"
            )
        }
        response = None
        try:
            response = requests.get(
                check_url, headers=headers, proxies=proxies, stream=True, timeout=20
            )
            is_valid = True

        except Exception as e:
            log.error("check proxy failed: %s %s", e, proxy)

        finally:
            if response:
                response.close()

    else:
        ip, port = proxy.split(":")
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sk:
            sk.settimeout(7)
            try:
                sk.connect((ip, int(port)))  # 检查代理服务器是否开着
                is_valid = True

            except Exception as e:
                log.error("check proxy failed: %s %s:%s", e, ip, port)

    return is_valid


def is_valid_url(url: str) -> bool:
    """验证 url 是否合法，支持 http、https 与 ftp。

    Args:
        url: url。

    Returns:
        url 是否合法。
    """
    return bool(re.match(r"(^https?:/{2}\w.+$)|(ftp://)", url))


def get_text(soup: Any, *args: Any) -> str:  # noqa: ANN401 任意带 get_text 方法的对象
    """调用对象的 get_text 方法获取文本。

    Args:
        soup: 带 get_text 方法的对象，如 BeautifulSoup。
        *args: 未使用，保留以兼容旧调用。

    Returns:
        文本，出错时为空字符串。
    """
    try:
        return soup.get_text()
    except Exception as e:
        log.error(e)
        return ""


def del_html_tag(
    content: str | None,
    save_line_break: bool = True,
    save_p: bool = False,
    save_img: bool = False,
) -> str | None:
    """删除 html 标签，同时删除 js、css、注释与 html 实体。

    Args:
        content: html 内容，为空时原样返回。
        save_line_break: 是否保留换行，为 True 时 p 标签的结束标签会转为换行。
        save_p: 是否保留 p 标签。
        save_img: 是否保留 img 标签。

    Returns:
        删除标签后的文本。
    """
    if not content:
        return content
    # js
    content = re.sub("(?i)<script(.|\n)*?</script>", "", content)  # (?)忽略大小写
    # css
    content = re.sub("(?i)<style(.|\n)*?</style>", "", content)  # (?)忽略大小写
    # 注释
    content = re.sub("<!--(.|\n)*?-->", "", content)
    # 干掉&nbsp;等无用的字符 但&xxx= 这种表示参数的除外
    content = re.sub("(?!&[a-z]+=)&[a-z]+;?", "", content)

    if save_p and save_img:
        content = re.sub("<(?!(p[ >]|/p>|img ))(.|\n)+?>", "", content)
    elif save_p:
        content = re.sub("<(?!(p[ >]|/p>))(.|\n)+?>", "", content)
    elif save_img:
        content = re.sub("<(?!img )(.|\n)+?>", "", content)
    elif save_line_break:
        content = re.sub("<(?!/p>)(.|\n)+?>", "", content)
        content = re.sub("</p>", "\n", content)
    else:
        content = re.sub("<(.|\n)*?>", "", content)

    if save_line_break:
        # 把非换行符的空白符替换为一个空格
        content = re.sub(r"[^\S\n]+", " ", content)
        # 把多个换行符替换为一个换行符 如\n\n\n 或 \n \n \n 替换为\n
        content = re.sub("(\n ?)+", "\n", content)
    else:
        content = re.sub(r"\s+", " ", content)
    return content.strip()


def del_html_js_css(content: str) -> str:
    """删除 html 中的 js、css 与注释。

    Args:
        content: html 内容。

    Returns:
        删除后的 html。
    """
    content = replace_str(content, "(?i)<script(.|\n)*?</script>")  # (?)忽略大小写
    content = replace_str(content, "(?i)<style(.|\n)*?</style>")
    return replace_str(content, "<!--(.|\n)*?-->")


def is_have_chinese(content: str) -> bool:
    """判断文本是否包含中文。

    Args:
        content: 文本。

    Returns:
        是否包含中文。
    """
    regex = "[\u4e00-\u9fa5]+"
    chinese_word = get_info(content, regex)
    return (chinese_word and True) or False


def is_have_english(content: str) -> bool:
    """判断文本是否包含英文字母。

    Args:
        content: 文本。

    Returns:
        是否包含英文字母。
    """
    regex = "[a-zA-Z]+"
    english_words = get_info(content, regex)
    return (english_words and True) or False


def is_false_like(value: object) -> bool:
    """判断值是否与 False 相等。

    框架用 False 表示否定的返回值或参数（如 validate 返回 False 丢弃请求、
    download_midware=False 不使用中间件），沿用上游 ``value == False`` 的语义：
    False、0、0.0、numpy.bool_(False) 等与 False 相等的值算，None、空字符串、
    空容器等其他假值不算。

    Args:
        value: 待判断的值。

    Returns:
        是否与 False 相等。
    """
    # False 与 0 相等，比较 0 与比较 False 结果一致
    return bool(value == 0)


def get_chinese_word(content: str) -> list[str]:
    """提取文本中连续的中文片段。

    Args:
        content: 文本。

    Returns:
        中文片段列表。
    """
    regex = "[\u4e00-\u9fa5]+"
    return get_info(content, regex)


def get_english_words(content: str) -> list[str] | str:
    """提取文本中连续的英文字母片段。

    Args:
        content: 文本。

    Returns:
        英文片段列表，没有英文时返回空字符串。
    """
    regex = "[a-zA-Z]+"
    english_words = get_info(content, regex)
    return english_words or ""


##################################################
def get_json(json_str: str | None) -> Any:  # noqa: ANN401 返回任意 JSON 值
    """将 json 字符串解析为对象，兼容单引号及 key 不带引号的写法。

    Args:
        json_str: json 格式的字符串。

    Returns:
        解析后的对象，json_str 为空或解析失败时为空字典。
    """
    try:
        return json.loads(json_str) if json_str else {}
    except Exception as e1:
        try:
            json_str = json_str.strip()
            json_str = json_str.replace("'", '"')
            keys = get_info(json_str, r"(\w+):")
            for key in keys:
                json_str = json_str.replace(key, f'"{key}"')

            return json.loads(json_str) if json_str else {}

        except Exception as e2:
            log.error(
                """
                e1: %s
                format json_str: %s
                e2: %s
                """,
                e1,
                json_str,
                e2,
            )

        return {}


def jsonp2json(jsonp: str) -> Any:  # noqa: ANN401 返回任意 JSON 值
    """将 jsonp 转为 json 对象。

    Args:
        jsonp: jsonp 字符串，如
            ``jQuery172013600082560040794_1553230569815({})``。

    Returns:
        解析后的对象。

    Raises:
        ValueError: 输入不是合法的 jsonp。
        TypeError: jsonp 不是字符串。
    """
    match = re.match(".*?({.*}).*", jsonp, re.S)
    if not match:
        raise ValueError("Invalid Input")
    try:
        return json.loads(match.group(1))
    except json.JSONDecodeError as e:
        raise ValueError("Invalid Input") from e


def dumps_json(
    data: Any,  # noqa: ANN401 任意可序列化对象或 json 字符串
    indent: int | None = 4,
    sort_keys: bool = False,
) -> str:
    """格式化 json，用于打印。

    Args:
        data: json 格式的字符串或 json 对象。
        indent: 缩进空格数，为 None 时不换行。
        sort_keys: 是否按 key 排序。

    Returns:
        格式化后的字符串，无法序列化为 json 时使用 pformat 的结果。
    """
    try:
        if isinstance(data, str):
            data = get_json(data)

        data = json.dumps(
            data,
            ensure_ascii=False,
            indent=indent,
            skipkeys=True,
            sort_keys=sort_keys,
            default=str,
        )

    except Exception:
        data = pformat(data)

    return data


def get_json_value(json_object: Any, key: str) -> Any:  # noqa: ANN401 任意 JSON 值
    """按 key 路径取 json 中的值。

    Args:
        json_object: json 对象或 json 格式的字符串。
        key: 键名，多层级时用点号连接，如 ``key1.key2`` 可取
            ``{'key1': {'key2': 3}}`` 中的 3。

    Returns:
        对应的值，取不到时返回空字符串。
    """
    current_key = ""
    value = ""
    try:
        json_object = (
            isinstance(json_object, str) and get_json(json_object)
        ) or json_object

        current_key = key.split(".")[0]
        value = json_object[current_key]

        key = key[key.find(".") + 1 :]
    except Exception:
        return value

    if key == current_key:
        return value
    return get_json_value(value, key)


def get_all_keys(
    datas: object, depth: int | None = None, current_depth: int = 0
) -> list[Any]:
    """递归获取 json 中所有字典的 key。

    Args:
        datas: dict 或 list，其他类型返回空列表。
        depth: 字典 key 的层级，默认不限制，层级从 1 开始。
        current_depth: 当前层级，递归内部使用，调用时无需传参。

    Returns:
        所有 key 组成的列表。
    """
    keys = []
    if depth and current_depth >= depth:
        return keys

    if isinstance(datas, list):
        for data in datas:
            keys.extend(get_all_keys(data, depth, current_depth=current_depth + 1))
    elif isinstance(datas, dict):
        for key, value in datas.items():
            keys.append(key)
            if isinstance(value, dict):
                keys.extend(get_all_keys(value, depth, current_depth=current_depth + 1))

    return keys


def to_chinese(unicode_str: str) -> str:
    r"""将 unicode 转义字符串转为中文。

    Args:
        unicode_str: 形如 ``\u4f60\u597d`` 的转义字符串。

    Returns:
        转换后的文本。
    """
    format_str = json.loads(f'{{"chinese":"{unicode_str}"}}')
    return format_str["chinese"]


##################################################
def replace_str(source_str: str, regex: str, replace_str: str = "") -> str:
    """按正则替换字符串。

    Args:
        source_str: 原字符串。
        regex: 正则。
        replace_str: 替换成的内容，默认为空字符串。

    Returns:
        替换后的字符串。
    """
    str_info = re.compile(regex)
    return str_info.sub(replace_str, source_str)


def del_redundant_blank_character(text: str) -> str:
    """将连续的空白符替换为一个空格。

    Args:
        text: 文本。

    Returns:
        处理后的文本。
    """
    return re.sub(r"\s+", " ", text)


##################################################
def get_conf_value(config_file: str, section: str, key: str) -> str:
    """读取 ini 配置文件中的值。

    Args:
        config_file: 配置文件路径，按 utf-8 读取。
        section: 节名。
        key: 键名。

    Returns:
        配置值。
    """
    cp = configparser.ConfigParser(allow_no_value=True)
    with codecs.open(config_file, "r", encoding="utf-8") as f:
        cp.read_file(f)
    return cp.get(section, key)


def mkdir(path: str) -> None:
    """创建目录，已存在或创建失败时忽略。

    Args:
        path: 目录路径。
    """
    try:
        if not os.path.exists(path):
            os.makedirs(path)
    except OSError:  # Python >2.5
        pass


def get_cache_path(
    filename: str, root_dir: str | None = None, local: bool = False
) -> str:
    """获取缓存文件路径，并确保其所在目录存在。

    Args:
        filename: 缓存文件名，可包含子目录。
        root_dir: 缓存根目录，为 None 时由 local 决定。
        local: 是否存储到当前脚本目录下的 .cache，否则存储到
            ``~/.feapder/cache``。

    Returns:
        缓存文件路径。
    """
    if root_dir is None:
        if local:
            root_dir = os.path.join(sys.path[0], ".cache")
        else:
            root_dir = os.path.join(os.path.expanduser("~"), ".feapder/cache")
    file_path = f"{root_dir}{os.sep}{filename}"
    os.makedirs(os.path.dirname(file_path), exist_ok=True)
    return f"{root_dir}{os.sep}{filename}"


def write_file(
    filename: str, content: Iterable[str], mode: str = "w", encoding: str = "utf-8"
) -> None:
    """写文件，会自动创建文件所在目录。

    Args:
        filename: 文件名（含路径）。
        content: 内容，字符串或字符串序列。
        mode: 打开模式，如 w 覆盖、a 追加。
        encoding: 编码。
    """
    directory = os.path.dirname(filename)
    mkdir(directory)
    with open(filename, mode, encoding=encoding) as file:
        file.writelines(content)


def read_file(
    filename: str, readlines: bool = False, encoding: str = "utf-8"
) -> str | list[str] | None:
    """读文件。

    Args:
        filename: 文件名（含路径）。
        readlines: 是否按行读取。
        encoding: 编码。

    Returns:
        按行读取时返回行列表，否则返回字符串；读取失败时返回 None。
    """
    content = None
    try:
        with open(filename, encoding=encoding) as file:
            content = file.readlines() if readlines else file.read()
    except Exception as e:
        log.error(e)

    return content


def get_oss_file_list(
    oss_handler: Any,  # noqa: ANN401 oss2.Bucket 等提供 list(prefix=...) 的对象
    prefix: str,
    date_range_min: str,
    date_range_max: str | None = None,
) -> Iterator[str]:
    """按日期范围逐个产出 OSS 中的文件路径。

    Args:
        oss_handler: OSS 操作对象，需提供 ``list(prefix=...)`` 方法。
        prefix: 路径前缀，如 ``xxx/xxx``。
        date_range_min: 时间范围最小值，日期分隔符为 /，如 ``2019/03/01``
            或 ``2019/03/01/00/00/00``。
        date_range_max: 时间范围最大值，格式同 date_range_min，默认与其相同。

    Yields:
        文件路径，如 ``html/xxx/2019/03/22/15/53/15/xxx.json.snappy``。
    """
    # 计算时间范围
    date_range_max = date_range_max or date_range_min
    date_format = "/".join(
        ["%Y", "%m", "%d", "%H", "%M", "%S"][: date_range_min.count("/") + 1]
    )
    time_interval = [
        {"days": 365},
        {"days": 31},
        {"days": 1},
        {"hours": 1},
        {"minutes": 1},
        {"seconds": 1},
    ][date_range_min.count("/")]
    date_range = get_between_date(
        date_range_min, date_range_max, date_format=date_format, **time_interval
    )

    for date in date_range:
        file_folder_path = os.path.join(prefix, date)
        objs = oss_handler.list(prefix=file_folder_path)
        for obj in objs:
            filename = obj.key
            yield filename


def is_html(url: str) -> bool:
    """请求 url 并根据 Content-Type 判断是否为网页。

    Args:
        url: url。

    Returns:
        是否为网页，url 为空或请求失败时为 False。
    """
    if not url:
        return False

    try:
        content_type = request.urlopen(url).info().get("Content-Type", "")

        return "text/html" in content_type
    except Exception as e:
        log.error(e)
        return False


def is_exist(file_path: str) -> bool:
    """判断文件或目录是否存在。

    Args:
        file_path: 文件或目录路径。

    Returns:
        是否存在。
    """
    return os.path.exists(file_path)


def download_file(
    url: str,
    file_path: str,
    *,
    call_func: Callable[[], Any] | None = None,
    proxies: dict[str, str] | None = None,
    data: bytes | None = None,
) -> int:
    """下载文件，会自动创建文件存储目录。

    Args:
        url: 地址。
        file_path: 文件存储地址。
        call_func: 下载成功的回调。
        proxies: 代理。
        data: 请求体。

    Returns:
        下载成功返回 1，url 为空或下载失败返回 0。
    """
    directory = os.path.dirname(file_path)
    mkdir(directory)

    # 进度条
    def progress_callfunc(blocknum: int, blocksize: int, totalsize: int) -> None:
        """在标准输出打印下载进度。

        Args:
            blocknum: 已经下载的数据块数。
            blocksize: 数据块的大小。
            totalsize: 远程文件的大小。
        """
        percent = 100.0 * blocknum * blocksize / totalsize
        if percent > 100:
            percent = 100
        # print ('进度条 %.2f%%' % percent, end = '\r')
        sys.stdout.write(f"进度条 {percent:.2f}%" + "\r")
        sys.stdout.flush()

    if url:
        try:
            if proxies:
                # create the object, assign it to a variable
                proxy = request.ProxyHandler(proxies)
                # construct a new opener using your proxy settings
                opener = request.build_opener(proxy)
                # install the openen on the module-level
                request.install_opener(opener)

            request.urlretrieve(url, file_path, progress_callfunc, data)

            if callable(call_func):
                call_func()
            return 1
        except Exception as e:
            log.error(e)
            return 0
    else:
        return 0


def get_file_list(path: str, ignore: Container[str] = []) -> list[str]:
    """递归获取目录下的文件列表。

    Args:
        path: 目录路径，可用 ``*`` 指定文件后缀，如 ``/root/*.py``；
            不是目录时返回只含该路径的列表。
        ignore: 要忽略的文件名或目录名。

    Returns:
        文件路径列表。
    """
    templist = path.split("*")
    path = templist[0]
    file_type = templist[1] if len(templist) >= 2 else ""

    # 递归遍历文件
    def get_file_list_(
        path: str, file_type: str, ignore: Container[str], all_file: list[str]
    ) -> list[str]:
        file_list = os.listdir(path)

        for file_name in file_list:
            if file_name in ignore:
                continue

            file_path = os.path.join(path, file_name)
            if os.path.isdir(file_path):
                get_file_list_(file_path, file_type, ignore, all_file)
            else:
                if not file_type or file_name.endswith(file_type):
                    all_file.append(file_path)

        return all_file

    if not os.path.isdir(path):
        return [path]
    return get_file_list_(path, file_type, ignore, [])


def rename_file(old_name: str, new_name: str) -> None:
    """重命名文件。

    Args:
        old_name: 原文件路径。
        new_name: 新文件路径。
    """
    os.rename(old_name, new_name)


def del_file(path: str, ignore: Container[str] = ()) -> None:
    """删除路径下的文件，删除失败时记录日志。

    Args:
        path: 文件或目录路径，规则同 get_file_list。
        ignore: 要忽略的文件名或目录名。
    """
    files = get_file_list(path, ignore)
    for file in files:
        try:
            os.remove(file)
        except Exception as e:
            log.error(
                """
                删除出错: %s
                Exception : %s
                """,
                file,
                str(e),
            )
        finally:
            pass


def get_file_type(file_name: str) -> str | None:
    """取文件后缀名。

    Args:
        file_name: 文件名。

    Returns:
        带点的后缀名，如 ``.py``，没有后缀时为空字符串；出错时返回 None。
    """
    try:
        return os.path.splitext(file_name)[1]
    except Exception as e:
        log.exception(e)


def get_file_path(file_path: str) -> str | None:
    """取文件所在目录。

    Args:
        file_path: 文件路径，如 ``/root/a.py``。

    Returns:
        所在目录，如 ``/root``；出错时返回 None。
    """
    try:
        return os.path.split(file_path)[0]
    except Exception as e:
        log.exception(e)


#############################################


def exec_js(js_code: str) -> Any:  # noqa: ANN401 js 执行结果可为任意类型
    """执行 js 代码。

    Args:
        js_code: js 代码。

    Returns:
        执行结果。
    """
    return execjs.eval(js_code)


def compile_js(js_func: str) -> Callable[..., Any]:
    """编译 js 函数。

    Args:
        js_func: js 函数代码。

    Returns:
        调用函数，用法如 ``fun('js_funName', param1, param2)``。
    """
    ctx = execjs.compile(js_func)
    return ctx.call


#############################################


def date_to_timestamp(date: str, time_format: str = "%Y-%m-%d %H:%M:%S") -> int:
    """将本地时间的日期字符串转为时间戳。

    Args:
        date: 日期字符串，如 ``2011-09-28 10:00:00``。
        time_format: 日期格式。

    Returns:
        秒级时间戳。
    """
    timestamp = time.mktime(time.strptime(date, time_format))
    return int(timestamp)


def timestamp_to_date(
    timestamp: float | None, time_format: str = "%Y-%m-%d %H:%M:%S"
) -> str:
    """将时间戳转为本地时间的日期字符串。

    Args:
        timestamp: 秒级时间戳。
        time_format: 日期格式。

    Returns:
        日期字符串。

    Raises:
        ValueError: timestamp 为 None。
    """
    if timestamp is None:
        raise ValueError("timestamp is null")

    date = time.localtime(timestamp)
    return time.strftime(time_format, date)


def get_current_timestamp() -> int:
    """获取当前秒级时间戳。

    Returns:
        秒级时间戳。
    """
    return int(time.time())


def get_current_date(date_format: str = "%Y-%m-%d %H:%M:%S") -> str:
    """获取当前本地时间的日期字符串。

    Args:
        date_format: 日期格式。

    Returns:
        日期字符串。
    """
    return datetime.datetime.now().strftime(date_format)
    # return time.strftime(date_format, time.localtime(time.time()))


def get_date_number(
    year: int | None = None, month: int | None = None, day: int | None = None
) -> tuple[int, int, int] | None:
    """获取指定日期对应的 ISO 年号、周数与星期，不传参数时取当天。

    Args:
        year: 年，如 2010。
        month: 月，如 6。
        day: 日，如 16。

    Returns:
        (年号, 第几周, 星期几) 元组，如 (2010, 24, 3)。只传部分参数且关闭
        断言时返回 None。

    Raises:
        AssertionError: 只传了部分参数。
    """
    if year and month and day:
        return datetime.date(year, month, day).isocalendar()
    if not any([year, month, day]):
        return datetime.datetime.now().isocalendar()
    assert year, "year 不能为空"
    assert month, "month 不能为空"
    assert day, "day 不能为空"
    return None


def get_between_date(
    begin_date: str,
    end_date: str | None = None,
    date_format: str = "%Y-%m-%d",
    **time_interval: float,
) -> list[str]:
    """获取一段时间内按间隔取的日期，默认每天一个，并总是包含结束日期。

    Args:
        begin_date: 开始日期，如 2018-10-01。
        end_date: 结束日期，默认为今天。
        date_format: 日期格式，应与 begin_date 的格式对应。
        **time_interval: 时间间隔，默认一天，支持 days、seconds、
            microseconds、milliseconds、minutes、hours、weeks。

    Returns:
        日期字符串列表。
    """
    date_list = []

    begin_date: datetime.datetime = datetime.datetime.strptime(begin_date, date_format)
    end_date: datetime.datetime = (
        datetime.datetime.strptime(end_date, date_format)
        if end_date
        else datetime.datetime.strptime(
            time.strftime(date_format, time.localtime(time.time())), date_format
        )
    )
    time_interval = time_interval or {"days": 1}

    while begin_date <= end_date:
        date_str = begin_date.strftime(date_format)
        date_list.append(date_str)

        begin_date += datetime.timedelta(**time_interval)

    if end_date.strftime(date_format) not in date_list:
        date_list.append(end_date.strftime(date_format))

    return date_list


def get_between_months(begin_date: str, end_date: str | None = None) -> list[str]:
    """获取一段时间内的月份，每次按自然月递增。

    Args:
        begin_date: 开始日期，如 2018-01-01。
        end_date: 结束日期，默认为今天。

    Returns:
        月份列表，如 ``['2018-01', '2018-02']``。
    """

    def add_months(dt: datetime.datetime, months: int) -> datetime.datetime:
        month = dt.month - 1 + months
        year = dt.year + month // 12
        month = month % 12 + 1
        day = min(dt.day, calendar.monthrange(year, month)[1])
        return dt.replace(year=year, month=month, day=day)

    date_list = []
    begin_date: datetime.datetime = datetime.datetime.strptime(begin_date, "%Y-%m-%d")
    end_date: datetime.datetime = (
        datetime.datetime.strptime(end_date, "%Y-%m-%d")
        if end_date
        else datetime.datetime.strptime(
            time.strftime("%Y-%m-%d", time.localtime(time.time())), "%Y-%m-%d"
        )
    )
    while begin_date <= end_date:
        date_str = begin_date.strftime("%Y-%m")
        date_list.append(date_str)
        begin_date = add_months(begin_date, 1)
    return date_list


def get_today_of_day(day_offset: int = 0) -> str:
    """获取相对今天偏移若干天的日期。

    Args:
        day_offset: 偏移天数，负数表示之前。

    Returns:
        日期字符串，如 2020-01-01。
    """
    return str(datetime.date.today() + datetime.timedelta(days=day_offset))


def get_days_of_month(year: int, month: int) -> int:
    """返回指定月份的天数。

    Args:
        year: 年。
        month: 月。

    Returns:
        天数。
    """
    return calendar.monthrange(year, month)[1]


def get_firstday_of_month(date: str) -> str:
    """获取日期所在月的第一天。

    Args:
        date: 日期，格式为 YYYY-MM-DD。

    Returns:
        该月第一天，格式为 YYYY-MM-DD。
    """
    year, month, day = date.split("-")
    year, month, day = int(year), int(month), int(day)

    days = "01"
    if int(month) < 10:
        month = "0" + str(int(month))
    arr = (year, month, days)
    return "-".join(f"{i}" for i in arr)


def get_lastday_of_month(date: str) -> str:
    """获取日期所在月的最后一天。

    Args:
        date: 日期，格式为 YYYY-MM-DD。

    Returns:
        该月最后一天，格式为 YYYY-MM-DD。
    """
    year, month, day = date.split("-")
    year, month, day = int(year), int(month), int(day)

    days = calendar.monthrange(year, month)[1]
    month = add_zero(month)
    arr = (year, month, days)
    return "-".join(f"{i}" for i in arr)


def get_firstday_month(month_offset: int = 0) -> str:
    """获取相对本月偏移若干月的那个月的第一天。

    Args:
        month_offset: 月份偏移量，负数表示之前。

    Returns:
        日期，格式为 YYYY-MM-DD。
    """
    (y, m, d) = get_year_month_and_days(month_offset)
    d = "01"
    arr = (y, m, d)
    return "-".join(f"{i}" for i in arr)


def get_lastday_month(month_offset: int = 0) -> str:
    """获取相对本月偏移若干月的那个月的最后一天。

    Args:
        month_offset: 月份偏移量，负数表示之前。

    Returns:
        日期，格式为 YYYY-MM-DD。
    """
    return "-".join(f"{i}" for i in get_year_month_and_days(month_offset))


def get_last_month(month_offset: int = 0) -> str:
    """获取相对本月偏移若干月的月份。

    Args:
        month_offset: 月份偏移量，负数表示之前。

    Returns:
        月份，格式为 YYYY-MM。
    """
    return "-".join(f"{i}" for i in get_year_month_and_days(month_offset)[:2])


def get_year_month_and_days(month_offset: int = 0) -> tuple[int | str, str, str]:
    """获取相对本月偏移若干月的年、月与该月天数。

    Args:
        month_offset: 月份偏移量，负数表示之前。

    Returns:
        (年, 月, 天数) 元组，如 ``('2019', '04', '30')``。月份落在今年时年
        为 int，否则为 str。
    """
    today = datetime.datetime.now()
    year, month = today.year, today.month

    this_year = int(year)
    this_month = int(month)
    total_month = this_month + month_offset
    if month_offset >= 0:
        if total_month <= 12:
            days = str(get_days_of_month(this_year, total_month))
            total_month = add_zero(total_month)
            return (year, total_month, days)
        i = total_month // 12
        j = total_month % 12
        if j == 0:
            i -= 1
            j = 12
        this_year += i
        days = str(get_days_of_month(this_year, j))
        j = add_zero(j)
        return (str(this_year), str(j), days)
    if (total_month > 0) and (total_month < 12):
        days = str(get_days_of_month(this_year, total_month))
        total_month = add_zero(total_month)
        return (year, total_month, days)
    i = total_month // 12
    j = total_month % 12
    if j == 0:
        i -= 1
        j = 12
    this_year += i
    days = str(get_days_of_month(this_year, j))
    j = add_zero(j)
    return (str(this_year), str(j), days)


def add_zero(n: int | str) -> str:
    """将数字补零到两位。

    Args:
        n: 数字或数字字符串。

    Returns:
        两位的数字字符串，如 01。
    """
    return f"{int(n):02d}"


def get_month(month_offset: int = 0) -> str:
    """获取相对今天偏移若干月的日期。

    日期取今天的日，超出该月天数时取该月最后一天。

    Args:
        month_offset: 月份偏移量，正数表示之后，负数表示之前。

    Returns:
        日期，格式为 YYYY-MM-DD。
    """
    today = datetime.datetime.now()
    day = add_zero(today.day)

    (y, m, d) = get_year_month_and_days(month_offset)
    arr = (y, m, d)
    if int(day) < int(d):
        arr = (y, m, day)
    return "-".join(f"{i}" for i in arr)


@run_safe_model("format_date")
def format_date(
    date: str, old_format: str = "", new_format: str = "%Y-%m-%d %H:%M:%S"
) -> str:
    """格式化日期。

    Args:
        date: 日期，如 ``2017年4月17日 3时27分12秒``。
        old_format: 原来的日期格式，如 ``%Y年%m月%d日 %H时%M分%S秒``，为空时
            按日期中出现的数字依次推断为年、月、日、时、分、秒。常用占位符：

            - %y 两位数的年份（00-99）
            - %Y 四位数的年份（000-9999）
            - %m 月份（01-12）
            - %d 月内的一天（0-31）
            - %H 24 小时制小时数（0-23）
            - %I 12 小时制小时数（01-12）
            - %M 分钟数（00-59）
            - %S 秒（00-59）
        new_format: 输出的日期格式。

    Returns:
        格式化后的日期，如 ``2017-04-17 03:27:12``；date 为空时返回空字符串，
        格式不匹配时原样返回 date。
    """
    if not date:
        return ""

    if not old_format:
        regex = r"(\d+)"
        numbers = get_info(date, regex, allow_repeat=True)
        formats = ["%Y", "%m", "%d", "%H", "%M", "%S"]
        old_format = date
        for i, number in enumerate(numbers[:6]):
            if i == 0 and len(number) == 2:  # 年份可能是两位 用小%y
                old_format = old_format.replace(
                    number, formats[i].lower(), 1
                )  # 替换一次 '2017年11月30日 11:49' 防止替换11月时，替换11小时
            else:
                old_format = old_format.replace(number, formats[i], 1)  # 替换一次

    try:
        date_obj = datetime.datetime.strptime(date, old_format)
        if "T" in date and "Z" in date:
            date_obj += datetime.timedelta(hours=8)
            date_str = date_obj.strftime("%Y-%m-%d %H:%M:%S")
        else:
            date_str = datetime.datetime.strftime(date_obj, new_format)

    except Exception:
        log.error("日期格式化出错，old_format = %s 不符合 %s 格式", old_format, date)
        date_str = date

    return date_str


def transform_lower_num(data_str: str) -> str:
    """将文本中的中文小写数字转为阿拉伯数字，只处理百以内的数。

    Args:
        data_str: 文本，如 ``三天前``。

    Returns:
        转换后的文本，如 ``3天前``；不含中文数字时原样返回。
    """
    num_map = {
        "一": "1",
        "二": "2",
        "两": "2",
        "三": "3",
        "四": "4",
        "五": "5",
        "六": "6",
        "七": "7",
        "八": "8",
        "九": "9",
        "十": "0",
    }
    pattern = f"[{'|'.join(num_map.keys())}|零]"
    res = re.search(pattern, data_str)
    if not res:
        #  如果字符串中没有包含中文数字 不做处理 直接返回
        return data_str

    data_str = data_str.replace("0", "零")
    for n in num_map:
        data_str = data_str.replace(n, num_map[n])

    re_data_str = re.findall(r"\d+", data_str)
    for i in re_data_str:
        if len(i) == 3:
            new_i = i.replace("0", "")
            data_str = data_str.replace(i, new_i, 1)
        elif len(i) == 4:
            new_i = i.replace("10", "")
            data_str = data_str.replace(i, new_i, 1)
        elif (len(i) == 2 and int(i) < 10) or (len(i) == 1 and int(i) == 0):
            new_i = int(i) + 10
            data_str = data_str.replace(i, str(new_i), 1)

    return data_str.replace("零", "0")


@run_safe_model("format_time")
def format_time(release_time: str, date_format: str = "%Y-%m-%d %H:%M:%S") -> str:
    """将相对时间或不完整的时间转为标准日期。

    支持 x年前、x月前、x周前、x天前、x小时前、x分钟前、前天、昨天、今天、
    刚刚等写法，缺年份时按当前年份补全。

    Args:
        release_time: 时间文本，如 ``2个月前``。
        date_format: 输出的日期格式。

    Returns:
        格式化后的日期。

    Examples:
        >>> format_time("2个月前")
        '2021-08-15 16:24:21'
        >>> format_time("2月前")
        '2021-08-15 16:24:36'
    """
    release_time = transform_lower_num(release_time)
    release_time = release_time.replace("日", "天").replace("/", "-")

    if "年前" in release_time:
        years = re.compile(r"(\d+)\s*年前").findall(release_time)
        years_ago = datetime.datetime.now() - datetime.timedelta(
            days=int(years[0]) * 365
        )
        release_time = years_ago.strftime("%Y-%m-%d %H:%M:%S")

    elif "月前" in release_time:
        months = re.compile(r"(\d+)[\s个]*月前").findall(release_time)
        months_ago = datetime.datetime.now() - datetime.timedelta(
            days=int(months[0]) * 30
        )
        release_time = months_ago.strftime("%Y-%m-%d %H:%M:%S")

    elif "周前" in release_time:
        weeks = re.compile(r"(\d+)\s*周前").findall(release_time)
        weeks_ago = datetime.datetime.now() - datetime.timedelta(days=int(weeks[0]) * 7)
        release_time = weeks_ago.strftime("%Y-%m-%d %H:%M:%S")

    elif "天前" in release_time:
        ndays = re.compile(r"(\d+)\s*天前").findall(release_time)
        days_ago = datetime.datetime.now() - datetime.timedelta(days=int(ndays[0]))
        release_time = days_ago.strftime("%Y-%m-%d %H:%M:%S")

    elif "小时前" in release_time:
        nhours = re.compile(r"(\d+)\s*小时前").findall(release_time)
        hours_ago = datetime.datetime.now() - datetime.timedelta(hours=int(nhours[0]))
        release_time = hours_ago.strftime("%Y-%m-%d %H:%M:%S")

    elif "分钟前" in release_time:
        nminutes = re.compile(r"(\d+)\s*分钟前").findall(release_time)
        minutes_ago = datetime.datetime.now() - datetime.timedelta(
            minutes=int(nminutes[0])
        )
        release_time = minutes_ago.strftime("%Y-%m-%d %H:%M:%S")

    elif "前天" in release_time:
        today = datetime.date.today()
        yesterday = today - datetime.timedelta(days=2)
        release_time = release_time.replace("前天", str(yesterday))

    elif "昨天" in release_time:
        today = datetime.date.today()
        yesterday = today - datetime.timedelta(days=1)
        release_time = release_time.replace("昨天", str(yesterday))

    elif "今天" in release_time:
        release_time = release_time.replace("今天", get_current_date("%Y-%m-%d"))

    elif "刚刚" in release_time:
        release_time = get_current_date()

    elif re.search(r"^\d\d:\d\d", release_time):
        release_time = get_current_date("%Y-%m-%d") + " " + release_time

    elif not re.compile(r"\d{4}").findall(release_time):
        month = re.compile(r"\d{1,2}").findall(release_time)
        if month and int(month[0]) <= int(get_current_date("%m")):
            release_time = get_current_date("%Y") + "-" + release_time
        else:
            release_time = str(int(get_current_date("%Y")) - 1) + "-" + release_time

    # 把日和小时粘在一起的拆开
    template = re.compile(r"(\d{4}-\d{1,2}-\d{2})(\d{1,2})")
    release_time = re.sub(template, r"\1 \2", release_time)
    return format_date(release_time, new_format=date_format)


def to_date(date_str: str, date_format: str = "%Y-%m-%d %H:%M:%S") -> datetime.datetime:
    """将日期字符串转为 datetime。

    Args:
        date_str: 日期字符串。
        date_format: 日期格式。

    Returns:
        datetime 对象。
    """
    return datetime.datetime.strptime(date_str, date_format)


def get_before_date(
    current_date: str,
    days: float,
    current_date_format: str = "%Y-%m-%d %H:%M:%S",
    return_date_format: str = "%Y-%m-%d %H:%M:%S",
) -> str:
    """获取相对指定时间偏移若干天的时间。

    Args:
        current_date: 基准时间。
        days: 偏移天数，-1 表示前一天，1 表示后一天。
        current_date_format: 基准时间的格式。
        return_date_format: 返回的时间格式。

    Returns:
        偏移后的时间字符串。
    """
    current_date: datetime.datetime = to_date(current_date, current_date_format)
    date_obj = current_date + datetime.timedelta(days=days)
    return datetime.datetime.strftime(date_obj, return_date_format)


def delay_time(sleep_time: float = 60) -> None:
    """睡眠指定时间，默认 1 分钟。

    Args:
        sleep_time: 睡眠时间，单位秒。
    """
    time.sleep(sleep_time)


def format_seconds(seconds: float) -> str:
    """将秒数转为天、小时、分、秒的描述，为 0 的单位会被省略。

    Args:
        seconds: 秒数，四舍五入到整秒。

    Returns:
        时长描述，如 ``2天3小时2分49秒``。
    """
    seconds = int(seconds + 0.5)  # 向上取整

    m, s = divmod(seconds, 60)
    h, m = divmod(m, 60)
    d, h = divmod(h, 24)

    times = ""
    if d:
        times += f"{d}天"
    if h:
        times += f"{h}小时"
    if m:
        times += f"{m}分"
    if s:
        times += f"{s}秒"

    return times


################################################
def get_md5(*args: object) -> str:
    """获取唯一的 32 位 md5，用于联合去重。

    Args:
        *args: 参与联合去重的值，会先转为字符串再拼接。

    Returns:
        32 位 md5，如 7c8684bcbdfcea6697650aa53d7b1405。
    """
    m = hashlib.md5()
    for arg in args:
        m.update(str(arg).encode())

    return m.hexdigest()


def get_sha1(*args: object) -> str:
    """获取唯一的 40 位 sha1，用于获取唯一的 id。

    Args:
        *args: 参与联合去重的值，会先转为字符串再拼接。

    Returns:
        40 位 sha1，如 ba4868b3f277c8e387b55d9e3d0be7c045cdd89e。
    """
    sha1 = hashlib.sha1()
    for arg in args:
        sha1.update(str(arg).encode())
    return sha1.hexdigest()  # 40位


def get_base64(data: object) -> str | None:
    """将数据转为字符串后做 base64 编码。

    Args:
        data: 数据。

    Returns:
        base64 字符串，data 为 None 时返回 None。
    """
    if data is None:
        return data
    return base64.b64encode(str(data).encode()).decode("utf8")


def get_uuid(key1: str = "", key2: str = "") -> str:
    """计算 uuid 值。

    可用于将两个字符串组成唯一的值，如将域名和新闻标题组成 uuid，形成联合
    索引。

    Args:
        key1: 第一个字符串。
        key2: 第二个字符串。

    Returns:
        uuid 字符串。两个参数都为空时返回随机的 uuid1，否则返回由参数确定的
        uuid。
    """
    uuid_object = ""

    if not key1 and not key2:
        uuid_object = uuid.uuid1()
    else:
        hash = md5(bytes(key1, "utf-8") + bytes(key2, "utf-8")).digest()
        uuid_object = uuid.UUID(bytes=hash[:16], version=3)

    return str(uuid_object)


def get_hash(text: Hashable) -> int:
    """计算内置 hash 值，同一进程内稳定。

    Args:
        text: 可哈希的对象。

    Returns:
        hash 值。
    """
    return hash(text)


##################################################


def cut_string(text: str, length: int) -> list[str]:
    """将文本按指定长度拆分。

    Args:
        text: 文本。
        length: 拆分长度。

    Returns:
        拆分后的列表，最后一段可能不足 length。
    """
    text_list = re.findall(f".{{{length:d}}}", text, re.S)
    leave_text = text[len(text_list) * length :]
    if leave_text:
        text_list.append(leave_text)

    return text_list


def get_random_string(length: int = 1) -> str:
    """生成由字母和数字组成、字符不重复的随机字符串。

    Args:
        length: 长度。

    Returns:
        随机字符串。
    """
    return "".join(random.sample(string.ascii_letters + string.digits, length))


def get_random_password(length: int = 8, special_characters: str = "") -> str:
    """创建随机密码，包含大写字母、小写字母和数字。

    Args:
        length: 密码长度。
        special_characters: 特殊字符，不为空时密码至少包含其中一个。

    Returns:
        指定长度的密码。
    """
    while True:
        random_password = "".join(
            random.sample(
                string.ascii_letters + string.digits + special_characters, length
            )
        )
        if (
            re.search("[0-9]", random_password)
            and re.search("[A-Z]", random_password)
            and re.search("[a-z]", random_password)
        ) and (
            not special_characters
            or set(random_password).intersection(special_characters)
        ):
            break

    return random_password


def get_random_email(
    length: int | None = None,
    email_types: list[str] | None = None,
    special_characters: str = "",
) -> str:
    """随机生成邮箱。

    Args:
        length: 邮箱用户名长度，为空时随机取 4 到 12。
        email_types: 邮箱域名列表，为空时使用内置的常见邮箱域名。
        special_characters: 用户名可包含的特殊字符。

    Returns:
        邮箱地址。
    """
    if not length:
        length = random.randint(4, 12)
    if not email_types:
        email_types = [
            "qq.com",
            "163.com",
            "gmail.com",
            "yahoo.com",
            "hotmail.com",
            "yeah.net",
            "126.com",
            "139.com",
            "sohu.com",
        ]

    email_body = get_random_password(length, special_characters)
    email_type = random.choice(email_types)

    return email_body + "@" + email_type


#################################


def dumps_obj(obj: object) -> bytes:
    """用 pickle 序列化对象。

    Args:
        obj: 对象。

    Returns:
        序列化后的字节串。
    """
    return pickle.dumps(obj)


def loads_obj(obj_str: bytes) -> Any:  # noqa: ANN401 反序列化得到的对象类型不定
    """用 pickle 反序列化对象。

    Args:
        obj_str: pickle 序列化后的字节串。

    Returns:
        反序列化得到的对象。
    """
    return pickle.loads(obj_str)


def get_method(obj: object, name: object) -> Any:  # noqa: ANN401 可取到任意属性
    """获取对象的属性或方法。

    Args:
        obj: 对象。
        name: 属性名，会先转为字符串。

    Returns:
        属性值，不存在时返回 None。
    """
    name = str(name)
    try:
        return getattr(obj, name)
    except AttributeError:
        log.error("Method %r not found in: %s", name, obj)
        return None


def switch_workspace(project_path: str) -> None:
    """切换当前工作目录。

    Args:
        project_path: 目标目录。
    """
    os.chdir(project_path)  # 切换工作路经


############### 数据库相关 #######################
def format_sql_value(value: object) -> object:
    """将值转为可写入 sql 的形式。

    字符串去除首尾空白，列表与字典转为 json，日期与时间转为字符串，布尔值
    转为整数，Decimal 转为字符串，其余原样返回。

    Args:
        value: 原始值。

    Returns:
        转换后的值。
    """
    if isinstance(value, str):
        value = value.strip()

    elif isinstance(value, (list, dict)):
        value = dumps_json(value, indent=None)

    elif isinstance(value, (datetime.date, datetime.time)):
        value = str(value)

    elif isinstance(value, bool):
        value = int(value)

    elif isinstance(value, decimal.Decimal):
        # 以字符串字面量写入，由 MySQL 精确转换，避免转 float 丢失精度
        value = str(value)

    return value


def list2str(datas: Iterable[object]) -> str:
    """将列表转为 sql 中的元组字符串，单个元素时不带末尾逗号。

    Args:
        datas: 列表，如 ``[1, 2]``。

    Returns:
        元组字符串，如 ``(1, 2)``。
    """
    data_str = str(tuple(datas))
    return re.sub(r",\)$", ")", data_str)


def make_insert_sql(
    table: str,
    data: Mapping[str, object],
    auto_update: bool = False,
    update_columns: str | Sequence[str] = (),
    insert_ignore: bool = False,
) -> str:
    """生成插入数据的 sql，适用于 mysql。

    oracle 数据库的时间需要 to_date 处理（TODO）。

    Args:
        table: 表名。
        data: 表数据，key 为列名。
        auto_update: 是否使用 replace into 完全覆盖已存在的数据。
        update_columns: 需要更新的列，默认全部。指定时 auto_update 无效，
            duplicate key 冲突时更新指定的列。
        insert_ignore: 数据已存在时是否忽略。

    Returns:
        sql 语句。
    """
    keys = [f"`{key}`" for key in data]
    keys = list2str(keys).replace("'", "")

    values = [format_sql_value(value) for value in data.values()]
    values = list2str(values)

    if update_columns:
        if not isinstance(update_columns, (tuple, list)):
            update_columns = [update_columns]
        update_columns_ = ", ".join([f"{key}=values({key})" for key in update_columns])
        sql = (
            f"insert{' ignore' if insert_ignore else ''} into `{{table}}` {{keys}} "
            f"values {{values}} on duplicate key update {update_columns_}"
        )

    elif auto_update:
        sql = "replace into `{table}` {keys} values {values}"
    else:
        sql = "insert%s into `{table}` {keys} values {values}" % (
            " ignore" if insert_ignore else ""
        )

    return sql.format(table=table, keys=keys, values=values).replace("None", "null")


def make_update_sql(table: str, data: Mapping[str, object], condition: str) -> str:
    """生成更新数据的 sql，适用于 mysql。

    oracle 数据库的时间需要 to_date 处理（TODO）。

    Args:
        table: 表名。
        data: 要更新的数据，key 为列名。
        condition: where 条件。

    Returns:
        sql 语句。
    """
    key_values = []

    for key, value in data.items():
        value = format_sql_value(value)
        if isinstance(value, str):
            key_values.append(f"`{key}`={value!r}")
        elif value is None:
            key_values.append(f"`{key}`=null")
        else:
            key_values.append(f"`{key}`={value}")

    key_values = ", ".join(key_values)

    sql = "update `{table}` set {key_values} where {condition}"
    return sql.format(table=table, key_values=key_values, condition=condition)


def make_batch_sql(
    table: str,
    datas: Sequence[Mapping[str, object]],
    auto_update: bool = False,
    update_columns: object = (),
    update_columns_value: Sequence[object] = (),
) -> tuple[str, list[list[object]]]:
    """生成批量插入的 sql 及对应的参数。

    Args:
        table: 表名。
        datas: 表数据列表，各条数据的列取并集，缺失的列填 None。
        auto_update: 是否使用 replace into 完全覆盖已存在的数据。
        update_columns: 需要更新的列，默认全部。指定时 auto_update 无效，
            duplicate key 冲突时更新指定的列。
        update_columns_value: 需要更新的列的值，默认为 datas 里对应的值。
            值为字符串时需要主动加单引号，如 ``update_columns_value=("'test'",)``。

    Returns:
        (带 %s 占位符的 sql, 每条数据的值列表) 元组。

    Raises:
        ValueError: datas 为空。
    """
    if not datas:
        raise ValueError("datas 不能为空")

    keys = list({key for data in datas for key in data})
    values_placeholder = ["%s"] * len(keys)

    values = []
    for data in datas:
        value = []
        for key in keys:
            current_data = data.get(key)
            current_data = format_sql_value(current_data)

            value.append(current_data)

        values.append(value)

    keys = [f"`{key}`" for key in keys]
    keys = list2str(keys).replace("'", "")

    values_placeholder = list2str(values_placeholder).replace("'", "")

    if update_columns:
        if not isinstance(update_columns, (tuple, list)):
            update_columns = [update_columns]
        if update_columns_value:
            update_columns_ = ", ".join(
                [
                    f"`{key}`={value}"
                    for key, value in zip(update_columns, update_columns_value)
                ]
            )
        else:
            update_columns_ = ", ".join(
                [f"`{key}`=values(`{key}`)" for key in update_columns]
            )
        sql = (
            f"insert into `{table}` {keys} values {values_placeholder} "
            f"on duplicate key update {update_columns_}"
        )
    elif auto_update:
        sql = f"replace into `{table}` {keys} values {values_placeholder}"
    else:
        sql = f"insert ignore into `{table}` {keys} values {values_placeholder}"

    return sql, values


############### json相关 #######################


def key2underline(key: str, strict: bool = True) -> str:
    """将驼峰式的 key 转为下划线式。

    Args:
        key: 驼峰式的 key。
        strict: 是否严格模式。为 True 时每个大写字母单独成词，否则连续的
            大写字母视为一个词。

    Returns:
        下划线式的 key。

    Examples:
        >>> key2underline("HelloWord")
        'hello_word'
        >>> key2underline("SHData", strict=True)
        's_h_data'
        >>> key2underline("SHData", strict=False)
        'sh_data'
        >>> key2underline("SHDataHi", strict=False)
        'sh_data_hi'
        >>> key2underline("SHDataHi", strict=True)
        's_h_data_hi'
        >>> key2underline("dataHi", strict=True)
        'data_hi'
    """
    regex = "[A-Z]*" if not strict else "[A-Z]"
    capitals = re.findall(regex, key)

    if capitals:
        for capital in capitals:
            if not capital:
                continue
            if key.startswith(capital):
                if len(capital) > 1:
                    key = key.replace(
                        capital, capital[:-1].lower() + "_" + capital[-1].lower(), 1
                    )
                else:
                    key = key.replace(capital, capital.lower(), 1)
            else:
                if len(capital) > 1:
                    key = key.replace(capital, "_" + capital.lower() + "_", 1)
                else:
                    key = key.replace(capital, "_" + capital.lower(), 1)

    return key.strip("_")


def key2hump(key: str) -> str:
    """将下划线式的 key 转为首字母大写的驼峰式。

    Args:
        key: 下划线式的 key。

    Returns:
        驼峰式的 key。
    """
    return key.title().replace("_", "")


def format_json_key(json_data: Mapping[str, Any]) -> dict[str, Any]:
    """将字典的 key 由驼峰式转为下划线式。

    Args:
        json_data: 字典。

    Returns:
        key 转换后的新字典。
    """
    json_data_correct = {}
    for key, value in json_data.items():
        key = key2underline(key)
        json_data_correct[key] = value

    return json_data_correct


def quick_to_json(text: str) -> dict[str, Any]:
    """将浏览器上复制的 header 快速转为字典。

    值能被当作 python 表达式求值时使用求值结果，否则使用原字符串。

    Args:
        text: 每行一个 ``key: value`` 的文本。

    Returns:
        header 字典。
    """
    contents = text.split("\n")
    json = {}
    for content in contents:
        if content == "\n":
            continue

        content = content.strip()
        regex = ["(:?.*?):(.*)", "(.*?):? +(.*)", "([^:]*)"]

        result = get_info(content, regex)
        result = result[0] if isinstance(result[0], tuple) else result
        try:
            json[result[0]] = eval(result[1].strip())
        except (SyntaxError, NameError, TypeError, ValueError, AttributeError):
            # 值不是 python 表达式（如 text/html、keep-alive）时保留原字符串
            json[result[0]] = result[1].strip()

    return json


##############################


def print_pretty(object: object) -> None:
    """用 pprint 打印对象。

    Args:
        object: 要打印的对象。
    """
    pprint(object)


def print_params2json(url: str) -> None:
    """将 url 中的参数以 json 格式打印，参数值不做解码。

    Args:
        url: url。
    """
    params_json = {}
    params = url.split("?")[-1].split("&")
    for param in params:
        key_value = param.split("=", 1)
        params_json[key_value[0]] = key_value[1]

    print(dumps_json(params_json))


def print_cookie2json(cookie_str_or_list: str | Iterable[Mapping[str, Any]]) -> None:
    """将 cookie 以 json 格式打印。

    Args:
        cookie_str_or_list: cookie 字符串，或 selenium 生成的 cookie 列表。
    """
    if isinstance(cookie_str_or_list, str):
        cookie_json = {}
        cookies = cookie_str_or_list.split("; ")
        for cookie in cookies:
            name, value = cookie.split("=")
            cookie_json[name] = value
    else:
        cookie_json = get_cookies_from_selenium_cookie(cookie_str_or_list)

    print(dumps_json(cookie_json))


###############################


def flatten(x: Iterable[Any]) -> list[Any]:
    """将嵌套序列递归展开为一维列表，字符串与字节串不展开。

    Args:
        x: 可迭代对象。

    Returns:
        展开后的列表。

    Examples:
        >>> [1, 2, [3,4], (5,6)]
        [1, 2, [3, 4], (5, 6)]
        >>> flatten([[[1,2,3], (42,None)], [4,5], [6], 7, (8,9,10)])
        [1, 2, 3, 42, None, 4, 5, 6, 7, 8, 9, 10]
        >>> flatten(["foo", "bar"])
        ['foo', 'bar']
        >>> flatten(["foo", ["baz", 42], "bar"])
        ['foo', 'baz', 42, 'bar']
    """
    return list(iflatten(x))


def iflatten(x: Iterable[Any]) -> Iterator[Any]:
    """与 flatten 相同，但返回迭代器。

    Args:
        x: 可迭代对象。

    Yields:
        展开后的元素。
    """
    for el in x:
        if _is_listlike(el):
            yield from flatten(el)
        else:
            yield el


def _is_listlike(x: object) -> bool:
    """判断对象是否为可迭代且不是字符串或字节串。

    Examples:
        >>> _is_listlike("foo")
        False
        >>> _is_listlike(5)
        False
        >>> _is_listlike(b"foo")
        False
        >>> _is_listlike([b"foo"])
        True
        >>> _is_listlike((b"foo",))
        True
        >>> _is_listlike({})
        True
        >>> _is_listlike(set())
        True
        >>> _is_listlike((x for x in range(3)))
        True
        >>> _is_listlike(six.moves.xrange(5))
        True
    """
    return hasattr(x, "__iter__") and not isinstance(x, (six.text_type, bytes))


###################


def re_def_supper_class(obj: type, supper_class: type) -> None:
    """重新定义类的父类。

    Args:
        obj: 类，如 ``class A`` 中的 A，或 A 的实例的 ``a.__class__``。
        supper_class: 新的父类。
    """
    obj.__bases__ = (supper_class,)


###################
freq_limit_record = {}


def reach_freq_limit(rate_limit: int, *key: object) -> bool:
    """判断是否达到频率限制，未达到时记录本次调用。

    优先使用 redis 记录，redis 连接失败时退化为进程内存记录。

    Args:
        rate_limit: 限制时间，单位秒，为 0 时不限制。
        *key: 频率限制的 key。

    Returns:
        是否达到频率限制。
    """
    if rate_limit == 0:
        return False

    msg_md5 = get_md5(*key)
    limit_key = f"rate_limit:{msg_md5}"
    try:
        if get_redisdb().strget(limit_key):
            return True

        get_redisdb().strset(limit_key, time.time(), ex=rate_limit)
    except redis.exceptions.ConnectionError:
        # 使用内存做频率限制
        global freq_limit_record

        if limit_key not in freq_limit_record:
            freq_limit_record[limit_key] = time.time()
            return False

        if time.time() - freq_limit_record.get(limit_key) < rate_limit:
            return True
        freq_limit_record[limit_key] = time.time()

    return False


def dingding_warning(
    message: str,
    *,
    message_prefix: str | None = None,
    rate_limit: int | None = None,
    url: str | None = None,
    user_phone: str | list[str] | None = None,
    user_id: str | list[str] | None = None,
    secret: str | None = None,
) -> bool | None:
    """发送钉钉报警，user_phone 与 user_id 二选一即可。

    未传的参数从 setting 中读取最新配置。

    Args:
        message: 报警内容。
        message_prefix: 消息摘要，用于去重。
        rate_limit: 报警频率，单位秒，相同的报警内容在 rate_limit 时间内只会
            报警一次。
        url: 钉钉报警 url。
        user_phone: 被@的群成员手机号，支持列表，可指定多个。
        user_id: 被@的群成员 userId，支持列表，可指定多个。
        secret: 钉钉报警加签密钥。

    Returns:
        发送成功返回 True，失败返回 False；未配置 url、消息为空或触发频率
        限制时返回 None。
    """
    # 为了加载最新的配置
    rate_limit = rate_limit if rate_limit is not None else setting.WARNING_INTERVAL
    url = url or setting.DINGDING_WARNING_URL
    user_phone = user_phone or setting.DINGDING_WARNING_PHONE
    user_id = user_id or setting.DINGDING_WARNING_USER_ID
    secret = secret or setting.DINGDING_WARNING_SECRET
    if secret:
        timestamp = str(round(time.time() * 1000))
        secret_enc = secret.encode("utf-8")
        string_to_sign_enc = f"{timestamp}\n{secret}".encode()
        hmac_code = hmac.new(
            secret_enc, string_to_sign_enc, digestmod=hashlib.sha256
        ).digest()
        sign = urllib.parse.quote_plus(base64.b64encode(hmac_code))
        url = f"{url}&timestamp={timestamp}&sign={sign}"

    if not all([url, message]):
        return None

    if reach_freq_limit(rate_limit, url, user_phone, message_prefix or message):
        log.info("报警时间间隔过短，此次报警忽略。 内容 %s", message)
        return None

    if isinstance(user_phone, str):
        user_phone = [user_phone] if user_phone else []

    if isinstance(user_id, str):
        user_id = [user_id] if user_id else []

    data = {
        "msgtype": "text",
        "text": {"content": message},
        "at": {
            "atMobiles": user_phone,
            "atUserIds": user_id,
            "isAtAll": setting.DINGDING_WARNING_ALL,
        },
    }

    headers = {"Content-Type": "application/json"}

    try:
        response = requests.post(
            url, headers=headers, data=json.dumps(data).encode("utf8")
        )
        result = response.json()
        response.close()
        if result.get("errcode") == 0:
            return True
        raise Exception(result.get("errmsg"))
    except Exception as e:
        log.error("报警发送失败。 报警内容 %s, error: %s", message, e)
        return False


def email_warning(
    message: str,
    title: str,
    message_prefix: str | None = None,
    email_sender: str | None = None,
    email_password: str | None = None,
    email_receiver: str | list[str] | None = None,
    email_smtpserver: str | None = None,
    rate_limit: int | None = None,
) -> bool | None:
    """发送邮件报警。

    未传的参数从 setting 中读取最新配置。

    Args:
        message: 报警内容。
        title: 邮件标题。
        message_prefix: 消息摘要，用于去重。
        email_sender: 发件人邮箱。
        email_password: 发件人邮箱授权码。
        email_receiver: 收件人邮箱，支持列表。
        email_smtpserver: SMTP 服务器地址。
        rate_limit: 报警频率，单位秒，相同的报警内容在 rate_limit 时间内只会
            报警一次。

    Returns:
        是否发送成功；缺少必要配置、消息为空或触发频率限制时返回 None。
    """
    # 为了加载最新的配置
    email_sender = email_sender or setting.EMAIL_SENDER
    email_password = email_password or setting.EMAIL_PASSWORD
    email_receiver = email_receiver or setting.EMAIL_RECEIVER
    email_smtpserver = email_smtpserver or setting.EMAIL_SMTPSERVER
    rate_limit = rate_limit if rate_limit is not None else setting.WARNING_INTERVAL

    if not all([message, email_sender, email_password, email_receiver]):
        return None

    if reach_freq_limit(
        rate_limit, email_receiver, email_sender, message_prefix or message
    ):
        log.info("报警时间间隔过短，此次报警忽略。 内容 %s", message)
        return None

    if isinstance(email_receiver, str):
        email_receiver = [email_receiver]

    with EmailSender(
        username=email_sender, password=email_password, smtpserver=email_smtpserver
    ) as email:
        return email.send(receivers=email_receiver, title=title, content=message)


def linkedsee_warning(
    message: str,
    rate_limit: int = 3600,
    message_prefix: str | None = None,
    token: str | None = None,
) -> requests.Response | None:
    """发送灵犀电话报警。

    Args:
        message: 报警内容。
        rate_limit: 报警频率，单位秒，相同的报警内容在 rate_limit 时间内只会
            报警一次。
        message_prefix: 消息摘要，用于去重。
        token: 灵犀 servicetoken。

    Returns:
        报警接口的响应；未设置 token 或触发频率限制时返回 None。
    """
    if not token:
        log.info("未设置灵犀token，不支持报警")
        return None

    if reach_freq_limit(rate_limit, token, message_prefix or message):
        log.info("报警时间间隔过短，此次报警忽略。 内容 %s", message)
        return None

    headers = {"servicetoken": token, "Content-Type": "application/json"}

    url = "http://www.linkedsee.com/alarm/zabbix"

    data = {"content": message}
    return requests.post(url, data=json.dumps(data), headers=headers)


def wechat_warning(
    message: str,
    message_prefix: str | None = None,
    rate_limit: int | None = None,
    url: str | None = None,
    user_phone: str | list[str] | None = None,
    all_users: bool | None = None,
) -> bool | None:
    """发送企业微信报警。

    未传的参数从 setting 中读取最新配置。

    Args:
        message: 报警内容。
        message_prefix: 消息摘要，用于去重。
        rate_limit: 报警频率，单位秒，相同的报警内容在 rate_limit 时间内只会
            报警一次。
        url: 企业微信机器人 webhook 地址。
        user_phone: 被@的群成员手机号，支持列表。
        all_users: 是否@所有人；未指定被@的成员时也会@所有人。

    Returns:
        发送成功返回 True，失败返回 False；未配置 url、消息为空或触发频率
        限制时返回 None。
    """
    # 为了加载最新的配置
    rate_limit = rate_limit if rate_limit is not None else setting.WARNING_INTERVAL
    url = url or setting.WECHAT_WARNING_URL
    user_phone = user_phone or setting.WECHAT_WARNING_PHONE
    all_users = all_users if all_users is not None else setting.WECHAT_WARNING_ALL

    if isinstance(user_phone, str):
        user_phone = [user_phone] if user_phone else []

    if all_users is True or not user_phone:
        user_phone = ["@all"]

    if not all([url, message]):
        return None

    if reach_freq_limit(rate_limit, url, user_phone, message_prefix or message):
        log.info("报警时间间隔过短，此次报警忽略。 内容 %s", message)
        return None

    data = {
        "msgtype": "text",
        "text": {"content": message, "mentioned_mobile_list": user_phone},
    }

    headers = {"Content-Type": "application/json"}

    try:
        response = requests.post(
            url, headers=headers, data=json.dumps(data).encode("utf8")
        )
        result = response.json()
        response.close()
        if result.get("errcode") == 0:
            return True
        raise Exception(result.get("errmsg"))
    except Exception as e:
        log.error("报警发送失败。 报警内容 %s, error: %s", message, e)
        return False


def feishu_warning(
    message: str,
    message_prefix: str | None = None,
    rate_limit: int | None = None,
    url: str | None = None,
    user: dict[str, str] | list[dict[str, str]] | None = None,
    level: str | None = None,
) -> bool | None:
    """发送飞书卡片消息告警。

    未传的参数从 setting 中读取最新配置。

    Args:
        message: 告警内容。
        message_prefix: 告警标题前缀，有值时作为卡片标题。
        rate_limit: 频率限制，单位秒。
        url: 飞书机器人 webhook 地址。
        user: ``{"open_id": "ou_xxxxx"}``、``{"user_id": "u_xxxxx"}`` 或其
            列表，name 为可选备注字段。
        level: 告警级别 info、warning、error，决定卡片头部颜色，无法识别时
            按 info。

    Returns:
        发送成功返回 True，失败返回 False；未配置 url、消息为空或触发频率
        限制时返回 None。
    """
    # 为了加载最新的配置
    rate_limit = rate_limit if rate_limit is not None else setting.WARNING_INTERVAL
    url = url or setting.FEISHU_WARNING_URL
    user = user or setting.FEISHU_WARNING_USER

    if not all([url, message]):
        return None

    if reach_freq_limit(rate_limit, url, user, message_prefix or message):
        log.info("报警时间间隔过短，此次报警忽略。 内容 %s", message)
        return None

    if isinstance(user, dict):
        user = [user] if user else []

    colors = {"info": "green", "warning": "orange", "error": "red"}
    elements = [
        {"tag": "div", "text": {"tag": "lark_md", "content": message}},
        {"tag": "hr"},
        {
            "tag": "div",
            "text": {
                "tag": "lark_md",
                "content": f"**告警时间:** {get_current_date()}",
            },
        },
    ]

    if setting.FEISHU_WARNING_ALL:
        at = "<at id=all></at>"
    else:
        # open_id 与 user_id 同时存在时优先 open_id
        at = " ".join(
            f"<at id={u.get('open_id') or u.get('user_id')}></at>"
            for u in user or []
            if u.get("open_id") or u.get("user_id")
        )
    if at:
        elements.append({"tag": "div", "text": {"tag": "lark_md", "content": at}})

    data = {
        "msg_type": "interactive",
        "card": {
            "header": {
                "title": {
                    "tag": "plain_text",
                    "content": message_prefix or "feapder报警系统",
                },
                "template": colors.get((level or "info").lower(), "green"),
            },
            "elements": elements,
        },
    }
    headers = {"Content-Type": "application/json"}

    try:
        response = requests.post(
            url, headers=headers, data=json.dumps(data).encode("utf8")
        )
        result = response.json()
        response.close()
        if result.get("code") == 0:
            return True
        raise Exception(result.get("msg"))
    except Exception as e:
        log.error("报警发送失败。 报警内容 %s, error: %s", message, e)
        return False


def qmsg_warning(
    message: str,
    message_prefix: str | None = None,
    rate_limit: int | None = None,
    url: str | None = None,
    user_qq: str | list[str | int] | None = None,
    bot_qq: str | None = None,
) -> bool | None:
    """发送 Qmsg 酱 QQ 报警。

    未传的参数从 setting 中读取最新配置。

    Args:
        message: 报警内容。
        message_prefix: 消息摘要，用于去重。
        rate_limit: 报警频率，单位秒，相同的报警内容在 rate_limit 时间内只会
            报警一次。
        url: Qmsg 推送地址。
        user_qq: 接收消息的 QQ 号，支持列表。
        bot_qq: 发送消息的机器人 QQ 号。

    Returns:
        发送成功返回 True，失败返回 False；未配置 url、消息为空或触发频率
        限制时返回 None。
    """
    # 为了加载最新的配置
    rate_limit = rate_limit if rate_limit is not None else setting.WARNING_INTERVAL
    url = url or setting.QMSG_WARNING_URL
    user_qq = user_qq or setting.QMSG_WARNING_QQ
    bot_qq = bot_qq or setting.QMSG_WARNING_BOT

    if isinstance(user_qq, list):
        user_qq = ",".join(map(str, user_qq))

    if not all([url, message]):
        return None

    if reach_freq_limit(rate_limit, url, user_qq, message_prefix or message):
        log.info("报警时间间隔过短，此次报警忽略。 内容 %s", message)
        return None

    data = {
        "msg": message,
        "qq": user_qq,
        "bot": bot_qq,
    }

    headers = {"Content-Type": "application/json"}

    try:
        response = requests.post(
            url, headers=headers, data=json.dumps(data).encode("utf8")
        )
        result = response.json()
        response.close()
        if result.get("code") == 0:
            return True
        raise Exception(result.get("reason"))
    except Exception as e:
        log.error("报警发送失败。 报警内容 %s, error: %s", message, e)
        return False


_LEVEL_PRIORITY = {"INFO": 20, "WARNING": 30, "ERROR": 40}


def send_msg(
    msg: str,
    level: str = "INFO",
    message_prefix: str = "",
    keyword: str = "feapder报警系统\n",
) -> None:
    """统一报警分发入口，按级别阈值过滤后分发到所有已配置渠道。

    级别阈值取自 setting.WARNING_LEVEL。

    Args:
        msg: 报警内容。
        level: 报警级别 INFO、WARNING、ERROR，优先级不低于 WARNING_LEVEL 时
            才会发送，无法识别的级别按 INFO。
        message_prefix: 报警前缀，用于频率去重和邮件标题等。
        keyword: 钉钉、企微、飞书、Qmsg 消息正文前的关键词。
    """
    # 兼容旧配置：WARNING_LEVEL = "DEBUG" 等无法识别的阈值按全量发送
    threshold = (setting.WARNING_LEVEL or "INFO").upper()
    msg_level = (level or "INFO").upper()
    if threshold not in _LEVEL_PRIORITY:
        threshold = "INFO"
    if msg_level not in _LEVEL_PRIORITY:
        msg_level = "INFO"
    if _LEVEL_PRIORITY[msg_level] < _LEVEL_PRIORITY[threshold]:
        return

    if setting.DINGDING_WARNING_URL:
        dingding_warning(keyword + msg, message_prefix=message_prefix)

    if setting.EMAIL_RECEIVER:
        title = message_prefix or msg
        if len(title) > 50:
            title = title[:50] + "..."
        email_warning(msg, message_prefix=message_prefix, title=title)

    if setting.WECHAT_WARNING_URL:
        wechat_warning(keyword + msg, message_prefix=message_prefix)

    if setting.FEISHU_WARNING_URL:
        feishu_warning(keyword + msg, message_prefix=message_prefix, level=msg_level)

    if setting.QMSG_WARNING_URL:
        qmsg_warning(keyword + msg, message_prefix=message_prefix)


###################


def make_item(cls: type[Any], data: dict[str, Any]) -> Any:  # noqa: ANN401 返回 cls 的实例
    """用 Item 类与原数据快速构建 Item 实例。

    Args:
        cls: Item 类。
        data: 字典格式的数据，逐个设置为实例属性。

    Returns:
        构建好的 Item 实例。
    """
    item = cls()
    for key, val in data.items():
        setattr(item, key, val)
    return item


###################


def aio_wrap(
    loop: asyncio.AbstractEventLoop | None = None, executor: Executor | None = None
) -> Callable[[Callable[..., Any]], Callable[..., Awaitable[Any]]]:
    """将同步函数包装为在线程池中执行的协程函数。

    Args:
        loop: 默认使用的事件循环，为 None 时使用当前事件循环。
        executor: 默认使用的执行器，为 None 时使用事件循环的默认执行器。

    Returns:
        装饰器。包装后的协程函数额外接受 loop 与 executor 关键字参数，
        用于覆盖默认值。
    """
    outer_loop = loop
    outer_executor = executor

    def wrap(fn: Callable[..., Any]) -> Callable[..., Awaitable[Any]]:
        @wraps(fn)
        async def run(
            *args: Any,
            loop: asyncio.AbstractEventLoop | None = None,
            executor: Executor | None = None,
            **kwargs: Any,
        ) -> Any:  # noqa: ANN401 透传被包装函数的返回值
            if loop is None:
                loop = asyncio.get_event_loop() if outer_loop is None else outer_loop
            if executor is None:
                executor = outer_executor
            pfunc = partial(fn, *args, **kwargs)
            return await loop.run_in_executor(executor, pfunc)

        return run

    return wrap


######### number ##########


def ensure_int(n: str | float | None) -> int:
    """将值转为 int，假值转为 0。

    Args:
        n: 数字或数字字符串。

    Returns:
        转换后的整数。

    Examples:
        >>> ensure_int(None)
        0
        >>> ensure_int(False)
        0
        >>> ensure_int(12)
        12
        >>> ensure_int("72")
        72
        >>> ensure_int('')
        0
        >>> ensure_int('1')
        1
    """
    if not n:
        return 0
    return int(n)


def ensure_float(n: str | float | None) -> float:
    """将值转为 float，假值转为 0.0。

    Args:
        n: 数字或数字字符串。

    Returns:
        转换后的浮点数。

    Examples:
        >>> ensure_float(None)
        0.0
        >>> ensure_float(False)
        0.0
        >>> ensure_float(12)
        12.0
        >>> ensure_float("72")
        72.0
    """
    if not n:
        return 0.0
    return float(n)


def import_cls(cls_info: str) -> Any:  # noqa: ANN401 动态导入的对象类型不定
    """按 ``模块路径.属性名`` 动态导入类或对象。

    Args:
        cls_info: 如 ``feapder.pipelines.mysql_pipeline.MysqlPipeline``。

    Returns:
        导入的类或对象。
    """
    module, class_name = cls_info.rsplit(".", 1)
    return importlib.import_module(module).__getattribute__(class_name)
