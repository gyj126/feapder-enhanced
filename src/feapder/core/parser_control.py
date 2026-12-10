"""parser 控制类：下载请求并调用 parser 解析。

Created on 2017-01-03 16:06
@author: Boris
@email: boris_liu@foxmail.com
"""

from __future__ import annotations

import inspect
import random
import threading
import time
from collections.abc import Callable, Iterable
from typing import TYPE_CHECKING, Any, ClassVar

import feapder.setting as setting
import feapder.utils.tools as tools
from feapder.buffer.item_buffer import ItemBuffer
from feapder.buffer.request_buffer import AirSpiderRequestBuffer
from feapder.core.base_parser import BaseParser
from feapder.db.memorydb import MemoryDB
from feapder.network.item import Item
from feapder.network.request import Request
from feapder.utils import metrics
from feapder.utils.log import log

if TYPE_CHECKING:
    from feapder.buffer.request_buffer import RequestBuffer
    from feapder.core.collector import Collector
    from feapder.network.response import Response


def fetch(request: Request, parser: BaseParser) -> tuple[Request | None, Response]:
    """执行下载中间件并获取响应。

    download_midware 有四种形态：callable、方法名字符串、两者的列表/元组、
    False（禁用）。中间件可返回 request，也可返回 (request, response) 二元组
    表示自己已完成下载。

    Args:
        request: 待下载请求。
        parser: 请求所属 parser，用于解析方法名形式的中间件及提供默认中间件。

    Returns:
        (request_used, response)。request_used 为中间件替换后的请求，中间件
        未介入时为 None，调用方据此判断响应是否由原始请求产生。

    Raises:
        Exception: 中间件返回的不是 Request。
    """
    request_temp = None
    response = None

    if request.download_midware:
        if isinstance(request.download_midware, (list, tuple)):
            request_temp = request
            for download_midware in request.download_midware:
                download_midware = (
                    download_midware
                    if callable(download_midware)
                    else tools.get_method(parser, download_midware)
                )
                request_temp = download_midware(request_temp)
        else:
            download_midware = (
                request.download_midware
                if callable(request.download_midware)
                else tools.get_method(parser, request.download_midware)
            )
            request_temp = download_midware(request)
    elif not tools.is_false_like(request.download_midware):
        request_temp = parser.download_midware(request)

    if request_temp:
        if isinstance(request_temp, (tuple, list)) and len(request_temp) == 2:
            request_temp, response = request_temp

        if not isinstance(request_temp, Request):
            raise Exception(
                "download_midware need return a request, but received type: "
                f"{type(request_temp)}"
            )
        if response is None:
            response = (
                request_temp.get_response()
                if not setting.RESPONSE_CACHED_USED
                else request_temp.get_response_from_cached(save_cached=False)
            )
    else:
        response = (
            request.get_response()
            if not setting.RESPONSE_CACHED_USED
            else request.get_response_from_cached(save_cached=False)
        )

    return request_temp, response  # ty: ignore[invalid-explicit-return]  Request 未定义 __bool__/__len__，此处的假值只能是 None


def validate_response(
    request: Request, parser: BaseParser, response: Response
) -> object:
    """校验响应，request.validate 优先于 parser.validate。

    Args:
        request: 请求。
        parser: 请求所属 parser。
        response: 响应。

    Returns:
        validate 的返回值，False 表示丢弃该请求。
    """
    if request.validate:
        validator = (
            request.validate
            if callable(request.validate)
            else tools.get_method(parser, request.validate)
        )
        return validator(request, response)
    return parser.validate(request, response)


class ParserControl(threading.Thread):
    """分布式爬虫的 parser 控制线程，从 Collector 取请求并下载、解析。"""

    DOWNLOAD_EXCEPTION = "download_exception"
    DOWNLOAD_SUCCESS = "download_success"
    DOWNLOAD_TOTAL = "download_total"
    PAESERS_EXCEPTION = "parser_exception"

    is_show_tip = False

    # 实时统计请求成功数及失败数，用于计算请求成功率报警
    _success_task_count = 0
    _failed_task_count = 0
    _total_task_count = 0
    # 多个 parser 线程并发累加，+= 非原子操作
    _task_count_lock = threading.Lock()

    # 同一 parser 会注册到多个 ParserControl 线程，跨实例共享以保证旧版回调只适配一次
    _hook_parsers: ClassVar[set[BaseParser]] = set()

    def __init__(
        self,
        collector: Collector,
        redis_key: str,
        request_buffer: RequestBuffer,
        item_buffer: ItemBuffer,
    ) -> None:
        """初始化。

        Args:
            collector: 请求收集器。
            redis_key: 爬虫的 redis key。
            request_buffer: request 缓冲。
            item_buffer: item 缓冲。
        """
        super().__init__()
        self._parsers = []
        self._collector = collector
        self._redis_key = redis_key
        self._request_buffer = request_buffer
        self._item_buffer = item_buffer

        self._thread_stop = False

    def run(self) -> None:
        """循环处理 Collector 中的请求，直到调用 stop。"""
        self._thread_stop = False
        while not self._thread_stop:
            try:
                request = self._collector.get_request()
                if not request:
                    if not self.is_show_tip:
                        log.debug("等待任务...")
                        self.is_show_tip = True
                    continue

                self.is_show_tip = False
                self.deal_request(request)

            except Exception as e:
                log.exception(e)

    def is_not_task(self) -> bool:
        """返回当前是否处于无任务状态。"""
        return self.is_show_tip

    @classmethod
    def get_task_status_count(cls) -> tuple[int, int, int]:
        """返回累计的任务统计。

        Returns:
            (失败数, 成功数, 总数)。
        """
        with cls._task_count_lock:
            return (
                cls._failed_task_count,
                cls._success_task_count,
                cls._total_task_count,
            )

    @classmethod
    def incr_task_status_count(
        cls, failed: int = 0, success: int = 0, total: int = 0
    ) -> None:
        """线程安全地累加任务统计。

        Args:
            failed: 失败数增量。
            success: 成功数增量。
            total: 总数增量。
        """
        with cls._task_count_lock:
            cls._failed_task_count += failed
            cls._success_task_count += success
            cls._total_task_count += total

    def deal_request(self, request: Any) -> None:  # noqa: ANN401 实际为 RequestDict，函数内被重新绑定为 Request，声明为 RequestDict 会被 ty 拒绝
        """下载并解析一个请求，按结果类型分发到各缓冲。

        Args:
            request: Collector 取出的请求及其在任务表中的原始字符串。
        """
        response = None
        request_redis = request["request_redis"]
        request = request["request_obj"]

        del_request_redis_after_item_to_db = False
        del_request_redis_after_request_to_db = False

        for parser in self._parsers:
            if parser.name == request.parser_name:
                used_download_midware_enable = False
                try:
                    self.__class__.incr_task_status_count(total=1)
                    # 记录需下载的文档
                    self.record_download_status(
                        ParserControl.DOWNLOAD_TOTAL, parser.name
                    )

                    # 解析request
                    if request.auto_request:
                        request_temp, response = fetch(request, parser)
                        used_download_midware_enable = request_temp is not None

                        if response is None:
                            raise Exception(
                                "连接超时 url: %s" % (request.url or request_temp.url)
                            )

                        # 早于 validate 记录，避免被 validate 拒绝的响应丢失
                        self.record_response_metrics(response, parser.name)

                        # 校验
                        if tools.is_false_like(
                            validate_response(request, parser, response)
                        ):
                            self.__class__.incr_task_status_count(failed=1)
                            e = self.abandon_invalid_request(request, response)
                            results = parser.failed_request(request, response, e) or [
                                request
                            ]
                            if self.put_failed_results(
                                parser,
                                request,
                                results,
                                request_redis,
                                used_download_midware_enable,
                            ):
                                del_request_redis_after_item_to_db = True
                            del_request_redis_after_request_to_db = True
                            break

                    else:
                        response = None

                    if request.callback:  # 如果有parser的回调函数，则用回调处理
                        callback_parser = (
                            request.callback
                            if callable(request.callback)
                            else tools.get_method(parser, request.callback)
                        )
                        results = callback_parser(request, response)
                    else:  # 否则默认用parser处理
                        results = parser.parse(request, response)

                    if results and not isinstance(results, Iterable):
                        callback_name = request.callback or "parse"
                        raise Exception(
                            f"{parser.name}.{callback_name}返回值必须可迭代"
                        )

                    # 标识上一个result是什么
                    result_type = 0  # 0\1\2 (初始值\request\item)
                    # 此处判断是request 还是 item
                    for result in results or []:
                        if isinstance(result, Request):
                            result_type = 1
                            # 给request的 parser_name 赋值
                            result.parser_name = result.parser_name or parser.name

                            # 判断是同步的callback还是异步的
                            if result.request_sync:  # 同步
                                request_dict = {
                                    "request_obj": result,
                                    "request_redis": None,
                                }
                                self.deal_request(request_dict)
                            else:  # 异步
                                # 将next_request 入库
                                self._request_buffer.put_request(result)
                                del_request_redis_after_request_to_db = True

                        elif isinstance(result, Item):
                            result_type = 2
                            # 将item入库
                            self._item_buffer.put_item(result)
                            # 需删除正在做的request
                            del_request_redis_after_item_to_db = True

                        elif callable(result):  # result为可执行的无参函数
                            if (
                                result_type == 2
                            ):  # item 的 callback，buffer里的item均入库后再执行
                                self._item_buffer.put_item(result)
                                del_request_redis_after_item_to_db = True

                            # result_type == 1: # request 的 callback，
                            # buffer里的request均入库后再执行。
                            # 可能有的parser直接返回callback
                            else:
                                self._request_buffer.put_request(result)
                                del_request_redis_after_request_to_db = True

                        elif result is not None:
                            function_name = "{}.{}".format(
                                parser.name,
                                (
                                    (
                                        request.callback
                                        and callable(request.callback)
                                        and request.callback.__name__
                                    )
                                    or request.callback
                                )
                                or "parse",
                            )
                            raise TypeError(
                                f"{function_name} result expect Request、Item or "
                                f"callback, bug get type: {type(result)}"
                            )

                except Exception as e:
                    exception_type = (
                        str(type(e)).replace("<class '", "").replace("'>", "")
                    )
                    if exception_type.startswith("requests"):
                        # 记录下载失败的文档
                        self.record_download_status(
                            ParserControl.DOWNLOAD_EXCEPTION, parser.name
                        )
                        if request.retry_times % setting.PROXY_MAX_FAILED_TIMES == 0:
                            request.del_proxy()

                    else:
                        # 记录解析程序异常
                        self.record_download_status(
                            ParserControl.PAESERS_EXCEPTION, parser.name
                        )

                    if (
                        setting.LOG_LEVEL == "DEBUG"
                    ):  # 只有debug模式下打印， 超时的异常篇幅太多
                        log.exception(e)

                    log.error(
                        """
                        -------------- %s.%s error -------------
                        error          %s
                        response       %s
                        deal request   %s
                        """,
                        parser.name,
                        (
                            (
                                request.callback
                                and callable(request.callback)
                                and request.callback.__name__
                            )
                            or request.callback
                        )
                        or "parse",
                        str(e),
                        response,
                        tools.dumps_json(request.to_dict, indent=28)
                        if setting.LOG_LEVEL == "DEBUG"
                        else request,
                    )

                    request.error_msg = f"{exception_type}: {e}"
                    request.response = str(response)

                    if "Invalid URL" in str(e):
                        request.is_abandoned = True

                    requests = parser.exception_request(request, response, e) or [
                        request
                    ]
                    if not isinstance(requests, Iterable):
                        raise Exception(
                            f"{parser.name}.exception_request返回值必须可迭代"
                        ) from e
                    for request in requests:
                        if callable(request):
                            self._request_buffer.put_request(request)
                            continue

                        if not isinstance(request, Request):
                            raise Exception("exception_request 需 yield request") from e

                        if (
                            request.retry_times + 1 > setting.SPIDER_MAX_RETRY_TIMES
                            or request.is_abandoned
                        ):
                            self.__class__.incr_task_status_count(
                                failed=1
                            )  # 记录失败任务数

                            # 处理failed_request的返回值 request 或 func
                            results = parser.failed_request(request, response, e) or [
                                request
                            ]
                            if self.put_failed_results(
                                parser,
                                request,
                                results,
                                request_redis,
                                used_download_midware_enable,
                            ):
                                del_request_redis_after_item_to_db = True
                            del_request_redis_after_request_to_db = True

                        else:
                            # 将 requests 重新入库 爬取
                            request.retry_times += 1
                            request.filter_repeat = False
                            log.info(
                                """
                                入库 等待重试
                                url     %s
                                重试次数 %s
                                最大允许重试次数 %s""",
                                request.url,
                                request.retry_times,
                                setting.SPIDER_MAX_RETRY_TIMES,
                            )
                            if used_download_midware_enable:
                                # 去掉download_midware 添加的属性 使用原来的requests
                                original_request = (
                                    Request.from_dict(eval(request_redis))
                                    if request_redis
                                    else request
                                )
                                if hasattr(request, "error_msg"):
                                    original_request.error_msg = request.error_msg
                                if hasattr(request, "response"):
                                    original_request.response = request.response
                                original_request.retry_times = request.retry_times
                                original_request.filter_repeat = request.filter_repeat

                                self._request_buffer.put_request(original_request)
                            else:
                                self._request_buffer.put_request(request)
                            del_request_redis_after_request_to_db = True

                else:
                    # 记录下载成功的文档
                    self.record_download_status(
                        ParserControl.DOWNLOAD_SUCCESS, parser.name
                    )
                    # 记录成功任务数
                    self.__class__.incr_task_status_count(success=1)

                    # 缓存下载成功的文档
                    if setting.RESPONSE_CACHED_ENABLE:
                        request.save_cached(
                            response=response,
                            expire_time=setting.RESPONSE_CACHED_EXPIRE_TIME,
                        )

                finally:
                    # 释放浏览器
                    if response and getattr(response, "browser", None):
                        request.render_downloader.put_back(response.browser)

                    self.close_response(response)

                break

        # 删除正在做的request 跟随item优先
        if request_redis:
            if del_request_redis_after_item_to_db:
                self._item_buffer.put_item(request_redis)

            elif del_request_redis_after_request_to_db:
                self._request_buffer.put_del_request(request_redis)

            else:
                self._request_buffer.put_del_request(request_redis)

        if setting.SPIDER_SLEEP_TIME:
            if (
                isinstance(setting.SPIDER_SLEEP_TIME, (tuple, list))
                and len(setting.SPIDER_SLEEP_TIME) == 2
            ):
                sleep_time = random.randint(
                    int(setting.SPIDER_SLEEP_TIME[0]), int(setting.SPIDER_SLEEP_TIME[1])
                )
                time.sleep(sleep_time)
            else:
                time.sleep(setting.SPIDER_SLEEP_TIME)

    def record_download_status(self, status: str, spider: str) -> None:
        """记录 html 等文档的下载状态打点。

        Args:
            status: 下载状态，如 ParserControl.DOWNLOAD_SUCCESS。
            spider: parser 名称。
        """
        metrics.emit_counter(f"{spider}:{status}", 1, classify="document")

    def record_response_metrics(self, response: Response | None, spider: str) -> None:
        """记录响应状态码分布与请求耗时，监控异常不影响抓取主流程。

        Args:
            response: 响应，为 None 时不记录。
            spider: parser 名称。
        """
        if response is None:
            return
        try:
            status_code = getattr(response, "status_code", None)
            if status_code is not None:
                metrics.emit_counter(str(status_code), 1, classify="http_status")
            # 自定义下载器返回的响应可能没有 elapsed，或 elapsed 为秒数
            elapsed = getattr(response, "elapsed", None)
            if elapsed is not None:
                duration = (
                    elapsed.total_seconds()
                    if hasattr(elapsed, "total_seconds")
                    else float(elapsed)
                )
                metrics.emit_timer(spider, duration, classify="latency")
        except Exception as e:
            log.warning("记录响应监控失败: %s", e)

    @staticmethod
    def abandon_invalid_request(request: Request, response: Response) -> Exception:
        """Validate 返回 False 时丢弃请求。

        Args:
            request: 被丢弃的请求。
            response: 未通过校验的响应。

        Returns:
            传给 failed_request 的异常。
        """
        request.is_abandoned = True
        request.error_msg = "validate返回False, 请求被丢弃"
        request.response = str(response)
        return Exception(f"validate返回False, 请求被丢弃 url: {request.url}")

    @staticmethod
    def close_response(response: Response | None) -> None:
        """关闭响应，释放连接，关闭失败时只记录日志。

        Args:
            response: 响应，为 None 时忽略。
        """
        # stream=True 时未读完的 body 会一直占用连接池
        if response is not None and hasattr(response, "close"):
            try:
                response.close()
            except Exception as e:
                log.warning("关闭响应失败: %s", e)

    def put_failed_results(
        self,
        parser: BaseParser,
        request: Request,
        results: Iterable[Request | Item | Callable[[], object] | None],
        request_redis: str | None,
        used_download_midware_enable: bool,
    ) -> bool:
        """处理 failed_request 的返回值。

        Args:
            parser: 请求所属 parser。
            request: 失败的请求。
            results: failed_request 的返回值。
            request_redis: 请求在任务表中的原始字符串。
            used_download_midware_enable: 是否经过了下载中间件，是则存入失败表
                的是任务表中的原始请求。

        Returns:
            是否有 item 入库，有则 request_redis 需跟随 item 删除。

        Raises:
            Exception: results 不可迭代。
        """
        if not isinstance(results, Iterable):
            raise Exception(f"{parser.name}.failed_request返回值必须可迭代")

        has_item = False
        for result in results:
            if isinstance(result, Request):
                if setting.SAVE_FAILED_REQUEST:
                    if used_download_midware_enable:
                        # 去掉download_midware 添加的属性
                        original_request = (
                            Request.from_dict(eval(request_redis))
                            if request_redis
                            else result
                        )
                        original_request.error_msg = request.error_msg
                        original_request.response = request.response

                        self._request_buffer.put_failed_request(original_request)
                    else:
                        self._request_buffer.put_failed_request(result)

            elif callable(result):
                self._request_buffer.put_request(result)

            elif isinstance(result, Item):
                self._item_buffer.put_item(result)
                has_item = True

        return has_item

    def stop(self) -> None:
        """停止处理循环。"""
        self._thread_stop = True
        self._started.clear()

    def add_parser(self, parser: BaseParser) -> None:
        """注册 parser，并兼容只接收 (request, response) 的旧版异常回调。

        Args:
            parser: parser 实例。
        """
        # 动态增加parser.exception_request和parser.failed_request的参数, 兼容旧版本
        if parser not in self.__class__._hook_parsers:
            self.__class__._hook_parsers.add(parser)
            if len(inspect.getfullargspec(parser.exception_request).args) == 3:
                _exception_request = parser.exception_request
                parser.exception_request = lambda request, response, e: (
                    _exception_request(request, response)
                )

            if len(inspect.getfullargspec(parser.failed_request).args) == 3:
                _failed_request = parser.failed_request
                parser.failed_request = lambda request, response, e: _failed_request(
                    request, response
                )

        self._parsers.append(parser)


class AirSpiderParserControl(ParserControl):
    """AirSpider 的 parser 控制线程，从内存队列取请求，无失败表。"""

    is_show_tip = False

    # 实时统计请求成功数及失败数，用于计算请求成功率报警
    _success_task_count = 0
    _failed_task_count = 0
    _total_task_count = 0

    def __init__(
        self,
        *,
        memory_db: MemoryDB,
        request_buffer: AirSpiderRequestBuffer,
        item_buffer: ItemBuffer,
    ) -> None:
        """初始化。

        Args:
            memory_db: 内存任务队列。
            request_buffer: request 缓冲。
            item_buffer: item 缓冲。
        """
        super(ParserControl, self).__init__()
        self._parsers = []
        self._memory_db = memory_db
        self._thread_stop = False
        self._request_buffer = request_buffer
        self._item_buffer = item_buffer

    def run(self) -> None:
        """循环处理内存队列中的请求，直到调用 stop。"""
        while not self._thread_stop:
            try:
                request = self._memory_db.get()
                if not request:
                    if not self.is_show_tip:
                        log.debug("等待任务...")
                        self.is_show_tip = True
                    continue

                self.is_show_tip = False
                self.deal_request(request)

            except Exception as e:
                log.exception(e)

    def dispatch_failed_results(
        self,
        parser: BaseParser,
        results: Iterable[Request | Item | Callable[[], object] | None],
    ) -> None:
        """处理 failed_request 的返回值。

        AirSpider 无失败队列，返回的 request 重新入队，item 与回调入库。

        Args:
            parser: 请求所属 parser。
            results: failed_request 的返回值。

        Raises:
            Exception: results 不可迭代。
            TypeError: results 中有不支持的类型。
        """
        if not isinstance(results, Iterable):
            raise Exception(f"{parser.name}.failed_request返回值必须可迭代")

        for result in results:
            if isinstance(result, Request):
                result.parser_name = result.parser_name or parser.name
                if result.request_sync:
                    self.deal_request(result)
                else:
                    self._request_buffer.put_request(result)
            elif callable(result) or isinstance(result, Item):
                self._item_buffer.put_item(result)
            elif result is not None:
                raise TypeError(
                    f"{parser.name}.failed_request 只能返回 Request、Item 或 "
                    f"callback，实际返回: {type(result)}"
                )

    def deal_request(self, request: Request) -> None:
        """下载并解析一个请求，按结果类型分发到各缓冲。

        Args:
            request: 待处理的请求。
        """
        response = None

        for parser in self._parsers:
            if parser.name == request.parser_name:
                try:
                    self.__class__.incr_task_status_count(total=1)
                    # 记录需下载的文档
                    self.record_download_status(
                        ParserControl.DOWNLOAD_TOTAL, parser.name
                    )

                    # 解析request
                    if request.auto_request:
                        request_temp, response = fetch(request, parser)
                        if request_temp:
                            request = request_temp

                        # 早于 validate 记录，避免被 validate 拒绝的响应丢失
                        self.record_response_metrics(response, parser.name)

                        # 校验
                        if tools.is_false_like(
                            validate_response(request, parser, response)
                        ):
                            self.__class__.incr_task_status_count(failed=1)
                            e = self.abandon_invalid_request(request, response)
                            results = parser.failed_request(request, response, e) or []
                            self.dispatch_failed_results(parser, results)
                            break

                    else:
                        response = None

                    if request.callback:  # 如果有parser的回调函数，则用回调处理
                        callback_parser = (
                            request.callback
                            if callable(request.callback)
                            else tools.get_method(parser, request.callback)
                        )
                        results = callback_parser(request, response)
                    else:  # 否则默认用parser处理
                        results = parser.parse(request, response)

                    if results and not isinstance(results, Iterable):
                        callback_name = request.callback or "parse"
                        raise Exception(
                            f"{parser.name}.{callback_name}返回值必须可迭代"
                        )

                    # 此处判断是request 还是 item
                    for result in results or []:  # ty: ignore[not-iterable]  results 为真且不可迭代时上方已抛异常
                        if isinstance(result, Request):
                            # 给request的 parser_name 赋值
                            result.parser_name = result.parser_name or parser.name

                            # 判断是同步的callback还是异步的
                            if result.request_sync:  # 同步
                                self.deal_request(result)
                            else:  # 异步
                                # 将next_request 入库
                                self._request_buffer.put_request(result)

                        elif isinstance(result, Item):
                            self._item_buffer.put_item(result)
                        elif result is not None:
                            function_name = "{}.{}".format(
                                parser.name,
                                (
                                    (
                                        request.callback
                                        and callable(request.callback)
                                        and request.callback.__name__  # ty: ignore[missing-union-attribute]  str 不可调用，callable() 已排除 str
                                    )
                                    or request.callback
                                )
                                or "parse",
                            )
                            raise TypeError(
                                f"{function_name} result expect Request or Item, "
                                f"bug get type: {type(result)}"
                            )

                except Exception as e:
                    exception_type = (
                        str(type(e)).replace("<class '", "").replace("'>", "")
                    )
                    if exception_type.startswith("requests"):
                        # 记录下载失败的文档
                        self.record_download_status(
                            ParserControl.DOWNLOAD_EXCEPTION, parser.name
                        )
                        if request.retry_times % setting.PROXY_MAX_FAILED_TIMES == 0:
                            request.del_proxy()

                    else:
                        # 记录解析程序异常
                        self.record_download_status(
                            ParserControl.PAESERS_EXCEPTION, parser.name
                        )

                    if (
                        setting.LOG_LEVEL == "DEBUG"
                    ):  # 只有debug模式下打印， 超时的异常篇幅太多
                        log.exception(e)

                    log.error(
                        """
                            -------------- %s.%s error -------------
                            error          %s
                            response       %s
                            deal request   %s
                            """,
                        parser.name,
                        (
                            (
                                request.callback
                                and callable(request.callback)
                                and request.callback.__name__  # ty: ignore[missing-union-attribute]  str 不可调用，callable() 已排除 str
                            )
                            or request.callback
                        )
                        or "parse",
                        str(e),
                        response,
                        tools.dumps_json(request.to_dict, indent=28)
                        if setting.LOG_LEVEL == "DEBUG"
                        else request,
                    )

                    request.error_msg = f"{exception_type}: {e}"
                    request.response = str(response)

                    if "Invalid URL" in str(e):
                        request.is_abandoned = True

                    requests = parser.exception_request(request, response, e) or [
                        request
                    ]
                    if not isinstance(requests, Iterable):
                        raise Exception(
                            f"{parser.name}.exception_request返回值必须可迭代"
                        ) from e
                    for request in requests:
                        if not isinstance(request, Request):
                            raise Exception("exception_request 需 yield request") from e

                        if (
                            request.retry_times + 1 > setting.SPIDER_MAX_RETRY_TIMES
                            or request.is_abandoned
                        ):
                            self.__class__.incr_task_status_count(
                                failed=1
                            )  # 记录失败任务数

                            # 处理failed_request的返回值 request、item 或 func
                            results = parser.failed_request(request, response, e) or []
                            self.dispatch_failed_results(parser, results)

                            log.info(
                                """
                                任务超过最大重试次数，丢弃
                                url     %s
                                重试次数 %s
                                最大允许重试次数 %s""",
                                request.url,
                                request.retry_times,
                                setting.SPIDER_MAX_RETRY_TIMES,
                            )

                        else:
                            # 将 requests 重新入库 爬取
                            request.retry_times += 1
                            request.filter_repeat = False
                            log.info(
                                """
                                    入库 等待重试
                                    url     %s
                                    重试次数 %s
                                    最大允许重试次数 %s""",
                                request.url,
                                request.retry_times,
                                setting.SPIDER_MAX_RETRY_TIMES,
                            )
                            self._request_buffer.put_request(request)

                else:
                    # 记录下载成功的文档
                    self.record_download_status(
                        ParserControl.DOWNLOAD_SUCCESS, parser.name
                    )
                    # 记录成功任务数
                    self.__class__.incr_task_status_count(success=1)

                    # 缓存下载成功的文档
                    if setting.RESPONSE_CACHED_ENABLE:
                        request.save_cached(
                            response=response,
                            expire_time=setting.RESPONSE_CACHED_EXPIRE_TIME,
                        )

                finally:
                    # 释放浏览器
                    if response and getattr(response, "browser", None):
                        request.render_downloader.put_back(response.browser)  # ty: ignore[missing-union-attribute, invalid-argument-type]  response.browser 非空说明经过渲染下载，render_downloader 已初始化

                    self.close_response(response)

                break

        if setting.SPIDER_SLEEP_TIME:
            if (
                isinstance(setting.SPIDER_SLEEP_TIME, (tuple, list))
                and len(setting.SPIDER_SLEEP_TIME) == 2
            ):
                sleep_time = random.randint(
                    int(setting.SPIDER_SLEEP_TIME[0]), int(setting.SPIDER_SLEEP_TIME[1])
                )
                time.sleep(sleep_time)
            else:
                time.sleep(setting.SPIDER_SLEEP_TIME)
