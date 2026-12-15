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
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, ClassVar, cast

import feapder.utils.tools as tools
from feapder import _scope
from feapder.buffer.delivery import Delivery, current_delivery
from feapder.buffer.item_buffer import ItemBuffer
from feapder.buffer.request_buffer import AirSpiderRequestBuffer, RequestBuffer
from feapder.core.base_parser import BaseParser
from feapder.db.memorydb import MemoryDB
from feapder.network.item import Item
from feapder.network.request import Request
from feapder.utils import metrics
from feapder.utils.log import log
from feapder.utils.records import parse_record

if TYPE_CHECKING:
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
                if not _scope.current().RESPONSE_CACHED_USED
                else request_temp.get_response_from_cached(save_cached=False)
            )
    else:
        response = (
            request.get_response()
            if not _scope.current().RESPONSE_CACHED_USED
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


@dataclass
class _DealState:
    """单个请求处理过程中的共享状态。

    解析结果分发到一半抛出异常时，已入库的 item 仍要求 request 跟随 item 删除，
    因此用可变对象在各处理步骤间传递，而不是依赖返回值。
    """

    delete_after_item: bool = False


class ParserControl(threading.Thread):
    """分布式爬虫的 parser 控制线程，从 Collector 取请求并下载、解析。"""

    # CPython Thread.__init__ 创建，类型存根未声明。clear 后线程可再次 start。
    _started: threading.Event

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

        self._runtime_settings = _scope.current()
        self._thread_stop = False

    @_scope.isolated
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
        lease = request.get("lease")
        request_redis = request["request_redis"]
        request = request["request_obj"]

        delete_after_item = False
        parser = self._find_parser(request.parser_name)
        if request_redis and isinstance(self._request_buffer, RequestBuffer):
            if parser is None:
                log.error("未找到解析器 %s，保留任务", request.parser_name)
                return
            with self._request_buffer.delivery(request_redis, lease).producing():
                self._process_request(parser, request, request_redis)
            self._spider_sleep()
            return
        if parser is not None:
            delete_after_item = self._process_request(parser, request, request_redis)

        # 删除正在做的request：有 item 入库时跟随 item 删除，保证数据先落库
        if request_redis:
            if delete_after_item:
                self._item_buffer.put_item(request_redis)
            else:
                self._request_buffer.put_del_request(request_redis)

        self._spider_sleep()

    def _process_request(
        self, parser: BaseParser, request: Request, request_redis: str | None
    ) -> bool:
        """下载、校验并解析请求，处理异常与重试。

        Args:
            parser: 请求所属 parser。
            request: 待处理的请求。
            request_redis: 请求在任务表中的原始字符串。

        Returns:
            是否有 item 入库，有则 request_redis 需跟随 item 删除。
        """
        state = _DealState()
        response = None
        handling_failure = False
        used_download_midware = False
        try:
            self._record_task_start(parser)
            if request.auto_request:
                used_download_midware = not tools.is_false_like(
                    request.download_midware
                )
                request_temp, response = fetch(request, parser)
                used_download_midware = request_temp is not None
                if response is None:
                    raise Exception(
                        "连接超时 url: %s" % (request.url or request_temp.url)
                    )

                # 早于 validate 记录，避免被 validate 拒绝的响应丢失
                self.record_response_metrics(response, parser.name)
                if tools.is_false_like(validate_response(request, parser, response)):
                    self.__class__.incr_task_status_count(failed=1)
                    e = self.abandon_invalid_request(request, response)
                    handling_failure = True
                    self._put_failed(
                        parser,
                        request,
                        response,
                        e,
                        request_redis,
                        used_download_midware=used_download_midware,
                        state=state,
                    )
                    return state.delete_after_item

            results = self._call_parser(parser, request, response)
            self._dispatch_results(parser, request, results, state)

        except Exception as e:
            if handling_failure:
                raise
            self._record_exception(parser, request, response, e)
            for exception_request in self._exception_requests(
                parser, request, response, e
            ):
                self._handle_exception_request(
                    parser,
                    exception_request,
                    response,
                    e,
                    request_redis,
                    used_download_midware=used_download_midware,
                    state=state,
                )
        else:
            self._record_success(parser, request, response)
        finally:
            self._release_response(request, response)

        return state.delete_after_item

    def _dispatch_results(
        self,
        parser: BaseParser,
        request: Request,
        results: Iterable[object] | None,
        state: _DealState,
    ) -> None:
        """把解析结果分发到 request 缓冲或 item 缓冲。

        回调函数跟随上一个结果：上一个是 item 时，等 item 入库后再执行。

        Raises:
            TypeError: 结果类型不是 Request、Item 或回调函数。
        """
        last_is_item = False
        for result in results or []:
            if isinstance(result, Request):
                last_is_item = False
                result.parser_name = result.parser_name or parser.name
                if result.request_sync:
                    self.deal_request({"request_obj": result, "request_redis": None})
                else:
                    self._request_buffer.put_request(result)

            elif isinstance(result, Item):
                last_is_item = True
                self._item_buffer.put_item(result)
                state.delete_after_item = True

            elif callable(result):
                if last_is_item:
                    self._item_buffer.put_item(result)
                    state.delete_after_item = True
                else:
                    self._request_buffer.put_request(result)

            elif result is not None:
                raise TypeError(
                    f"{parser.name}.{self._callback_name(request)} result expect "
                    f"Request、Item or callback, bug get type: {type(result)}"
                )

    def _handle_exception_request(
        self,
        parser: BaseParser,
        request: Request | Callable[[], object],
        response: Response | None,
        e: Exception,
        request_redis: str | None,
        *,
        used_download_midware: bool,
        state: _DealState,
    ) -> None:
        """处理 exception_request 返回的单个请求：超过重试次数则失败，否则重试。

        Raises:
            Exception: 返回值既不是 Request 也不是回调函数。
        """
        if callable(request):
            self._request_buffer.put_request(request)
            return

        if not isinstance(request, Request):
            raise Exception("exception_request 需 yield request") from e

        if request.retry_times + 1 > _scope.current().SPIDER_MAX_RETRY_TIMES or (
            request.is_abandoned
        ):
            self.__class__.incr_task_status_count(failed=1)
            self._put_failed(
                parser,
                request,
                response,
                e,
                request_redis,
                used_download_midware=used_download_midware,
                state=state,
            )
            return

        self._prepare_retry(request, "入库 等待重试")
        if used_download_midware:
            # 去掉download_midware 添加的属性 使用原来的requests
            original_request = (
                Request.from_dict(parse_record(request_redis))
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

    def _put_failed(
        self,
        parser: BaseParser,
        request: Request,
        response: Response | None,
        e: Exception,
        request_redis: str | None,
        *,
        used_download_midware: bool,
        state: _DealState,
    ) -> None:
        """调用 failed_request 并处理其返回值，默认把请求存入失败表。"""
        results = parser.failed_request(request, response, e) or [request]
        if self.put_failed_results(
            parser, request, results, request_redis, used_download_midware
        ):
            state.delete_after_item = True

    def _find_parser(self, parser_name: str | None) -> BaseParser | None:
        """返回名称匹配的第一个 parser，没有时返回 None。"""
        for parser in self._parsers:
            if parser.name == parser_name:
                return parser
        return None

    def _record_task_start(self, parser: BaseParser) -> None:
        """累计任务总数并记录需下载的文档。"""
        self.__class__.incr_task_status_count(total=1)
        self.record_download_status(ParserControl.DOWNLOAD_TOTAL, parser.name)

    @staticmethod
    def _callback_name(request: Request) -> str:
        """返回请求回调的名称，用于日志与报错，没有回调时为 parse。"""
        callback = request.callback
        if not callback:
            return "parse"
        if isinstance(callback, str):
            return callback
        return callback.__name__

    @staticmethod
    def _call_parser(
        parser: BaseParser, request: Request, response: Response | None
    ) -> Iterable[object] | None:
        """调用请求的回调函数，未指定时调用 parser.parse。

        Raises:
            Exception: 回调返回了不可迭代的真值。
        """
        if request.callback:
            callback_parser = (
                request.callback
                if callable(request.callback)
                else tools.get_method(parser, request.callback)
            )
            results = callback_parser(request, response)
        else:
            results = parser.parse(request, response)

        if not results:
            return None
        if not isinstance(results, Iterable):
            callback_name = request.callback or "parse"
            raise Exception(f"{parser.name}.{callback_name}返回值必须可迭代")
        return results

    def _record_exception(
        self,
        parser: BaseParser,
        request: Request,
        response: Response | None,
        e: Exception,
    ) -> None:
        """记录下载或解析异常的打点与日志，并把异常信息写到请求上。"""
        exception_type = str(type(e)).replace("<class '", "").replace("'>", "")
        if exception_type.startswith("requests"):
            self.record_download_status(ParserControl.DOWNLOAD_EXCEPTION, parser.name)
            if request.retry_times % _scope.current().PROXY_MAX_FAILED_TIMES == 0:
                request.del_proxy()
        else:
            self.record_download_status(ParserControl.PAESERS_EXCEPTION, parser.name)

        # 只有debug模式下打印， 超时的异常篇幅太多
        if _scope.current().LOG_LEVEL == "DEBUG":
            log.exception(e)

        log.error(
            """
                        -------------- %s.%s error -------------
                        error          %s
                        response       %s
                        deal request   %s
                        """,
            parser.name,
            self._callback_name(request),
            str(e),
            response,
            tools.dumps_json(request.to_dict, indent=28)
            if _scope.current().LOG_LEVEL == "DEBUG"
            else request,
        )

        request.error_msg = f"{exception_type}: {e}"
        request.response = str(response)
        if "Invalid URL" in str(e):
            request.is_abandoned = True

    @staticmethod
    def _exception_requests(
        parser: BaseParser,
        request: Request,
        response: Response | None,
        e: Exception,
    ) -> Iterable[Any]:
        """调用 exception_request，默认返回原请求。

        Raises:
            Exception: 返回值不可迭代。
        """
        requests = parser.exception_request(request, response, e) or [request]
        if not isinstance(requests, Iterable):
            raise Exception(f"{parser.name}.exception_request返回值必须可迭代") from e
        return requests

    @staticmethod
    def _prepare_retry(request: Request, tip: str) -> None:
        """累加重试次数、关闭去重并记录重试日志。"""
        request.retry_times += 1
        request.filter_repeat = False
        log.info(
            """
                                %s
                                url     %s
                                重试次数 %s
                                最大允许重试次数 %s""",
            tip,
            request.url,
            request.retry_times,
            _scope.current().SPIDER_MAX_RETRY_TIMES,
        )

    def _record_success(
        self, parser: BaseParser, request: Request, response: Response | None
    ) -> None:
        """记录下载成功，并按配置缓存响应。"""
        self.record_download_status(ParserControl.DOWNLOAD_SUCCESS, parser.name)
        self.__class__.incr_task_status_count(success=1)
        if response is not None and _scope.current().RESPONSE_CACHED_ENABLE:
            request.save_cached(
                response=response,
                expire_time=_scope.current().RESPONSE_CACHED_EXPIRE_TIME,
            )

    def _release_response(self, request: Request, response: Response | None) -> None:
        """归还渲染用的浏览器并关闭响应。"""
        try:
            browser = getattr(response, "browser", None)
            if browser is not None and request.render_downloader is not None:
                request.render_downloader.put_back(browser)
        except (OSError, RuntimeError, ValueError, AttributeError) as error:
            log.warning("归还浏览器失败 %s", type(error).__name__)
        finally:
            self.close_response(response)

    @staticmethod
    def _spider_sleep() -> None:
        """按 SPIDER_SLEEP_TIME 在请求之间休眠，支持固定秒数或随机区间。"""
        if not _scope.current().SPIDER_SLEEP_TIME:
            return
        if (
            isinstance(_scope.current().SPIDER_SLEEP_TIME, (tuple, list))
            and len(_scope.current().SPIDER_SLEEP_TIME) == 2
        ):
            sleep_time = random.randint(
                int(_scope.current().SPIDER_SLEEP_TIME[0]),
                int(_scope.current().SPIDER_SLEEP_TIME[1]),
            )
            time.sleep(sleep_time)
        else:
            time.sleep(_scope.current().SPIDER_SLEEP_TIME)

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
                if _scope.current().SAVE_FAILED_REQUEST:
                    if used_download_midware_enable:
                        # 去掉download_midware 添加的属性
                        original_request = (
                            Request.from_dict(parse_record(request_redis))
                            if request_redis
                            else result
                        )
                        original_request.error_msg = request.error_msg
                        original_request.response = request.response

                        self._request_buffer.put_failed_request(original_request)
                    else:
                        self._request_buffer.put_failed_request(result)

            elif callable(result):
                if has_item:
                    self._item_buffer.put_item(result)
                else:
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
                # 运行时已确认是旧版两参数回调，类型存根仍是三参数
                legacy_exception = cast(Callable[..., object], parser.exception_request)
                parser.exception_request = (  # ty: ignore[invalid-assignment] 适配只接收 request、response 的旧回调
                    lambda request, response, e, legacy=legacy_exception: legacy(
                        request, response
                    )
                )

            if len(inspect.getfullargspec(parser.failed_request).args) == 3:
                legacy_failed = cast(Callable[..., object], parser.failed_request)
                parser.failed_request = (  # ty: ignore[invalid-assignment] 适配只接收 request、response 的旧回调
                    lambda request, response, e, legacy=legacy_failed: legacy(
                        request, response
                    )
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

    @_scope.isolated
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
        *,
        original: Request | None = None,
    ) -> None:
        """处理 failed_request 的返回值。

        AirSpider 无失败队列，返回的 request 重新入队，item 与回调入库。

        Args:
            parser: 请求所属 parser。
            results: failed_request 的返回值。
            original: 当前已放弃或耗尽重试的请求，不再调度。

        Raises:
            Exception: results 不可迭代。
            TypeError: results 中有不支持的类型。
        """
        if not isinstance(results, Iterable):
            raise Exception(f"{parser.name}.failed_request返回值必须可迭代")

        for result in results:
            if isinstance(result, Request):
                if result is original:
                    continue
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
        parser = self._find_parser(request.parser_name)
        if parser is not None:
            if isinstance(self._item_buffer, ItemBuffer) and current_delivery() is None:
                with Delivery(Delivery.commit).producing():
                    self._process_air_request(parser, request)
            else:
                self._process_air_request(parser, request)
        self._spider_sleep()

    def _process_air_request(self, parser: BaseParser, request: Request) -> None:
        """下载、校验并解析请求，处理异常与重试。"""
        response = None
        try:
            self._record_task_start(parser)
            if request.auto_request:
                request_temp, response = fetch(request, parser)
                if request_temp:
                    request = request_temp

                # 早于 validate 记录，避免被 validate 拒绝的响应丢失
                self.record_response_metrics(response, parser.name)
                if tools.is_false_like(validate_response(request, parser, response)):
                    self.__class__.incr_task_status_count(failed=1)
                    e = self.abandon_invalid_request(request, response)
                    results = parser.failed_request(request, response, e) or []
                    self.dispatch_failed_results(parser, results, original=request)
                    return

            results = self._call_parser(parser, request, response)
            self._dispatch_air_results(parser, request, results)

        except Exception as e:
            self._record_exception(parser, request, response, e)
            for exception_request in self._exception_requests(
                parser, request, response, e
            ):
                self._handle_air_exception_request(
                    parser, exception_request, response, e
                )
        else:
            self._record_success(parser, request, response)
        finally:
            self._release_response(request, response)

    def _dispatch_air_results(
        self, parser: BaseParser, request: Request, results: Iterable[object] | None
    ) -> None:
        """把解析结果分发到 request 缓冲或 item 缓冲。

        Raises:
            TypeError: 结果类型不是 Request 或 Item。
        """
        for result in results or []:
            if isinstance(result, Request):
                result.parser_name = result.parser_name or parser.name
                if result.request_sync:
                    self.deal_request(result)
                else:
                    self._request_buffer.put_request(result)
            elif isinstance(result, Item):
                self._item_buffer.put_item(result)
            elif result is not None:
                raise TypeError(
                    f"{parser.name}.{self._callback_name(request)} result expect "
                    f"Request or Item, bug get type: {type(result)}"
                )

    def _handle_air_exception_request(
        self,
        parser: BaseParser,
        request: object,
        response: Response | None,
        e: Exception,
    ) -> None:
        """处理 exception_request 返回的单个请求：超过重试次数则丢弃，否则重试。

        Raises:
            Exception: 返回值不是 Request。
        """
        if not isinstance(request, Request):
            raise Exception("exception_request 需 yield request") from e

        if request.retry_times + 1 > _scope.current().SPIDER_MAX_RETRY_TIMES or (
            request.is_abandoned
        ):
            self.__class__.incr_task_status_count(failed=1)
            results = parser.failed_request(request, response, e) or []
            self.dispatch_failed_results(parser, results, original=request)
            log.info(
                """
                                任务超过最大重试次数，丢弃
                                url     %s
                                重试次数 %s
                                最大允许重试次数 %s""",
                request.url,
                request.retry_times,
                _scope.current().SPIDER_MAX_RETRY_TIMES,
            )
            return

        self._prepare_retry(request, "入库 等待重试")
        self._request_buffer.put_request(request)
