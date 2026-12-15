"""基于 redis 的分布式爬虫及其调试模式。

Created on 2020/4/22 12:05 AM
@author: Boris
@email: boris_liu@foxmail.com
"""

from __future__ import annotations

import time
import warnings
from collections.abc import Callable, Iterable, Iterator
from typing import TYPE_CHECKING, Any, ClassVar, cast

import feapder.utils.tools as tools
from feapder import _scope
from feapder.core.base_parser import BaseParser
from feapder.core.scheduler import Scheduler
from feapder.db.redisdb import RedisDB
from feapder.network.item import Item
from feapder.network.request import Request
from feapder.utils.log import log

if TYPE_CHECKING:
    from feapder.network.response import Response

CONSOLE_PIPELINE_PATH = "feapder.pipelines.console_pipeline.ConsolePipeline"


# threading 中有 name 函数，必须先继承 BaseParser，
# 否则其内部的 name 会被 Scheduler 的基类 threading.Thread 的 name 覆盖
class Spider(BaseParser, Scheduler):  # ty: ignore[incompatible-property-override] BaseParser.name 是公开的 parser 名，有意覆盖 Thread.name
    """分布式爬虫，parser 与调度器合一，简化爬虫搭建。"""

    def __init__(
        self,
        redis_key: str | None = None,
        min_task_count: int = 1,
        check_task_interval: float = 5,
        thread_count: int | None = None,
        begin_callback: Callable[[], object] | None = None,
        end_callback: Callable[[], object] | None = None,
        delete_keys: bool | str | list[str] | tuple[str, ...] = (),
        keep_alive: bool | None = None,
        auto_start_requests: bool | None = None,
        batch_interval: float = 0,
        wait_lock: bool = True,
        **kwargs: Any,
    ) -> None:
        """初始化爬虫。

        Args:
            redis_key: 任务等数据存放在 redis 中的 key 前缀。
            min_task_count: 任务队列中最少任务数，少于这个数量才会添加任务，
                默认 1。start_monitor_task 模式下生效。
            check_task_interval: 检查是否还有任务的时间间隔，默认 5 秒。
            thread_count: 线程数，默认为配置文件中的线程数。
            begin_callback: 爬虫开始回调函数。
            end_callback: 爬虫结束回调函数。
            delete_keys: 爬虫启动时删除的 key，类型为元组 / bool / 字符串，支持
                正则；常用于清空任务队列，否则重启时会断点续爬。
            keep_alive: 爬虫是否常驻。
            auto_start_requests: 爬虫是否自动添加任务。
            batch_interval: 抓取时间间隔，单位为天，默认为 0。多次启动时，只有
                当前时间与第一次抓取结束的时间间隔大于指定的时间间隔时，爬虫才启动。
            wait_lock: 下发任务时是否等待锁。若不等待锁，可能会存在多进程同时
                下发一样的任务，因此分布式环境下请设置为 True。
            **kwargs: 透传给 Scheduler 的其他参数。
        """
        super().__init__(
            redis_key=redis_key,
            thread_count=thread_count,
            begin_callback=begin_callback,
            end_callback=end_callback,
            delete_keys=delete_keys,
            keep_alive=keep_alive,
            auto_start_requests=auto_start_requests,
            batch_interval=batch_interval,
            wait_lock=wait_lock,
            **kwargs,
        )

        self._min_task_count = min_task_count
        self._check_task_interval = check_task_interval

        self._is_distributed_task = False
        self._is_show_not_task = False

    def start_monitor_task(self, *args: Any, **kws: Any) -> None:
        """只下发任务不抓取，任务队列中的任务少于 min_task_count 时才下发。

        常驻模式下每隔 check_task_interval 秒检查一次。

        Args:
            *args: 透传给 start_requests 的位置参数。
            **kws: 透传给 start_requests 的关键字参数。
        """
        if not self.is_reach_next_spider_time():
            return

        self._auto_start_requests = False
        redisdb = RedisDB()

        if not self._parsers:  # 不是add_parser 模式
            self._parsers.append(self)

        while True:
            try:
                # 检查redis中是否有任务
                tab_requests = _scope.current().TAB_REQUESTS.format(
                    redis_key=self._redis_key
                )
                todo_task_count = redisdb.zget_count(tab_requests)

                if todo_task_count < self._min_task_count:  # 添加任务
                    # make start requests
                    self.distribute_task(*args, **kws)

                else:
                    log.info(
                        "redis 中尚有%s条积压任务，暂时不派发新任务", todo_task_count
                    )

            except Exception as e:
                log.exception(e)

            if not self._keep_alive:
                break

            time.sleep(self._check_task_interval)

    def distribute_task(self, *args: Any, **kws: Any) -> None:
        """分发任务，并将 start_requests 返回的 request 入库。

        Args:
            *args: 透传给 start_requests 的位置参数。
            **kws: 透传给 start_requests 的关键字参数。

        Raises:
            Exception: start_requests 返回值不可迭代。
            TypeError: start_requests 产出了不支持的类型。
        """
        self._is_distributed_task = False

        for parser in self._parsers:
            requests = parser.start_requests(*args, **kws)
            if requests and not isinstance(requests, Iterable):
                raise Exception(f"{parser.name}.start_requests返回值必须可迭代")

            result_type = 1
            for request in requests or []:
                if isinstance(request, Request):
                    request.parser_name = request.parser_name or parser.name
                    self._request_buffer.put_request(request)

                    self._is_distributed_task = True
                    result_type = 1

                elif isinstance(request, Item):
                    self._item_buffer.put_item(request)
                    result_type = 2

                elif callable(request):  # callbale的request可能是更新数据库操作的函数
                    if result_type == 1:
                        self._request_buffer.put_request(request)
                    else:
                        self._item_buffer.put_item(request)
                else:
                    raise TypeError(
                        "start_requests yield result type error, expect Request、"
                        f"Item、callback func, bug get type: {type(request)}"
                    )

            self._request_buffer.flush()
            self._item_buffer.flush()

        if self._is_distributed_task:  # 有任务时才提示启动爬虫
            # begin
            self.spider_begin()

            # 重置已经提示无任务状态为False
            self._is_show_not_task = False

        elif not self._is_show_not_task:  # 无任务，且没推送过无任务信息
            # 发送无任务消息
            msg = f"《{self._spider_name}》start_requests无任务添加"
            log.info(msg)

            # self.send_msg(msg)

            self._is_show_not_task = True

    def run(self) -> None:
        """启动爬虫并每秒检查一次状态，任务做完且非常驻时停止。"""
        if not self.is_reach_next_spider_time():
            return

        if not self._parsers:  # 不是add_parser 模式
            self._parsers.append(self)

        self._start()

        while True:
            try:
                if self._stop_spider or self.all_thread_is_done():
                    if not self._is_notify_end:
                        self.spider_end()  # 跑完一轮
                        self._is_notify_end = True

                    if not self._keep_alive:
                        self._stop_all_thread()
                        break

                else:
                    self._is_notify_end = False

                self.check_task_status()
            except Exception as e:
                log.exception(e)

            tools.delay_time(1)  # 1秒钟检查一次爬虫状态

    @classmethod
    def to_DebugSpider(cls, *args: Any, **kwargs: Any) -> DebugSpider:
        """创建继承自当前爬虫类的 DebugSpider 实例。

        Args:
            *args: 透传给 DebugSpider 的位置参数。
            **kwargs: 透传给 DebugSpider 的关键字参数，需包含 redis_key。

        Returns:
            DebugSpider 实例。
        """
        # DebugSpider 继承 cls
        DebugSpider.__bases__ = (cls,)
        DebugSpider.__name__ = cls.__name__
        return DebugSpider(*args, **kwargs)


class DebugSpider(Spider):
    """调试爬虫，只抓取指定的单个请求，默认不入库。"""

    __debug_custom_setting__: ClassVar[dict[str, Any]] = {
        "COLLECTOR_TASK_COUNT": 1,
        # SPIDER
        "SPIDER_THREAD_COUNT": 1,
        "SPIDER_SLEEP_TIME": 0,
        "SPIDER_MAX_RETRY_TIMES": 10,
        "REQUEST_LOST_TIMEOUT": 600,  # 10分钟
        "PROXY_ENABLE": False,
        "RETRY_FAILED_REQUESTS": False,
        # 保存失败的request
        "SAVE_FAILED_REQUEST": False,
        # 过滤
        "ITEM_FILTER_ENABLE": False,
        "REQUEST_FILTER_ENABLE": False,
        "OSS_UPLOAD_TABLES": (),
        "DELETE_KEYS": True,
    }

    @_scope.isolated
    def __init__(
        self,
        request: Request | None = None,
        request_dict: dict[str, Any] | None = None,
        save_to_db: bool = False,
        *args: Any,
        **kwargs: Any,
    ) -> None:
        """初始化调试爬虫。

        Args:
            request: 要调试的请求。
            request_dict: 要调试的请求字典，与 request 二者选一即可。
            save_to_db: 数据是否入库，默认否。
            *args: 透传给 Spider 的位置参数。
            **kwargs: 透传给 Spider 的关键字参数，可传入 redis_key。

        Raises:
            Exception: request 与 request_dict 均为空。
        """
        warnings.warn(
            "您正处于debug模式下，该模式下不会更新任务状态及数据入库，仅用于调试。正式发布前请更改为正常模式",
            category=Warning,
            stacklevel=2,
        )

        if not request and not request_dict:
            raise Exception("request 与 request_dict 不能同时为null")

        kwargs["redis_key"] = _scope.debug_key(
            kwargs.get("redis_key") or self.__custom_setting__.get("REDIS_KEY")
        )
        self._save_to_db = save_to_db

        super().__init__(*args, **kwargs)

        # 前面已校验 request 与 request_dict 不会同时为空
        self._request = request or Request.from_dict(cast(dict, request_dict))

    def _custom_setting(self) -> dict[str, Any]:
        """在爬虫自身的自定义配置上叠加调试配置，不入库时改用控制台 pipeline。"""
        custom_setting = {
            **super()._custom_setting(),
            **self.__debug_custom_setting__,
        }
        if not self._save_to_db:
            custom_setting["ITEM_PIPELINES"] = [CONSOLE_PIPELINE_PATH]
        return custom_setting

    def save_cached(self, request: Request, response: Response, table: str) -> None:
        """调试模式下不缓存响应。

        Args:
            request: 请求。
            response: 响应。
            table: 缓存表名。
        """

    def __start_requests(self) -> Iterator[Request]:
        yield self._request

    def distribute_task(self) -> None:
        """分发要调试的请求，并将其入库。"""
        self._is_distributed_task = False

        for parser in self._parsers:
            requests = parser.__start_requests()
            if requests and not isinstance(requests, Iterable):
                raise Exception(f"{parser.name}.start_requests返回值必须可迭代")

            result_type = 1
            for request in requests or []:
                if isinstance(request, Request):
                    request.parser_name = request.parser_name or parser.name
                    self._request_buffer.put_request(request)

                    self._is_distributed_task = True
                    result_type = 1

                elif isinstance(request, Item):
                    self._item_buffer.put_item(request)
                    result_type = 2

                elif callable(request):  # callbale的request可能是更新数据库操作的函数
                    if result_type == 1:
                        self._request_buffer.put_request(request)
                    else:
                        self._item_buffer.put_item(request)

            self._request_buffer.flush()
            self._item_buffer.flush()

        if self._is_distributed_task:  # 有任务时才提示启动爬虫
            # begin
            self.spider_begin()

            # 重置已经提示无任务状态为False
            self._is_show_not_task = False

        elif not self._is_show_not_task:  # 无任务，且没推送过无任务信息
            # 发送无任务消息
            msg = f"《{self._spider_name}》start_requests无任务添加"
            log.info(msg)

            # self.send_msg(msg)

            self._is_show_not_task = True

    def _start_workers(self) -> None:
        # 启动parser 的 start_requests
        self.spider_begin()  # 不自动结束的爬虫此处只能执行一遍

        for parser in self._parsers:
            results = parser.__start_requests()
            # 添加request到请求队列，由请求队列统一入库
            if results and not isinstance(results, Iterable):
                raise Exception(f"{parser.name}.start_requests返回值必须可迭代")

            result_type = 1
            for result in results or []:
                if isinstance(result, Request):
                    result.parser_name = result.parser_name or parser.name
                    self._request_buffer.put_request(result)
                    result_type = 1

                elif isinstance(result, Item):
                    self._item_buffer.put_item(result)
                    result_type = 2

                elif callable(result):  # callbale的request可能是更新数据库操作的函数
                    if result_type == 1:
                        self._request_buffer.put_request(result)
                    else:
                        self._item_buffer.put_item(result)

            self._request_buffer.flush()
            self._item_buffer.flush()

        # 启动collector
        self._collector.start()

        # 启动parser control
        for _i in range(self._thread_count):
            parser_control = self._parser_control_obj(
                self._collector,
                self._redis_key,
                self._request_buffer,
                self._item_buffer,
            )

            for parser in self._parsers:
                parser_control.add_parser(parser)

            parser_control.start()
            self._parser_controls.append(parser_control)

        # 启动request_buffer
        self._request_buffer.start()

        # 启动item_buffer
        self._item_buffer.start()

    @_scope.isolated
    def run(self) -> None:
        """抓取要调试的请求，完成后删除该调试爬虫的全部 redis key。"""
        if not self._parsers:  # 不是add_parser 模式
            self._parsers.append(self)

        self._start()

        while True:
            try:
                if self.all_thread_is_done():
                    self._stop_all_thread()
                    break
            except Exception as e:
                log.exception(e)

            tools.delay_time(1)  # 1秒钟检查一次爬虫状态

        self.delete_tables([self._redis_key + "*"])
