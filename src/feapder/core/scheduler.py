"""调度器：组装 parser、parser_control 和 collector。

Created on 2017-01-09 10:38
@author: Boris
@email: boris_liu@foxmail.com
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable, Iterable
from typing import Any, ClassVar, Literal

import feapder.setting as setting
import feapder.utils.tools as tools
from feapder import _scope
from feapder.buffer.item_buffer import ItemBuffer
from feapder.buffer.request_buffer import RequestBuffer
from feapder.core.base_parser import BaseParser, TaskParser
from feapder.core.collector import Collector
from feapder.core.handle_failed_items import HandleFailedItems
from feapder.core.handle_failed_requests import HandleFailedRequests
from feapder.core.parser_control import ParserControl
from feapder.db.redisdb import RedisDB
from feapder.network.item import Item
from feapder.network.request import Request
from feapder.utils import metrics
from feapder.utils.log import log
from feapder.utils.perfect_dict import PerfectDict
from feapder.utils.redis_lock import RedisLock
from feapder.utils.tail_thread import TailThread

SPIDER_START_TIME_KEY = "spider_start_time"
SPIDER_END_TIME_KEY = "spider_end_time"
SPIDER_LAST_TASK_COUNT_RECORD_TIME_KEY = "last_task_count_record_time"
HEARTBEAT_TIME_KEY = "heartbeat_time"


class Scheduler(TailThread):
    """分布式爬虫调度器，负责启动各线程、下发任务并监控爬虫状态。"""

    # 子类覆盖以定制配置，启动时写入全局 setting
    __custom_setting__: ClassVar[dict[str, Any]] = {}

    @_scope.isolated
    def __init__(
        self,
        redis_key: str | None = None,
        thread_count: int | None = None,
        begin_callback: Callable[[], object] | None = None,
        end_callback: Callable[[], object] | None = None,
        delete_keys: bool | str | list[str] | tuple[str, ...] = (),
        keep_alive: bool | None = None,
        auto_start_requests: bool | None = None,
        batch_interval: float = 0,
        wait_lock: bool = True,
        task_table: str | None = None,
        **kwargs: Any,
    ) -> None:
        """初始化调度器。

        Args:
            redis_key: 爬虫 request 及 item 存放在 redis 中的目录，默认为
                setting.REDIS_KEY。
            thread_count: 线程数，默认为配置文件中的线程数。
            begin_callback: 爬虫开始回调函数。
            end_callback: 爬虫结束回调函数。
            delete_keys: 爬虫启动时删除的 key，类型为元组 / bool / 字符串，支持正则。
            keep_alive: 爬虫是否常驻，默认否。
            auto_start_requests: 爬虫是否自动添加任务。
            batch_interval: 抓取时间间隔，单位为天，默认为 0。多次启动时，只有
                当前时间与第一次抓取结束的时间间隔大于指定的时间间隔时，爬虫才启动。
            wait_lock: 下发任务时是否等待锁。若不等待锁，可能会存在多进程同时
                下发一样的任务，因此分布式环境下请设置为 True。
            task_table: 任务表，批次爬虫传递。
            **kwargs: 兼容老版本的参数，如 auto_stop_when_spider_done。

        Raises:
            Exception: 未指定 redis_key 且 setting.REDIS_KEY 为空。
        """
        super().__init__()

        for key, value in self._custom_setting().items():
            if key == "AUTO_STOP_WHEN_SPIDER_DONE":  # 兼容老版本的配置
                vars(_scope.current())["KEEP_ALIVE"] = not value
            else:
                setattr(_scope.current(), key, value)

        self._redis_key = redis_key or _scope.current().REDIS_KEY
        if not self._redis_key:
            raise Exception(
                """
                redis_key 为redis中存放request与item的目录。不能为空，
                可在setting中配置，如 REDIS_KEY = 'test'
                或spider初始化时传参, 如 TestSpider(redis_key='test')
                """
            )
        redis_key = self._redis_key

        self._request_buffer = RequestBuffer(redis_key)
        self._item_buffer = ItemBuffer(redis_key, task_table)

        self._collector = Collector(redis_key)
        self._parsers = []
        self._parser_controls = []
        self._parser_control_obj = ParserControl

        # 兼容老版本的参数
        if "auto_stop_when_spider_done" in kwargs:
            self._keep_alive = not kwargs.get("auto_stop_when_spider_done")
        else:
            self._keep_alive = (
                keep_alive if keep_alive is not None else _scope.current().KEEP_ALIVE
            )
        self._auto_start_requests = (
            auto_start_requests
            if auto_start_requests is not None
            else _scope.current().SPIDER_AUTO_START_REQUESTS
        )
        self._batch_interval = batch_interval

        self._begin_callback = (
            begin_callback
            if begin_callback
            else lambda: log.info("\n********** feapder begin **********")
        )
        self._end_callback = (
            end_callback
            if end_callback
            else lambda: log.info("\n********** feapder end **********")
        )

        if thread_count:
            vars(_scope.current())["SPIDER_THREAD_COUNT"] = thread_count
        self._thread_count = _scope.current().SPIDER_THREAD_COUNT

        self._spider_name = self.name
        self._task_table = task_table

        self._tab_spider_status = _scope.current().TAB_SPIDER_STATUS.format(
            redis_key=redis_key
        )
        self._tab_requests = _scope.current().TAB_REQUESTS.format(redis_key=redis_key)
        self._tab_failed_requests = _scope.current().TAB_FAILED_REQUESTS.format(
            redis_key=redis_key
        )
        self._is_notify_end = False  # 是否已经通知结束
        self._last_task_count = 0  # 最近一次任务数量
        self._last_check_task_count_time = 0
        self._stop_heartbeat = False  # 是否停止心跳
        self._status_reporter = None  # 运行状态上报线程
        self._redisdb = RedisDB()

        # Request 缓存设置
        if _scope.current() is not setting:
            vars(_scope.current())["_request_cache_key"] = redis_key
        else:
            Request.cached_redis_key = redis_key
            Request.cached_expire_time = setting.RESPONSE_CACHED_EXPIRE_TIME

        delete_keys = delete_keys or _scope.current().DELETE_KEYS
        if delete_keys:
            self.delete_tables(delete_keys)

        self._last_check_task_status_time = 0
        self._last_export_failed_times = 0
        self.wait_lock = wait_lock

        self._metrics_closed = False
        self.init_metrics()
        # 重置丢失的任务
        self.reset_task()

        self._stop_spider = False

    def init_metrics(self) -> None:
        """初始化打点系统。"""
        metrics.init(
            **_scope.current().METRICS_OTHER_ARGS,
            default_tags={
                "project": _scope.current().PROJECT_NAME,
                "spider": self._spider_name,
            },
        )

    def add_parser(self, parser: Any, **kwargs: Any) -> None:  # noqa: ANN401 实际为 type[BaseParser]，函数内被重新绑定为实例，声明为 type 会被 ty 拒绝
        """实例化并注册 parser。

        Args:
            parser: parser 类，需继承 BaseParser。
            **kwargs: 实例化 parser 的参数。

        Raises:
            ValueError: parser 未继承 BaseParser。
        """
        parser = parser(**kwargs)  # parser 实例化
        if isinstance(parser, BaseParser):
            self._parsers.append(parser)
        else:
            raise ValueError(
                "类型错误，爬虫需继承feapder.BaseParser或feapder.BatchParser"
            )

    @_scope.isolated
    def run(self) -> None:
        """启动爬虫并每秒检查一次状态，任务做完且非常驻时停止。"""
        if not self.is_reach_next_spider_time():
            return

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

    def __add_task(self) -> None:
        # 判断任务池中属否还有任务，若有接着抓取
        todo_task_count = self._collector.get_requests_count()
        if todo_task_count:
            log.info(
                "检查到有待做任务 %s 条，不重下发新任务，将接着上回异常终止处继续抓取",
                todo_task_count,
            )
        else:
            for parser in self._parsers:
                # 启动parser 的 start_requests
                results = parser.start_requests()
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

                    elif callable(
                        result
                    ):  # callbale的request可能是更新数据库操作的函数
                        if result_type == 1:
                            self._request_buffer.put_request(result)
                        else:
                            self._item_buffer.put_item(result)
                    else:
                        raise TypeError(
                            "start_requests yield result type error, expect "
                            "Request、Item、callback func, bug get type: "
                            f"{type(result)}"
                        )

                self._request_buffer.flush()
                self._item_buffer.flush()

    def _put_start_requests(
        self, parser: TaskParser, task: PerfectDict, *, strict: bool
    ) -> None:
        """调用 parser.start_requests(task)，把产出的请求和数据写入缓冲。

        回调函数跟随上一个结果：上一个是 item 时进入 item 缓冲，否则进入 request
        缓冲。item 缓冲达到 ITEM_MAX_CACHED_COUNT 时立即入库。

        Args:
            parser: 处理该任务的 parser。
            task: 传给 start_requests 的任务。
            strict: 产出不支持的类型时是否抛出 TypeError，为 False 时忽略。

        Raises:
            Exception: start_requests 的返回值不可迭代。
            TypeError: strict 为 True 且产出了不支持的类型。
        """
        requests = parser.start_requests(task)
        if requests and not isinstance(requests, Iterable):
            raise Exception(f"{parser.name}.start_requests返回值必须可迭代")

        last_is_item = False
        for request in requests or []:
            if isinstance(request, Request):
                request.parser_name = request.parser_name or parser.name
                self._request_buffer.put_request(request)
                last_is_item = False
            elif isinstance(request, Item):
                last_is_item = True
                self._put_item_and_flush(request)
            elif callable(request):  # callbale的request可能是更新数据库操作的函数
                if last_is_item:
                    self._put_item_and_flush(request)
                else:
                    self._request_buffer.put_request(request)
            elif strict:
                raise TypeError(
                    "start_requests yield result type error, "
                    "expect Request、Item、callback func, bug get "
                    f"type: {type(requests)}"
                )

    def _put_item_and_flush(self, item: Item | Callable[[], object]) -> None:
        """写入 item 缓冲，缓存数量达到上限时立即入库。"""
        self._item_buffer.put_item(item)
        if (
            self._item_buffer.get_items_count()
            >= _scope.current().ITEM_MAX_CACHED_COUNT
        ):
            self._item_buffer.flush()

    def _start(self) -> None:
        ready = False
        try:
            if getattr(self, "_metrics_closed", False):
                self.init_metrics()
                self._metrics_closed = False
            self._start_workers()
            ready = True
        finally:
            if not ready:
                self._stop_all_thread()

    def _start_workers(self) -> None:
        self.spider_begin()

        # 将失败的item入库
        if _scope.current().RETRY_FAILED_ITEMS:
            handle_failed_items = HandleFailedItems(
                redis_key=self._redis_key,
                task_table=self._task_table,
                item_buffer=self._item_buffer,
            )
            handle_failed_items.reput_failed_items_to_db()

        # 心跳开始
        self.heartbeat_start()
        # 运行状态上报开始
        self._status_reporter = metrics.SpiderStatusReporter(
            interval=_scope.current().METRICS_RUNTIME_INTERVAL
        )
        self._status_reporter.start()
        # 启动request_buffer
        self._request_buffer.start()
        # 启动item_buffer
        self._item_buffer.start()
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

        # 下发任务 因为时间可能比较长，放到最后面
        if _scope.current().RETRY_FAILED_REQUESTS:
            # 重设失败的任务, 不用加锁，原子性操作
            handle_failed_requests = HandleFailedRequests(self._redis_key)
            handle_failed_requests.reput_failed_requests_to_requests()

        # 下发新任务
        if self._auto_start_requests:  # 自动下发
            if self.wait_lock:
                # 将添加任务处加锁，防止多进程之间添加重复的任务
                with RedisLock(key=self._spider_name) as lock:
                    if lock.locked:
                        self.__add_task()
            else:
                self.__add_task()

    def all_thread_is_done(self) -> bool:
        """判断所有线程是否都已无任务，连续检测 3 次以降低偶然性。"""
        # 降低偶然性, 因为各个环节不是并发的，很有可能当时状态为假，
        # 但检测下一条时该状态为真。一次检测很有可能遇到这种偶然性
        for _i in range(3):
            # 检测 collector 状态
            if (
                self._collector.is_collector_task()
                or self._collector.get_requests_count() > 0
            ):
                return False

            # 检测 parser_control 状态
            for parser_control in self._parser_controls:
                if not parser_control.is_not_task():
                    return False

            # 检测 item_buffer 状态
            if (
                self._item_buffer.get_items_count() > 0
                or self._item_buffer.is_adding_to_db()
            ):
                return False

            # 检测 request_buffer 状态
            if (
                self._request_buffer.get_requests_count() > 0
                or self._request_buffer.is_adding_to_db()
            ):
                return False

            tools.delay_time(1)

        return True

    @tools.run_safe_model("check_task_status")
    def check_task_status(self) -> None:
        """检查任务状态并预警。"""
        # 每分钟检查一次
        now_time = time.time()
        if now_time - self._last_check_task_status_time > 60:
            self._last_check_task_status_time = now_time
        else:
            return

        # 检查失败请求数量，超过阈值则报警
        failed_count = self._redisdb.zget_count(self._tab_failed_requests)
        if failed_count > _scope.current().WARNING_FAILED_COUNT:
            # 发送报警
            msg = (
                f"《{self._spider_name}》爬虫当前失败请求数：{failed_count}, "
                "请检查爬虫是否正常"
            )
            log.error(msg)
            self.send_msg(
                msg,
                level="warning",
                message_prefix=f"《{self._spider_name}》爬虫当前失败请求数报警",
            )

        # parser_control实时统计请求成功数及失败数，样本数足够且成功率低于阈值则报警
        (
            failed_task_count,
            success_task_count,
            total_task_count,
        ) = ParserControl.get_task_status_count()
        total_count = success_task_count + failed_task_count
        if total_count >= _scope.current().WARNING_SUCCESS_RATE_MIN_COUNT:
            task_success_rate = success_task_count / total_count
            if task_success_rate < _scope.current().WARNING_SUCCESS_RATE:
                # 发送报警
                msg = (
                    f"《{self._spider_name}》爬虫当前请求成功数{success_task_count}, "
                    f"失败数{failed_task_count}, 成功率 {task_success_rate:.2f}, "
                    "请检查爬虫是否正常"
                )
                log.error(msg)
                self.send_msg(
                    msg,
                    level="warning",
                    message_prefix=f"《{self._spider_name}》爬虫当前请求成功率报警",
                )

        # 判断任务数是否变化
        current_time = tools.get_current_timestamp()
        if (
            current_time - self._last_check_task_count_time
            > _scope.current().WARNING_CHECK_TASK_COUNT_INTERVAL
        ):
            if (
                self._last_task_count
                and self._last_task_count == total_task_count
                and self._redisdb.zget_count(self._tab_requests) > 0
            ):
                # 发送报警
                msg = "《{}》爬虫停滞 {}，请检查爬虫是否正常".format(
                    self._spider_name,
                    tools.format_seconds(
                        current_time - self._last_check_task_count_time
                    ),
                )
                log.error(msg)
                self.send_msg(
                    msg,
                    level="error",
                    message_prefix=f"《{self._spider_name}》爬虫停滞",
                )
            else:
                self._last_task_count = total_task_count
                self._last_check_task_count_time = current_time

        # 检查入库失败次数，失败次数为进程内累计值，仅在相对上次告警有新增时报警
        failed_times = self._item_buffer.export_falied_times
        if (
            failed_times > _scope.current().EXPORT_DATA_MAX_FAILED_TIMES
            and failed_times > self._last_export_failed_times
        ):
            msg = (
                f"《{self._spider_name}》爬虫导出数据失败，失败次数：{failed_times}， "
                "请检查爬虫是否正常"
            )
            log.error(msg)
            self.send_msg(
                msg,
                level="warning",
                message_prefix=f"《{self._spider_name}》爬虫导出数据失败",
            )
            self._last_export_failed_times = failed_times

    def _custom_setting(self) -> dict[str, Any]:
        """返回启动时写入全局 setting 的自定义配置。

        调试爬虫覆盖此方法叠加调试配置，返回新字典而不修改共享的类属性，
        避免调试配置泄漏给之后创建的爬虫。
        """
        return self.__custom_setting__

    def delete_tables(
        self, delete_keys: Literal[True] | str | list[str] | tuple[str, ...]
    ) -> None:
        """删除 redis 中的 key。

        Args:
            delete_keys: True 表示删除该爬虫的全部 key；也可传一个或多个
                key 的匹配模式，不以 redis_key 开头时自动加上前缀。
        """
        # 配置中写成 1 的与 True 等价
        if delete_keys is True or delete_keys == 1:
            delete_keys = [self._redis_key + "*"]
        elif not isinstance(delete_keys, (list, tuple)):
            delete_keys = [delete_keys]

        for delete_key in delete_keys:
            if not delete_key.startswith(self._redis_key):
                delete_key = self._redis_key + delete_key
            keys = self._redisdb.getkeys(delete_key)
            for key in keys:
                log.debug("正在删除key %s", key)
                self._redisdb.clear(key)

    def _stop_all_thread(self) -> None:
        self._request_buffer.stop()
        self._item_buffer.stop()
        # 停止 collector
        self._collector.stop()
        # 停止 parser_controls
        for parser_control in self._parser_controls:
            parser_control.stop()
        self.heartbeat_stop()
        self._close_metrics()
        self._started.clear()

    def _close_metrics(self) -> None:
        if getattr(self, "_metrics_closed", False):
            return
        self._metrics_closed = True
        reporter = self._status_reporter
        self._status_reporter = None
        try:
            if reporter:
                reporter.stop()
                if reporter.is_alive():
                    reporter.join()
        finally:
            metrics.close()

    def send_msg(self, msg: str, level: str = "info", message_prefix: str = "") -> None:
        """发送报警消息。

        Args:
            msg: 消息内容。
            level: 消息级别。
            message_prefix: 消息摘要，用于聚合报警。
        """
        tools.send_msg(msg=msg, level=level, message_prefix=message_prefix)

    def spider_begin(self) -> None:
        """爬虫开始时调用：执行开始回调并记录开始时间。

        start_monitor_task 方式启动时，此函数与 spider_end 不在同一进程内，
        变量不可共享。
        """
        if self._begin_callback:  # ty: ignore[truthiness-test-of-callable]  兼容子类或外部将回调置为 None
            self._begin_callback()

        for parser in self._parsers:
            parser.start_callback()

        # 记录开始时间
        if not self._redisdb.hexists(self._tab_spider_status, SPIDER_START_TIME_KEY):
            current_timestamp = tools.get_current_timestamp()
            self._redisdb.hset(
                self._tab_spider_status, SPIDER_START_TIME_KEY, current_timestamp
            )

            # 发送消息
            self.send_msg(f"《{self._spider_name}》爬虫开始", level="info")

    def spider_end(self) -> None:
        """一轮抓取结束时调用：执行结束回调、关闭资源并发送结束消息。"""
        self.record_end_time()

        if self._end_callback:  # ty: ignore[truthiness-test-of-callable]  兼容子类或外部将回调置为 None
            self._end_callback()

        for parser in self._parsers:
            if not self._keep_alive:
                parser.close()
            parser.end_callback()

        if not self._keep_alive:
            # 关闭webdirver
            Request.render_downloader and Request.render_downloader.close_all()

            # 先停上报线程并 join，再关闭打点客户端，避免并发访问已关闭客户端
            self._close_metrics()
        else:
            metrics.flush()

        # 计算抓取时长
        data = self._redisdb.hget(
            self._tab_spider_status, SPIDER_START_TIME_KEY, is_pop=True
        )
        if data:
            begin_timestamp = int(data)

            spand_time = tools.get_current_timestamp() - begin_timestamp

            status = "被终止" if self._stop_spider else "结束"
            msg = (
                f"《{self._spider_name}》爬虫{status}，"
                f"采集耗时 {tools.format_seconds(spand_time)}"
            )
            log.info(msg)

            self.send_msg(msg, level="info")

        if self._keep_alive:
            log.info("爬虫不自动结束， 等待下一轮任务...")
        else:
            self.delete_tables(self._tab_spider_status)

    def record_end_time(self) -> None:
        """设置了抓取间隔时，记录本轮结束时间。"""
        # 记录结束时间
        if self._batch_interval:
            current_timestamp = tools.get_current_timestamp()
            self._redisdb.hset(
                self._tab_spider_status, SPIDER_END_TIME_KEY, current_timestamp
            )

    def is_reach_next_spider_time(self) -> bool:
        """判断距上次结束是否已超过抓取间隔。

        Returns:
            可以启动时返回 True。
        """
        if not self._batch_interval:
            return True

        last_spider_end_time = self._redisdb.hget(
            self._tab_spider_status, SPIDER_END_TIME_KEY
        )
        if last_spider_end_time:
            last_spider_end_time = int(last_spider_end_time)
            current_timestamp = tools.get_current_timestamp()
            time_interval = current_timestamp - last_spider_end_time

            if time_interval < self._batch_interval * 86400:
                log.info(
                    (
                        "上次运行结束时间为 %s 与当前时间间隔 为 %s, "
                        "小于规定的抓取时间间隔 %s。爬虫不执行，退出～"  # noqa: RUF001 日志文案沿用上游的全角波浪号
                    ),
                    tools.timestamp_to_date(last_spider_end_time),
                    tools.format_seconds(time_interval),
                    tools.format_seconds(self._batch_interval * 86400),
                )
                return False

        return True

    def join(self, timeout: float | None = None) -> None:
        """等待线程结束，线程未启动时直接返回。

        Args:
            timeout: 未使用，保留与 threading.Thread.join 一致的签名。
        """
        if not self._started.is_set():
            return

        super().join()

    def heartbeat(self) -> None:
        """每 5 秒写入一次心跳时间，直到调用 heartbeat_stop。"""
        while not self._stop_heartbeat:
            try:
                self._redisdb.hset(
                    self._tab_spider_status,
                    HEARTBEAT_TIME_KEY,
                    tools.get_current_timestamp(),
                )
            except Exception as e:
                log.error("心跳异常: %s", e)
            time.sleep(5)

    def heartbeat_start(self) -> None:
        """在新线程中启动心跳。"""
        threading.Thread(target=self.heartbeat).start()

    def heartbeat_stop(self) -> None:
        """停止心跳。"""
        self._stop_heartbeat = True

    def have_alive_spider(self, heartbeat_interval: float = 10) -> bool:
        """判断是否有存活的爬虫。

        Args:
            heartbeat_interval: 心跳超时时间（秒），最近一次心跳在此时间内视为存活。

        Returns:
            有存活的爬虫时返回 True。
        """
        heartbeat_time = self._redisdb.hget(self._tab_spider_status, HEARTBEAT_TIME_KEY)
        if heartbeat_time:
            heartbeat_time = int(heartbeat_time)
            current_timestamp = tools.get_current_timestamp()
            if current_timestamp - heartbeat_time < heartbeat_interval:
                return True
        return False

    def reset_task(self, heartbeat_interval: float = 10) -> None:
        """重置丢失的任务。

        有存活的爬虫时，把正在做（分数在 当前时间 ~ 当前时间 +
        REQUEST_LOST_TIMEOUT 之间）的任务分数改为 300，使其可被立即重新领取。

        Args:
            heartbeat_interval: 心跳超时时间（秒）。
        """
        if self.have_alive_spider(heartbeat_interval=heartbeat_interval):
            current_timestamp = tools.get_current_timestamp()
            datas = self._redisdb.zrangebyscore_set_score(
                self._tab_requests,
                priority_min=current_timestamp,
                priority_max=current_timestamp + _scope.current().REQUEST_LOST_TIMEOUT,
                score=300,
                count=None,
            )
            lose_count = len(datas)
            if lose_count:
                log.info("重置丢失任务完毕，共%s条", len(datas))

    def stop_spider(self) -> None:
        """终止爬虫。"""
        self._stop_spider = True
