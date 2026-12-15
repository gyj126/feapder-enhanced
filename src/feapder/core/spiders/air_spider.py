"""基于内存队列的爬虫，不支持分布式。

Created on 2020/4/22 12:05 AM
@author: Boris
@email: boris_liu@foxmail.com
"""

from __future__ import annotations

from typing import Any, ClassVar

import feapder.setting as setting
import feapder.utils.tools as tools
from feapder.buffer.item_buffer import ItemBuffer
from feapder.buffer.request_buffer import AirSpiderRequestBuffer
from feapder.core.base_parser import BaseParser
from feapder.core.parser_control import AirSpiderParserControl
from feapder.db.memorydb import MemoryDB
from feapder.network.request import Request
from feapder.utils import metrics
from feapder.utils.log import log
from feapder.utils.tail_thread import TailThread


class AirSpider(BaseParser, TailThread):  # ty: ignore[incompatible-property-override] BaseParser.name 是公开的 parser 名，有意覆盖 Thread.name
    """基于内存队列的轻量爬虫，不支持分布式。"""

    # 子类覆盖以定制配置，启动时写入全局 setting
    __custom_setting__: ClassVar[dict[str, Any]] = {}

    def __init__(self, thread_count: int | None = None) -> None:
        """初始化爬虫。

        Args:
            thread_count: 线程数，默认为配置文件中的线程数。
        """
        super().__init__()

        for key, value in self.__class__.__custom_setting__.items():
            setattr(setting, key, value)

        if thread_count:
            setting.SPIDER_THREAD_COUNT = thread_count
        self._thread_count = setting.SPIDER_THREAD_COUNT

        self._memory_db = MemoryDB()
        self._parser_controls = []
        self._item_buffer = ItemBuffer(redis_key=self.name, air_spider=True)
        self._request_buffer = AirSpiderRequestBuffer(
            db=self._memory_db, dedup_name=self.name
        )

        self._stop_spider = False
        metrics.init(
            **setting.METRICS_OTHER_ARGS,
            default_tags={"project": setting.PROJECT_NAME, "spider": self.name},
        )

    def distribute_task(self) -> None:
        """将 start_requests 产出的请求放入内存队列，未产出时不下发任务。

        Raises:
            ValueError: start_requests 产出了 Request 以外的对象。
        """
        for request in self.start_requests() or ():
            if not isinstance(request, Request):
                raise ValueError("仅支持 yield Request")

            request.parser_name = request.parser_name or self.name
            self._request_buffer.put_request(request, ignore_max_size=False)

    def all_thread_is_done(self) -> bool:
        """判断所有线程是否都已无任务，连续检测 3 次以降低偶然性。"""
        # 降低偶然性, 因为各个环节不是并发的，很有可能当时状态为假，
        # 但检测下一条时该状态为真。一次检测很有可能遇到这种偶然性
        for _i in range(3):
            # 检测 parser_control 状态
            for parser_control in self._parser_controls:
                if not parser_control.is_not_task():
                    return False

            # 检测 任务队列 状态
            if not self._memory_db.empty():
                return False

            # 检测 item_buffer 状态
            if (
                self._item_buffer.get_items_count() > 0
                or self._item_buffer.is_adding_to_db()
            ):
                return False

            tools.delay_time(1)

        return True

    def run(self) -> None:
        """启动各线程下发任务，任务做完或被终止后结束。"""
        status_reporter = None
        try:
            try:
                self.start_callback()
                status_reporter = metrics.SpiderStatusReporter(
                    interval=setting.METRICS_RUNTIME_INTERVAL
                )
                status_reporter.start()
                self._run_workers()
            finally:
                self._stop_workers(status_reporter)
            self.end_callback()
        finally:
            self._started.clear()
            metrics.close()

    def _run_workers(self) -> None:
        for _i in range(self._thread_count):
            parser_control = AirSpiderParserControl(
                memory_db=self._memory_db,
                request_buffer=self._request_buffer,
                item_buffer=self._item_buffer,
            )
            parser_control.add_parser(self)
            parser_control.start()
            self._parser_controls.append(parser_control)

        self._item_buffer.start()

        self.distribute_task()

        while True:
            try:
                if self._stop_spider or self.all_thread_is_done():
                    if self._stop_spider:
                        log.info("爬虫被终止")
                    else:
                        log.info("无任务，爬虫结束")
                    break

            except Exception as e:
                log.exception(e)

            tools.delay_time(1)  # 1秒钟检查一次爬虫状态

    def _stop_workers(
        self, status_reporter: metrics.SpiderStatusReporter | None
    ) -> None:
        for control in self._parser_controls:
            control.stop()
        self._item_buffer.stop()
        if status_reporter and status_reporter.is_alive():
            status_reporter.stop()
            status_reporter.join()
        if Request.render_downloader:
            Request.render_downloader.close_all()

    def join(self, timeout: float | None = None) -> None:
        """等待线程结束，线程未启动时直接返回。

        Args:
            timeout: 未使用，保留与 threading.Thread.join 一致的签名。
        """
        if not self._started.is_set():
            return

        super().join()

    def stop_spider(self) -> None:
        """终止爬虫。"""
        self._stop_spider = True
