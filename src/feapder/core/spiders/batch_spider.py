"""批次爬虫。

Created on 2020/4/22 12:06 AM
@author: Boris
@email: boris_liu@foxmail.com
"""

from __future__ import annotations

import datetime
import os
import time
import warnings
from collections.abc import Iterable
from typing import TYPE_CHECKING, Any, ClassVar

import feapder.setting as setting
import feapder.utils.tools as tools
from feapder.core.base_parser import BatchParser
from feapder.core.scheduler import Scheduler
from feapder.db.mysqldb import MysqlDB
from feapder.db.redisdb import RedisDB
from feapder.network.item import Item, UpdateItem
from feapder.network.request import Request
from feapder.utils.log import log
from feapder.utils.perfect_dict import PerfectDict
from feapder.utils.redis_lock import RedisLock

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence
    from typing import TypedDict

    from feapder.network.response import Response

    class _TaskStateCount(TypedDict):
        total_count: int
        done_count: int
        failed_count: int


CONSOLE_PIPELINE_PATH = "feapder.pipelines.console_pipeline.ConsolePipeline"


class BatchSpider(BatchParser, Scheduler):
    """批次爬虫，按批次周期从 mysql 任务表下发任务并记录批次进度。"""

    def __init__(
        self,
        task_table: str,
        batch_record_table: str,
        batch_name: str,
        batch_interval: float,
        task_keys: list[str],
        task_state: str = "state",
        min_task_count: int = 1000,
        check_task_interval: float = 10,
        task_limit: int = 1000,
        related_redis_key: str | None = None,
        related_batch_record: str | None = None,
        task_condition: str = "",
        task_order_by: str = "",
        redis_key: str | None = None,
        thread_count: int | None = None,
        begin_callback: Callable[[], object] | None = None,
        end_callback: Callable[[], object] | None = None,
        delete_keys: tuple[str, ...] | list[str] | str | bool = (),
        keep_alive: bool | None = None,
        auto_start_next_batch: bool = True,
        **kwargs: Any,
    ) -> None:
        """初始化批次爬虫。

        必要条件：

        1. 需有任务表。任务表中必须有 id 及任务状态字段（如 state）。如指定
           parser_name 字段，则任务会自动下发到对应的 parser 下，否则会下发到所有
           的 parser 下。其他字段可根据爬虫需要的参数自行扩充。参考建表语句如下::

            CREATE TABLE `table_name` (
              `id` int(11) NOT NULL AUTO_INCREMENT,
              `param` varchar(1000) DEFAULT NULL COMMENT '爬虫需要的抓取数据需要的参数',
              `state` int(11) DEFAULT NULL COMMENT '任务状态',
              `parser_name` varchar(255) DEFAULT NULL COMMENT '任务解析器的脚本类名',
              PRIMARY KEY (`id`),
              UNIQUE KEY `nui` (`param`) USING BTREE
            ) ENGINE=InnoDB AUTO_INCREMENT=1 DEFAULT CHARSET=utf8;

        2. 需有批次记录表，不存在时自动创建。

        Args:
            task_table: mysql 中的任务表。
            batch_record_table: mysql 中的批次记录表。
            batch_name: 批次采集程序名称。
            batch_interval: 批次间隔，以天为单位。如想一小时一批次，可写成 1/24。
            task_keys: 需要获取的任务字段列表。如需指定解析的 parser，则需将
                parser_name 字段取出来。
            task_state: mysql 中任务表的任务状态字段。
            min_task_count: redis 中最少任务数，少于这个数量会从 mysql 的任务表
                取任务。
            check_task_interval: 检查是否还有任务的时间间隔，单位秒。
            task_limit: 每次从数据库中取任务的数量。
            related_redis_key: 有关联的其他爬虫任务表（redis）。注意要避免环路，
                如 A -> B & B -> A。
            related_batch_record: 有关联的其他爬虫批次表（mysql）。注意要避免环路，
                如 A -> B & B -> A。related_redis_key 与 related_batch_record
                选其一配置即可，用于相关联的爬虫没结束时，本爬虫也不结束。若相关联
                的爬虫为批次爬虫，推荐以 related_batch_record 配置；若相关联的爬虫
                为普通爬虫，无批次表，可以以 related_redis_key 配置。
            task_condition: 任务条件，用于从一个大任务表中挑选出数据自己爬虫的
                任务，即 where 后的条件语句。
            task_order_by: 取任务时的排序条件，如 id desc。
            redis_key: 任务等数据存放在 redis 中的 key 前缀。
            thread_count: 线程数，默认为配置文件中的线程数。
            begin_callback: 爬虫开始回调函数。
            end_callback: 爬虫结束回调函数。
            delete_keys: 爬虫启动时删除的 key，类型为元组、bool 或字符串，支持
                正则；常用于清空任务队列，否则重启时会断点续爬。
            keep_alive: 爬虫是否常驻，默认否。
            auto_start_next_batch: 本批次结束后，且下一批次时间已到达时，是否
                自动启动下一批次，默认是。
            **kwargs: 透传给 Scheduler 的其他参数。
        """
        Scheduler.__init__(
            self,
            redis_key=redis_key,
            thread_count=thread_count,
            begin_callback=begin_callback,
            end_callback=end_callback,
            delete_keys=delete_keys,
            keep_alive=keep_alive,
            auto_start_requests=False,
            batch_interval=batch_interval,
            task_table=task_table,
            **kwargs,
        )

        self._redisdb = RedisDB()
        self._mysqldb = MysqlDB()

        self._task_table: str = task_table  # mysql中的任务表
        self._batch_record_table = batch_record_table  # mysql 中的批次记录表
        self._batch_name = batch_name  # 批次采集程序名称
        self._task_keys = task_keys  # 需要获取的任务字段

        self._task_state = task_state  # mysql中任务表的state字段名
        self._min_task_count = min_task_count  # redis 中最少任务数
        self._check_task_interval = check_task_interval
        self._task_limit = task_limit  # mysql中一次取的任务数量
        self._related_task_tables = [
            setting.TAB_REQUESTS.format(redis_key=redis_key)
        ]  # 自己的task表也需要检查是否有任务
        if related_redis_key:
            self._related_task_tables.append(
                setting.TAB_REQUESTS.format(redis_key=related_redis_key)
            )

        self._related_batch_record = related_batch_record
        self._task_condition = task_condition
        self._task_condition_prefix_and = task_condition and f" and {task_condition}"
        self._task_condition_prefix_where = (
            task_condition and f" where {task_condition}"
        )
        self._task_order_by = task_order_by and f" order by {task_order_by}"
        self._auto_start_next_batch = auto_start_next_batch

        self._batch_date_cache: str | None = None
        if self._batch_interval >= 1:
            self._date_format = "%Y-%m-%d"
        elif self._batch_interval < 1 and self._batch_interval >= 1 / 24:
            self._date_format = "%Y-%m-%d %H"
        else:
            self._date_format = "%Y-%m-%d %H:%M"

        self._is_more_parsers = True  # 多模版类爬虫

        # 初始化每个配置的属性
        # 爬虫最近已做任务数量时间
        self._spider_last_done_time: datetime.datetime | None = None
        self._spider_last_done_count: int | None = None  # 爬虫最近已做任务数量
        self._spider_deal_speed_cached: tuple[int, float, float, str] | None = None
        self._batch_timeout = False  # 批次是否超时或将要超时

        # 重置任务
        self.reset_task()

    def init_batch_property(self) -> None:
        """重置每个批次开始时需要重置的属性。"""
        self._spider_deal_speed_cached = None
        self._spider_last_done_time = None
        self._spider_last_done_count = None  # 爬虫刚开始启动时已做任务数量
        self._batch_timeout = False

    def add_parser(self, parser: type[BatchParser], **kwargs: Any) -> None:
        """实例化批次 parser 并加入调度。

        Args:
            parser: BatchParser 子类。
            **kwargs: 透传给 parser 构造函数的其他参数。
        """
        parser = parser(
            self._task_table,
            self._batch_record_table,
            self._task_state,
            self._date_format,
            self._mysqldb,
            **kwargs,
        )  # parser 实例化
        self._parsers.append(parser)

    def start_monitor_task(self) -> None:
        """监控任务状态，检查批次并从 mysql 向 redis 补充任务。

        批次完成且非常驻时退出循环。
        """
        if not self._parsers:  # 不是多模版模式， 将自己注入到parsers，自己为模版
            self._is_more_parsers = False
            self._parsers.append(self)

        elif len(self._parsers) <= 1:
            self._is_more_parsers = False

        self.create_batch_record_table()

        # 添加任务
        for parser in self._parsers:
            parser.add_task()

        is_first_check = True
        while True:
            try:
                # 每轮检查前更新完成数，避免 redis 积压不取任务时 done_count
                # 长期不更新导致批次超时误报
                # 首轮时批次记录尚未初始化，跳过
                if not is_first_check:
                    self.update_task_done_count()

                if self.check_batch(is_first_check):  # 该批次已经做完
                    if self._keep_alive:
                        is_first_check = True
                        log.info("爬虫所有任务已做完，不自动结束，等待新任务...")
                        time.sleep(self._check_task_interval)
                        continue
                    break

                is_first_check = False

                # 检查redis中是否有任务 任务小于_min_task_count 则从mysql中取
                tab_requests = setting.TAB_REQUESTS.format(redis_key=self._redis_key)
                todo_task_count = self._redisdb.zget_count(tab_requests)

                tasks = []
                if todo_task_count < self._min_task_count:  # 从mysql中取任务
                    log.info(
                        "redis 中剩余任务%s 数量过小 从mysql中取任务追加",
                        todo_task_count,
                    )
                    tasks = self.get_todo_task_from_mysql()
                    # 状态为0的任务已经做完，需要检查状态为2的任务是否丢失
                    if not tasks:
                        # redis 中无待做任务，此时mysql中状态为2的任务为丢失任务，
                        # 需重新做
                        if todo_task_count == 0:
                            lose_task_count = self.get_lose_task_count()

                            if not lose_task_count:
                                time.sleep(self._check_task_interval)
                                continue

                            # 丢失任务太多，直接重置，
                            # 否则每次等redis任务消耗完再取下一批丢失任务，速度过慢
                            if lose_task_count > self._task_limit * 5:
                                log.info(
                                    "正在重置丢失任务为待做 共 %s 条", lose_task_count
                                )
                                # 重置正在做的任务为待做
                                if self.reset_lose_task_from_mysql():
                                    log.info("重置丢失任务成功")
                                else:
                                    log.info("重置丢失任务失败")

                                continue

                            # 丢失任务少，直接取
                            log.info(
                                "正在取丢失任务 共 %s 条, 取 %s 条",
                                lose_task_count,
                                min(self._task_limit, lose_task_count),
                            )
                            tasks = self.get_doing_task_from_mysql()

                    else:
                        log.info("mysql 中取到待做任务 %s 条", len(tasks))

                else:
                    log.info(
                        "redis 中尚有%s条积压任务，暂时不派发新任务", todo_task_count
                    )

                if not tasks:
                    if todo_task_count >= self._min_task_count:
                        # log.info('任务正在进行 redis中剩余任务 %s' % todo_task_count)
                        pass
                    else:
                        log.info(
                            "mysql 中无待做任务 redis中剩余任务 %s", todo_task_count
                        )
                else:
                    # make start requests
                    self.distribute_task(tasks)
                    log.info("添加任务到redis成功")

            except Exception as e:
                log.exception(e)

            time.sleep(self._check_task_interval)

    def create_batch_record_table(self) -> None:
        """创建批次记录表，已存在时不做处理。"""
        # IF NOT EXISTS 保证 master 与 worker 并发启动时建表幂等
        sql = """
            CREATE TABLE IF NOT EXISTS `{table_name}` (
                  `id` int(11) UNSIGNED NOT NULL AUTO_INCREMENT,
                  `batch_date` {batch_date} DEFAULT NULL COMMENT '批次时间',
                  `total_count` int(11) DEFAULT NULL COMMENT '任务总数',
                  `done_count` int(11) DEFAULT NULL COMMENT '完成数 (1,-1)',
                  `fail_count` int(11) DEFAULT NULL COMMENT '失败任务数 (-1)',
                  `interval` float(11) DEFAULT NULL COMMENT '批次间隔',
                  `interval_unit` varchar(20) DEFAULT NULL
                    COMMENT '批次间隔单位 day, hour',
                  `create_time` datetime DEFAULT CURRENT_TIMESTAMP
                    COMMENT '批次开始时间',
                  `update_time` datetime DEFAULT CURRENT_TIMESTAMP
                    COMMENT '本条记录更新时间',
                  `is_done` int(11) DEFAULT '0' COMMENT '批次是否完成 0 未完成  1 完成',
                  PRIMARY KEY (`id`)
                ) ENGINE=InnoDB AUTO_INCREMENT=1 DEFAULT CHARSET=utf8;
        """.format(table_name=self._batch_record_table, batch_date="datetime")
        self._mysqldb.execute(sql)

    def distribute_task(self, tasks: Iterable[Sequence[object]]) -> None:
        """将任务交给 parser 的 start_requests 生成请求，并写入缓冲。

        Args:
            tasks: 任务行，字段顺序与 task_keys 一致。

        Raises:
            Exception: start_requests 的返回值不可迭代。
            TypeError: 多模版模式下 start_requests 产出了不支持的类型。
        """
        if self._is_more_parsers:  # 为多模版类爬虫，需要下发指定的parser
            for task in tasks:
                for parser in self._parsers:  # 寻找task对应的parser
                    if parser.name in task:
                        task = PerfectDict(
                            _dict=dict(zip(self._task_keys, task)), _values=list(task)
                        )
                        requests = parser.start_requests(task)
                        if requests and not isinstance(requests, Iterable):
                            raise Exception(
                                f"{parser.name}.start_requests返回值必须可迭代"
                            )

                        result_type = 1
                        for request in requests or []:
                            if isinstance(request, Request):
                                request.parser_name = request.parser_name or parser.name
                                self._request_buffer.put_request(request)
                                result_type = 1

                            elif isinstance(request, Item):
                                self._item_buffer.put_item(request)
                                result_type = 2

                                if (
                                    self._item_buffer.get_items_count()
                                    >= setting.ITEM_MAX_CACHED_COUNT
                                ):
                                    self._item_buffer.flush()

                            elif callable(
                                request
                            ):  # callbale的request可能是更新数据库操作的函数
                                if result_type == 1:
                                    self._request_buffer.put_request(request)
                                else:
                                    self._item_buffer.put_item(request)

                                    if (
                                        self._item_buffer.get_items_count()
                                        >= setting.ITEM_MAX_CACHED_COUNT
                                    ):
                                        self._item_buffer.flush()

                            else:
                                raise TypeError(
                                    "start_requests yield result type error, "
                                    "expect Request、Item、callback func, bug get "
                                    f"type: {type(requests)}"
                                )

                        break

        else:  # task没对应的parser 则将task下发到所有的parser
            for task in tasks:
                for parser in self._parsers:
                    task = PerfectDict(
                        _dict=dict(zip(self._task_keys, task)), _values=list(task)
                    )
                    requests = parser.start_requests(task)
                    if requests and not isinstance(requests, Iterable):
                        raise Exception(f"{parser.name}.start_requests返回值必须可迭代")

                    result_type = 1
                    for request in requests or []:
                        if isinstance(request, Request):
                            request.parser_name = request.parser_name or parser.name
                            self._request_buffer.put_request(request)
                            result_type = 1

                        elif isinstance(request, Item):
                            self._item_buffer.put_item(request)
                            result_type = 2

                            if (
                                self._item_buffer.get_items_count()
                                >= setting.ITEM_MAX_CACHED_COUNT
                            ):
                                self._item_buffer.flush()

                        elif callable(
                            request
                        ):  # callbale的request可能是更新数据库操作的函数
                            if result_type == 1:
                                self._request_buffer.put_request(request)
                            else:
                                self._item_buffer.put_item(request)

                                if (
                                    self._item_buffer.get_items_count()
                                    >= setting.ITEM_MAX_CACHED_COUNT
                                ):
                                    self._item_buffer.flush()

        self._request_buffer.flush()
        self._item_buffer.flush()

    def __get_task_state_count(self) -> _TaskStateCount:
        sql = (
            f"select {self._task_state}, count(1) from "
            f"{self._task_table}{self._task_condition_prefix_where} group by "
            f"{self._task_state}"
        )
        task_state_count = self._mysqldb.find(sql)

        return {
            "total_count": sum(count for state, count in task_state_count),
            "done_count": sum(
                count for state, count in task_state_count if state in (1, -1)
            ),
            "failed_count": sum(
                count for state, count in task_state_count if state == -1
            ),
        }

    def update_task_done_count(self) -> None:
        """按任务表的状态统计更新批次表中本批次的任务数。"""
        task_count = self.__get_task_state_count()

        # 更新批次表
        sql = (
            "update {} set done_count = {}, total_count = {}, fail_count = {}, "
            "update_time = CURRENT_TIME, is_done=0, `interval` = {}, interval_unit = "
            "'{}' where batch_date = '{}'"
        ).format(
            self._batch_record_table,
            task_count.get("done_count"),
            task_count.get("total_count"),
            task_count.get("failed_count"),
            self._batch_interval
            if self._batch_interval >= 1
            else self._batch_interval * 24,
            "day" if self._batch_interval >= 1 else "hour",
            self.batch_date,
        )
        self._mysqldb.update(sql)

    def update_is_done(self) -> None:
        """将批次表中本批次标记为已完成。"""
        sql = (
            f"update {self._batch_record_table} set is_done = 1, update_time = "
            f"CURRENT_TIME where batch_date = '{self.batch_date}' and is_done = 0"
        )
        self._mysqldb.update(sql)

    def get_todo_task_from_mysql(self) -> list[tuple]:
        """取待做的任务，并将取到的任务状态置为 2（正在做）。

        Returns:
            任务行，字段顺序与 task_keys 一致。
        """
        # TODO 分批取数据 每批最大取 1000000个，防止内存占用过大
        # 查询任务
        task_keys = ", ".join([f"`{key}`" for key in self._task_keys])
        sql = (
            f"select {task_keys} from {self._task_table} where {self._task_state} = "
            f"0{self._task_condition_prefix_and}{self._task_order_by} limit "
            f"{self._task_limit}"
        )
        tasks = self._mysqldb.find(sql)

        if tasks:
            # 更新任务状态
            for i in range(0, len(tasks), 10000):  # 10000 一批量更新
                task_ids = str(
                    tuple([task[0] for task in tasks[i : i + 10000]])
                ).replace(",)", ")")
                sql = (
                    f"update {self._task_table} set {self._task_state} = 2 where id in "
                    f"{task_ids}"
                )
                self._mysqldb.update(sql)

        return tasks

    def get_doing_task_from_mysql(self) -> list[tuple]:
        """取正在做（状态为 2）的任务。

        Returns:
            任务行，字段顺序与 task_keys 一致。
        """
        # 查询任务
        task_keys = ", ".join([f"`{key}`" for key in self._task_keys])
        sql = (
            f"select {task_keys} from {self._task_table} where {self._task_state} = "
            f"2{self._task_condition_prefix_and}{self._task_order_by} limit "
            f"{self._task_limit}"
        )
        return self._mysqldb.find(sql)

    def get_lose_task_count(self) -> int:
        """按最新批次记录计算未完成的任务数。

        Returns:
            批次记录中的总任务数减去完成数。
        """
        sql = (
            'select date_format(batch_date, "{date_format}"), total_count, done_count '
            "from {batch_record_table} order by id desc limit 1"
        ).format(
            date_format=self._date_format.replace(":%M", ":%i"),
            batch_record_table=self._batch_record_table,
        )
        batch_info = self._mysqldb.find(sql)  # (('2018-08-19', 49686, 0),)
        _batch_date, total_count, done_count = batch_info[0]
        return total_count - done_count

    def reset_lose_task_from_mysql(self) -> int | None:
        """将丢失（状态为 2）的任务重置为待做。

        Returns:
            影响的行数，执行出错时为 None。
        """
        sql = (
            f"update {self._task_table} set {self._task_state} = 0 where "
            f"{self._task_state} = 2{self._task_condition_prefix_and}"
        )
        return self._mysqldb.update(sql)

    def get_deal_speed(
        self, total_count: int, done_count: int, last_batch_date: datetime.datetime
    ) -> tuple[int, float, float, str] | None:
        """获取任务处理速度。

        Args:
            total_count: 总数量。
            done_count: 做完数量。
            last_batch_date: 批次时间。

        Returns:
            ``(deal_speed, need_time, overflow_time, calculate_speed_time)``，
            分别为处理速度（条/小时）、预计还需时间（秒）、溢出时间（秒，小于 0
            时表示提前多少秒完成）及统计速度的时间；尚无法统计速度时为 None。
        """
        now_date = datetime.datetime.now()
        if self._spider_last_done_count is None:
            self._spider_last_done_count = done_count
            self._spider_last_done_time = now_date

        elif done_count > self._spider_last_done_count:
            time_interval = (now_date - self._spider_last_done_time).total_seconds()
            deal_speed = (
                done_count - self._spider_last_done_count
            ) / time_interval  # 条/秒
            need_time = (total_count - done_count) / deal_speed  # 单位秒
            overflow_time = (
                (now_date - last_batch_date).total_seconds()
                + need_time
                - datetime.timedelta(days=self._batch_interval).total_seconds()
            )  # 溢出时间 秒
            calculate_speed_time = now_date.strftime(
                "%Y-%m-%d %H:%M:%S"
            )  # 统计速度时间

            deal_speed = int(deal_speed * 3600)  # 条/小时

            # 更新最近已做任务数及时间
            self._spider_last_done_count = done_count
            self._spider_last_done_time = now_date

            self._spider_deal_speed_cached = (
                deal_speed,
                need_time,
                overflow_time,
                calculate_speed_time,
            )

        return self._spider_deal_speed_cached

    def init_task(self) -> int | None:
        """初始化任务表中的任务，可能会重写。

        新一个批次开始时调用，将全部任务状态重置为 0（含上一批次失败的 -1）。

        Returns:
            影响的行数，执行出错时为 None。
        """
        sql = (
            f"update {self._task_table} set {self._task_state} = "
            f"0{self._task_condition_prefix_where}"
        )
        return self._mysqldb.update(sql)

    def check_batch(self, is_first_check: bool = False) -> bool | None:
        """检查批次是否完成，必要时发送进度、超时消息或开始下一批次。

        Args:
            is_first_check: 是否为首次检查。若首次检查且检查结果为批次已完成，
                则不发送批次完成消息，因为之前发送过了。

        Returns:
            True 表示本批次已完成且不开始下一批次；False 表示批次未完成或下一批次
            已开始；None 表示批次正在进行，或已到下一批次时间但重置任务表失败。
        """
        sql = (
            'select date_format(batch_date, "{date_format}"), total_count, done_count, '
            "is_done from {batch_record_table} order by id desc limit 1"
        ).format(
            date_format=self._date_format.replace(":%M", ":%i"),
            batch_record_table=self._batch_record_table,
        )
        batch_info = self._mysqldb.find(
            sql
        )  # (('批次时间', 总量, 完成量, 批次是否完成),)

        if batch_info:
            batch_date, total_count, done_count, is_done = batch_info[0]

            now_date = datetime.datetime.now()
            last_batch_date = datetime.datetime.strptime(batch_date, self._date_format)
            time_difference = now_date - last_batch_date

            if total_count == done_count and time_difference < datetime.timedelta(
                days=self._batch_interval
            ):  # 若在本批次内，再次检查任务表是否有新增任务
                # # 改成查询任务表 看是否真的没任务了，因为batch_record表里边的数量可能
                # 没来得及更新
                task_count = self.__get_task_state_count()

                total_count = task_count.get("total_count")
                done_count = task_count.get("done_count")

            if total_count == done_count:
                if not is_done:
                    # 检查相关联的爬虫是否完成
                    related_spider_is_done = self.related_spider_is_done()
                    if related_spider_is_done is False:
                        related = (
                            self._related_batch_record or self._related_task_tables
                        )
                        msg = (
                            f"《{self._batch_name}》本批次未完成, 正在等待依赖爬虫 "
                            f"{related} 结束. 批次时间 {batch_date} 批次进度 "
                            f"{done_count}/{total_count}"
                        )
                        log.info(msg)
                        # 检查是否超时 超时发出报警
                        if time_difference >= datetime.timedelta(
                            days=self._batch_interval
                        ):  # 已经超时
                            self.send_msg(
                                msg,
                                level="warning",
                                message_prefix=(
                                    f"《{self._batch_name}》本批次未完成, "
                                    f"正在等待依赖爬虫 {related} 结束"
                                ),
                            )
                            self._batch_timeout = True

                        return False

                    self.update_is_done()

                msg = (
                    f"《{self._batch_name}》本批次完成 批次时间 {batch_date} 共处理 "
                    f"{done_count} 条任务"
                )
                log.info(msg)
                if not is_first_check:
                    if (
                        self._batch_timeout
                    ):  # 之前报警过已超时，现在已完成，以同级别发出恢复消息
                        self._batch_timeout = False
                        self.send_msg(msg, level="warning")
                    else:
                        self.send_msg(msg, level="info")

                # 判断下一批次是否到
                if time_difference >= datetime.timedelta(days=self._batch_interval):
                    if not is_first_check and not self._auto_start_next_batch:
                        return True  # 下一批次不开始。因为设置了不自动开始下一批次

                    msg = f"《{self._batch_name}》下一批次开始"
                    log.info(msg)
                    self.send_msg(msg, level="info")

                    # 初始化任务表状态
                    # 更新失败返回False 其他返回True/None
                    if not tools.is_false_like(self.init_task()):
                        # 初始化属性
                        self.init_batch_property()

                        # 有可能插入不成功，但是任务表已经重置了，
                        # 不过由于当前时间为下一批次的时间，
                        # 检查批次是否结束时不会检查任务表，所以下次执行时仍然会重置
                        is_success = self.record_batch()
                        if is_success:
                            # 看是否有等待任务的worker，若有则需要等会再下发任务，
                            # 防止work批次时间没来得及更新
                            if self.have_alive_spider():
                                log.info(
                                    "插入新批次记录成功，"
                                    "检测到有爬虫进程在等待任务，"
                                    "本批任务1分钟后开始下发, "
                                    "防止爬虫端缓存的批次时间没来得及更新"
                                )
                                tools.delay_time(60)
                            else:
                                log.info("插入新批次记录成功")

                            return False  # 下一批次开始

                        # 下一批次不开始。先不派发任务，因为批次表新批次插入失败了，
                        # 需要插入成功后再派发任务
                        return True

                else:
                    log.info("《%s》下次批次时间未到", self._batch_name)
                    if not is_first_check:
                        self.send_msg(
                            f"《{self._batch_name}》下次批次时间未到", level="info"
                        )
                    return True

            else:
                if time_difference >= datetime.timedelta(
                    days=self._batch_interval
                ):  # 已经超时
                    time_out = time_difference - datetime.timedelta(
                        days=self._batch_interval
                    )
                    time_out_pretty = tools.format_seconds(time_out.total_seconds())

                    msg = (
                        f"《{self._batch_name}》本批次已超时{time_out_pretty} 批次时间 "
                        f"{batch_date}, 批次进度 {done_count}/{total_count}"
                    )
                    if self._batch_interval >= 1:
                        msg += f", 期望时间{self._batch_interval}天"
                    else:
                        msg += f", 期望时间{self._batch_interval * 24}小时"

                    result = self.get_deal_speed(
                        total_count=total_count,
                        done_count=done_count,
                        last_batch_date=last_batch_date,
                    )
                    if result:
                        (
                            deal_speed,
                            need_time,
                            overflow_time,
                            calculate_speed_time,
                        ) = result
                        msg += (
                            f", 任务处理速度于{calculate_speed_time}统计, 约 "
                            f"{deal_speed}条/小时, 预计还需 "
                            f"{tools.format_seconds(need_time)}"
                        )

                        if overflow_time > 0:
                            msg += (
                                ", 该批次预计总超时 "
                                f"{tools.format_seconds(overflow_time)}, 请及时处理"
                            )

                    log.info(msg)
                    self.send_msg(
                        msg,
                        level="warning",
                        message_prefix=f"《{self._batch_name}》批次超时",
                    )
                    self._batch_timeout = True

                else:  # 未超时
                    remaining_time = (
                        datetime.timedelta(days=self._batch_interval) - time_difference
                    )
                    remaining_time_pretty = tools.format_seconds(
                        remaining_time.total_seconds()
                    )

                    if self._batch_interval >= 1:
                        msg = (
                            f"《{self._batch_name}》本批次正在进行, 批次时间 "
                            f"{batch_date}, 批次进度 {done_count}/{total_count}, "
                            f"期望时间{self._batch_interval}天, "
                            f"剩余{remaining_time_pretty}"
                        )
                    else:
                        msg = (
                            f"《{self._batch_name}》本批次正在进行, 批次时间 "
                            f"{batch_date}, 批次进度 {done_count}/{total_count}, "
                            f"期望时间{self._batch_interval * 24}小时, "
                            f"剩余{remaining_time_pretty}"
                        )

                    result = self.get_deal_speed(
                        total_count=total_count,
                        done_count=done_count,
                        last_batch_date=last_batch_date,
                    )
                    if result:
                        (
                            deal_speed,
                            need_time,
                            overflow_time,
                            calculate_speed_time,
                        ) = result
                        msg += (
                            f", 任务处理速度于{calculate_speed_time}统计, 约 "
                            f"{deal_speed}条/小时, 预计还需 "
                            f"{tools.format_seconds(need_time)}"
                        )

                        if overflow_time > 0:
                            msg += (
                                ", 该批次可能会超时 "
                                f"{tools.format_seconds(overflow_time)}, 请及时处理"
                            )
                            # 发送警报
                            self.send_msg(
                                msg,
                                level="info",
                                message_prefix=f"《{self._batch_name}》批次可能超时",
                            )
                            self._batch_timeout = True

                        elif overflow_time < 0:
                            msg += (
                                ", 该批次预计提前 "
                                f"{tools.format_seconds(-overflow_time)} 完成"
                            )

                    log.info(msg)

        else:
            # 插入batch_date
            self.record_batch()

            # 初始化任务表状态 可能有产生任务的代码
            self.init_task()

            return False
        return None

    def related_spider_is_done(self) -> bool:
        """检查相关联的爬虫是否跑完。

        Returns:
            相关联的 redis 任务表仍存在，或相关联的批次未完成时为 False，否则为
            True；相关联的批次表无批次信息时视为已完成。
        """
        for related_redis_task_table in self._related_task_tables:
            if self._redisdb.exists_key(related_redis_task_table):
                return False

        if self._related_batch_record:
            sql = (
                f"select is_done from {self._related_batch_record} order by id desc "
                "limit 1"
            )
            is_done = self._mysqldb.find(sql)
            is_done = is_done[0][0] if is_done else None

            if is_done is None:
                log.warning("相关联的批次表不存在或无批次信息")
                return True

            if not is_done:
                return False

        return True

    def record_batch(self) -> int | None:
        """在批次记录表中插入新批次，成功后更新批次时间并触发爬虫开始。

        Returns:
            插入影响的行数，1 为成功；执行出错时为 None。
        """
        # 查询总任务数
        sql = (
            "select count(1) from "
            f"{self._task_table}{self._task_condition_prefix_where}"
        )
        total_task_count = self._mysqldb.find(sql)[0][0]

        batch_date = tools.get_current_date(self._date_format)

        sql = (
            "insert into {} (batch_date, done_count, total_count, `interval`, "
            "interval_unit, create_time) values ('{}', {}, {}, {}, '{}', CURRENT_TIME)"
        ).format(
            self._batch_record_table,
            batch_date,
            0,
            total_task_count,
            self._batch_interval
            if self._batch_interval >= 1
            else self._batch_interval * 24,
            "day" if self._batch_interval >= 1 else "hour",
        )

        affect_count = self._mysqldb.add(sql)  # None / 0 / 1 (1 为成功)
        if affect_count:
            # 重置批次日期
            self._batch_date_cache = batch_date
            # 重新刷下self.batch_date 中的 os.environ.get('batch_date')
            # 否则日期还停留在上一个批次
            os.environ["batch_date"] = self._batch_date_cache

            # 爬虫开始
            self.spider_begin()
        else:
            log.error("插入新批次失败")

        return affect_count

    # -------- 批次结束逻辑 ------------

    def task_is_done(self) -> bool | int:
        """检查任务是否做完，同时更新批次时间。

        该检查不能挂，挂了批次时间就不更新了。批次表标记已完成时，会加锁再查询
        任务表中是否仍有待做或正在做的任务。

        Returns:
            真值表示做完，假值表示未做完；批次表标记已完成且任务表无未完成任务
            时，返回批次表中的 is_done 值。

        Raises:
            Exception: 查询批次信息失败。
        """
        is_done = False

        # 查看批次记录表任务状态
        sql = (
            'select date_format(batch_date, "{date_format}"), total_count, done_count, '
            "is_done from {batch_record_table} order by id desc limit 1"
        ).format(
            date_format=self._date_format.replace(":%M", ":%i"),
            batch_record_table=self._batch_record_table,
        )

        batch_info = self._mysqldb.find(sql)
        if batch_info is None:
            raise Exception("查询批次信息失败")

        if batch_info:
            # 更新 self._batch_date_cache，
            # 防止新批次已经开始了，但 self._batch_date_cache 还是原来的批次时间
            self._batch_date_cache, total_count, done_count, is_done = batch_info[0]

            log.info(
                "《%s》 批次时间%s 批次进度 %s/%s 完成状态 %d",
                self._batch_name,
                self._batch_date_cache,
                done_count,
                total_count,
                is_done,
            )
            os.environ["batch_date"] = (
                self._batch_date_cache
            )  # 更新BatchParser里边的批次时间

        if is_done:  # 检查任务表中是否有没做的任务 若有则is_done 为 False
            # 比较耗时 加锁防止多进程同时查询
            with RedisLock(key=self._spider_name) as lock:
                if lock.locked:
                    log.info("批次表标记已完成，正在检查任务表是否有未完成的任务")

                    sql = (
                        f"select 1 from {self._task_table} where ({self._task_state} = "
                        f"0 or {self._task_state}=2){self._task_condition_prefix_and} "
                        "limit 1"
                    )
                    tasks = self._mysqldb.find(sql)  # [(1,)]  / []
                    if tasks:
                        log.info("检测到任务表中有未完成任务，等待任务下发")
                        is_done = False

                        # 更新batch_record 表的is_done 状态，减少查询任务表的次数
                        sql = (
                            f"update {self._batch_record_table} set is_done = 0 where "
                            f'batch_date = "{self._batch_date_cache}"'
                        )
                        self._mysqldb.update(sql)

                    else:
                        log.info("任务表中任务均已完成，爬虫结束")
                else:
                    log.info(
                        "批次表标记已完成，其他爬虫进程正在检查任务表是否有未完成的"
                        "任务，本进程跳过检查，继续等待"
                    )

                    is_done = False

        return is_done

    def run(self) -> None:
        """启动爬虫，定期检查 mysql 中的任务是否做完，做完后停止。"""
        try:
            self.create_batch_record_table()

            if not self._parsers:  # 不是add_parser 模式
                self._parsers.append(self)

            self._start()

            while True:
                try:
                    # redis全部的任务已经做完 并且mysql中的任务已经做完
                    # （检查各个线程all_thread_is_done，防止任务没做完，就更新任务状态，
                    # 导致程序结束的情况）
                    if self._stop_spider or (
                        self.task_is_done() and self.all_thread_is_done()
                    ):
                        if not self._is_notify_end:
                            self.spider_end()
                            self._is_notify_end = True

                        if not self._keep_alive:
                            self._stop_all_thread()
                            break
                    else:
                        self._is_notify_end = False

                    self.check_task_status()

                except Exception as e:
                    log.exception(e)

                tools.delay_time(10)  # 10秒钟检查一次爬虫状态

        except Exception as e:
            msg = f"《{self._batch_name}》主线程异常 爬虫结束 exception: {e}"
            log.error(msg)
            self.send_msg(
                msg, level="error", message_prefix=f"《{self._batch_name}》爬虫异常结束"
            )

            os._exit(137)  # 使退出码为35072 方便爬虫管理器重启

    @classmethod
    def to_DebugBatchSpider(cls, *args: Any, **kwargs: Any) -> DebugBatchSpider:
        """以当前类为父类创建 DebugBatchSpider 实例。

        Args:
            *args: 透传给 DebugBatchSpider 的位置参数。
            **kwargs: 透传给 DebugBatchSpider 的关键字参数。

        Returns:
            继承自当前类的 DebugBatchSpider 实例。
        """
        # DebugBatchSpider 继承 cls
        DebugBatchSpider.__bases__ = (cls,)
        DebugBatchSpider.__name__ = cls.__name__
        return DebugBatchSpider(*args, **kwargs)


class DebugBatchSpider(BatchSpider):
    """Debug 批次爬虫，默认不更新任务状态且数据不入库，仅用于调试。"""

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

    def __init__(
        self,
        task_id: int | str | None = None,
        task: Sequence[object] | None = None,
        save_to_db: bool = False,
        update_task: bool = False,
        *args: Any,
        **kwargs: Any,
    ) -> None:
        """初始化 Debug 批次爬虫。

        Args:
            task_id: 任务 id。
            task: 任务行，字段顺序与 task_keys 一致；task 与 task_id 二者选一即可。
            save_to_db: 数据是否入库，默认否。
            update_task: 是否更新任务，默认否。
            *args: 透传给 BatchSpider 的位置参数。
            **kwargs: 透传给 BatchSpider 的关键字参数，必须包含 redis_key。

        Raises:
            Exception: task 与 task_id 同时为空。
        """
        warnings.warn(
            "您正处于debug模式下，该模式下不会更新任务状态及数据入库，仅用于调试。"
            "正式发布前请更改为正常模式",
            category=Warning,
            stacklevel=2,
        )

        if not task and not task_id:
            raise Exception("task_id 与 task 不能同时为null")

        kwargs["redis_key"] = kwargs["redis_key"] + "_debug"
        self._save_to_db = save_to_db

        super().__init__(*args, **kwargs)

        self._task_id = task_id
        self._task = task
        self._update_task = update_task

    def _custom_setting(self) -> dict[str, Any]:
        """在爬虫自身的自定义配置上叠加调试配置，不入库时改用控制台 pipeline。"""
        custom_setting = {
            **super()._custom_setting(),
            **self.__debug_custom_setting__,
        }
        if not self._save_to_db:
            custom_setting["ITEM_PIPELINES"] = [CONSOLE_PIPELINE_PATH]
        return custom_setting

    def start_monitor_task(self) -> None:
        """派发指定的单个任务。

        Raises:
            Exception: 按 task_id 未查到任务。
        """
        if not self._parsers:  # 不是多模版模式， 将自己注入到parsers，自己为模版
            self._is_more_parsers = False
            self._parsers.append(self)

        elif len(self._parsers) <= 1:
            self._is_more_parsers = False

        if self._task:
            self.distribute_task([self._task])
        else:
            tasks = self.get_todo_task_from_mysql()
            if not tasks:
                raise Exception(
                    f"未获取到任务 请检查 task_id: {self._task_id} 是否存在"
                )
            self.distribute_task(tasks)

        os.environ.setdefault("batch_date", "1970-00-00")
        log.debug("下发任务完毕")

    def get_todo_task_from_mysql(self) -> list[tuple]:
        """按 task_id 查询任务。

        Returns:
            查询到的任务行，未查到时为空列表。
        """
        # 查询任务
        task_keys = ", ".join([f"`{key}`" for key in self._task_keys])
        sql = f"select {task_keys} from {self._task_table} where id={self._task_id}"
        return self._mysqldb.find(sql)

    def save_cached(self, request: Request, response: Response, table: str) -> None:
        """Debug 模式不缓存响应。"""

    def update_task_state(
        self, task_id: int | str, state: int = 1, *args: Any, **kwargs: Any
    ) -> None:
        """仅在 update_task 为真时更新任务状态。

        做完每个任务时代码逻辑中要主动调用，调用方法为
        ``yield lambda : self.update_task_state(task_id, state)``。

        Args:
            task_id: 任务 id。
            state: 任务状态。
            *args: 兼容参数，不使用。
            **kwargs: 需要一并更新的其他字段。
        """
        if self._update_task:
            super().update_task_state(task_id, state, **kwargs)

    def update_task_batch(
        self, task_id: int | str, state: int = 1, *args: Any, **kwargs: Any
    ) -> UpdateItem | None:
        """仅在 update_task 为真时生成批量更新任务状态的 UpdateItem。

        多处调用时更新的字段必须一致；需要写成 ``yield update_task_batch(...)``，
        否则不会更新。

        Args:
            task_id: 任务 id。
            state: 任务状态。
            *args: 兼容参数，不使用。
            **kwargs: 需要一并更新的其他字段。

        Returns:
            更新任务的 UpdateItem；不更新任务时为 None。
        """
        if self._update_task:
            kwargs["id"] = task_id
            kwargs[self._task_state] = state

            update_item = UpdateItem(**kwargs)
            update_item.table_name = self._task_table
            update_item.name_underline = self._task_table + "_item"

            return update_item
        return None

    def run(self) -> None:
        """派发任务并等待全部线程结束后清理 Redis。"""
        self.start_monitor_task()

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
