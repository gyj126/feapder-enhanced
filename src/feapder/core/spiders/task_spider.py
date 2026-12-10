"""任务爬虫。

Created on 2020/4/22 12:06 AM
@author: Boris
@email: boris_liu@foxmail.com
"""

from __future__ import annotations

import os
import time
import warnings
from collections.abc import Iterable
from typing import TYPE_CHECKING, Any, ClassVar

import feapder.setting as setting
import feapder.utils.tools as tools
from feapder.core.base_parser import TaskParser
from feapder.core.scheduler import Scheduler
from feapder.db.mysqldb import MysqlDB
from feapder.db.redisdb import RedisDB
from feapder.network.item import Item, UpdateItem
from feapder.network.request import Request
from feapder.utils.log import log
from feapder.utils.perfect_dict import PerfectDict

if TYPE_CHECKING:
    from collections.abc import Callable

    from feapder.network.response import Response

CONSOLE_PIPELINE_PATH = "feapder.pipelines.console_pipeline.ConsolePipeline"


class TaskSpider(TaskParser, Scheduler):
    """任务爬虫，从 mysql 任务表或 redis 种子表取任务并下发。"""

    def __init__(
        self,
        redis_key: str,
        task_table: str,
        task_table_type: str = "mysql",
        task_keys: list[str] | None = None,
        task_state: str = "state",
        min_task_count: int = 1000,
        check_task_interval: float = 5,
        task_limit: int = 1000,
        related_redis_key: str | None = None,
        related_batch_record: str | None = None,
        task_condition: str = "",
        task_order_by: str = "",
        thread_count: int | None = None,
        begin_callback: Callable[[], object] | None = None,
        end_callback: Callable[[], object] | None = None,
        delete_keys: tuple[str, ...] | list[str] | str | bool = (),
        keep_alive: bool | None = None,
        batch_interval: float = 0,
        use_mysql: bool = True,
        **kwargs: Any,
    ) -> None:
        """初始化任务爬虫。

        必要条件：需要指定任务表，可以是 redis 表或者 mysql 表作为任务种子。

        - redis 任务种子表：zset 类型，值为 ``{"xxx":xxx, "xxx2":"xxx2"}``；若为
          集成模式，需指定 parser_name 字段，如
          ``{"xxx":xxx, "xxx2":"xxx2", "parser_name":"TestTaskSpider"}``。
        - mysql 任务表：任务表中必须有 id 及任务状态字段（如 state），其他字段可
          根据爬虫需要的参数自行扩充。若为集成模式，需指定 parser_name 字段。
          参考建表语句如下::

            CREATE TABLE `table_name` (
              `id` int(11) NOT NULL AUTO_INCREMENT,
              `param` varchar(1000) DEFAULT NULL COMMENT '爬虫需要的抓取数据需要的参数',
              `state` int(11) DEFAULT NULL COMMENT '任务状态',
              `parser_name` varchar(255) DEFAULT NULL COMMENT '任务解析器的脚本类名',
              PRIMARY KEY (`id`),
              UNIQUE KEY `nui` (`param`) USING BTREE,
              -- 调度字段，框架会反复 where state=0/2，任务表较大时建议加索引
              KEY `idx_state` (`state`)
            ) ENGINE=InnoDB AUTO_INCREMENT=1 DEFAULT CHARSET=utf8;

        Args:
            redis_key: 任务等数据存放在 redis 中的 key 前缀。
            task_table: mysql 中的任务表，或 redis 中存放任务种子的 key（zset
                类型）。
            task_table_type: 任务表类型，支持 redis、mysql。
            task_keys: 需要获取的任务字段列表，mysql 任务表必填。如需指定解析的
                parser，则需将 parser_name 字段取出来。
            task_state: mysql 中任务表的任务状态字段。
            min_task_count: redis 中最少任务数，少于这个数量会从种子表中取任务。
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
            thread_count: 线程数，默认为配置文件中的线程数。
            begin_callback: 爬虫开始回调函数。
            end_callback: 爬虫结束回调函数。
            delete_keys: 爬虫启动时删除的 key，类型为元组、bool 或字符串，支持
                正则；常用于清空任务队列，否则重启时会断点续爬。
            keep_alive: 爬虫是否常驻，默认否。
            batch_interval: 抓取时间间隔，默认为 0，以天为单位。多次启动时，只有
                当前时间与第一次抓取结束的时间间隔大于指定的时间间隔时，爬虫才启动。
            use_mysql: 是否使用 mysql 数据库。
            **kwargs: 透传给 Scheduler 的其他参数。

        Raises:
            Exception: mysql 任务表未指定 task_keys。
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
        self._mysqldb = MysqlDB() if use_mysql else None

        self._task_table: str = task_table  # mysql中的任务表
        self._task_keys = task_keys  # 需要获取的任务字段
        self._task_table_type = task_table_type

        if self._task_table_type == "mysql" and not self._task_keys:
            raise Exception("需指定任务字段 使用task_keys")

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

        self._is_more_parsers = True  # 多模版类爬虫
        self.reset_task()

    def add_parser(self, parser: type[TaskParser], **kwargs: Any) -> None:
        """实例化任务 parser 并加入调度。

        Args:
            parser: TaskParser 子类。
            **kwargs: 透传给 parser 构造函数的其他参数。
        """
        parser = parser(
            self._task_table,
            self._task_state,
            self._mysqldb,
            **kwargs,
        )  # parser 实例化
        self._parsers.append(parser)

    def start_monitor_task(self) -> None:
        """监控任务状态，从种子表向 redis 补充任务。

        任务均已做完、没有其他存活的爬虫且相关联的爬虫已结束时退出循环；常驻
        爬虫则一直等待新任务。
        """
        if not self._parsers:  # 不是多模版模式， 将自己注入到parsers，自己为模版
            self._is_more_parsers = False
            self._parsers.append(self)

        elif len(self._parsers) <= 1:
            self._is_more_parsers = False

        # 添加任务
        for parser in self._parsers:
            parser.add_task()

        while True:
            try:
                # 检查redis中是否有任务 任务小于_min_task_count 则从mysql中取
                tab_requests = setting.TAB_REQUESTS.format(redis_key=self._redis_key)
                todo_task_count = self._redisdb.zget_count(tab_requests)

                tasks = []
                if todo_task_count < self._min_task_count:
                    tasks = self.get_task(todo_task_count)
                    if not tasks and not todo_task_count:
                        if self._keep_alive:
                            log.info("任务均已做完，爬虫常驻, 等待新任务")
                            time.sleep(self._check_task_interval)
                            continue
                        if self.have_alive_spider():
                            log.info("任务均已做完，但还有爬虫在运行，等待爬虫结束")
                            time.sleep(self._check_task_interval)
                            continue
                        if not self.related_spider_is_done():
                            continue
                        log.info("任务均已做完，爬虫结束")
                        break

                else:
                    log.info(
                        "redis 中尚有%s条积压任务，暂时不派发新任务", todo_task_count
                    )

                if not tasks:
                    if todo_task_count >= self._min_task_count:
                        # log.info('任务正在进行 redis中剩余任务 %s' % todo_task_count)
                        pass
                    else:
                        log.info("无待做种子 redis中剩余任务 %s", todo_task_count)
                else:
                    # make start requests
                    self.distribute_task(tasks)
                    log.info("添加任务到redis成功 共%s条", len(tasks))

            except Exception as e:
                log.exception(e)

            time.sleep(self._check_task_interval)

    def get_task(self, todo_task_count: int) -> list[tuple] | list[dict]:
        """从种子表获取任务。

        mysql 种子表中待做任务为空且 redis 中也无任务时，会取回丢失（状态为 2）
        的任务。

        Args:
            todo_task_count: redis 里剩余的任务数。

        Returns:
            mysql 任务行（字段顺序与 task_keys 一致）或 redis 种子字典。

        Raises:
            Exception: task_table_type 不是 mysql 或 redis。
        """
        tasks = []
        if self._task_table_type == "mysql":
            # 从mysql中取任务
            log.info("redis 中剩余任务%s 数量过小 从mysql中取任务追加", todo_task_count)
            tasks = self.get_todo_task_from_mysql()
            # 状态为0的任务已经做完，需要检查状态为2的任务是否丢失；
            # redis 中无待做任务，此时mysql中状态为2的任务为丢失任务。需重新做
            if not tasks and todo_task_count == 0:
                log.info("无待做任务，尝试取丢失的任务")
                tasks = self.get_doing_task_from_mysql()
        elif self._task_table_type == "redis":
            log.info(
                "redis 中剩余任务%s 数量过小 从redis种子任务表中取任务追加",
                todo_task_count,
            )
            tasks = self.get_task_from_redis()
        else:
            raise Exception(
                "task_table_type expect mysql or redis，bug got "
                f"{self._task_table_type}"
            )

        return tasks

    def distribute_task(self, tasks: Iterable[tuple | dict]) -> None:
        """将任务交给 parser 的 start_requests 生成请求，并写入缓冲。

        Args:
            tasks: 任务，mysql 任务行（字段顺序与 task_keys 一致）或字典。

        Raises:
            Exception: start_requests 的返回值不可迭代。
            TypeError: 多模版模式下 start_requests 产出了不支持的类型。
        """
        if self._is_more_parsers:  # 为多模版类爬虫，需要下发指定的parser
            for task in tasks:
                for parser in self._parsers:  # 寻找task对应的parser
                    if parser.name in task:
                        if isinstance(task, dict):
                            task = PerfectDict(_dict=task)
                        else:
                            task = PerfectDict(
                                _dict=dict(zip(self._task_keys, task)),
                                _values=list(task),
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
                    if isinstance(task, dict):
                        task = PerfectDict(_dict=task)
                    else:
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

    def get_task_from_redis(self) -> list[dict]:
        """从 redis 种子表中弹出任务。

        Returns:
            解析后的种子字典。
        """
        tasks = self._redisdb.zget(self._task_table, count=self._task_limit)
        return [eval(task) for task in tasks]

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
        """统计丢失（状态为 2）的任务数。

        Returns:
            状态为 2 的任务数。
        """
        sql = (
            f"select count(1) from {self._task_table} where {self._task_state} = "
            f"2{self._task_condition_prefix_and}"
        )
        return self._mysqldb.find(sql)[0][0]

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

    def related_spider_is_done(self) -> bool:
        """检查相关联的爬虫是否跑完。

        Returns:
            相关联的 redis 任务表仍存在，或相关联的批次未完成时为 False，否则为
            True；相关联的批次表无批次信息时视为已完成。
        """
        for related_redis_task_table in self._related_task_tables:
            if self._redisdb.exists_key(related_redis_task_table):
                log.info("依赖的爬虫还未结束，任务表为：%s", related_redis_task_table)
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
                log.info("依赖的爬虫还未结束，批次表为：%s", self._related_batch_record)
                return False

        return True

    # -------- 批次结束逻辑 ------------

    def task_is_done(self) -> bool:
        """检查种子表中的任务是否做完。

        Returns:
            做完为 True，未做完为 False。

        Raises:
            Exception: task_table_type 不是 mysql 或 redis。
        """
        is_done = False
        if self._task_table_type == "mysql":
            sql = (
                f"select 1 from {self._task_table} where ({self._task_state} = 0 or "
                f"{self._task_state}=2){self._task_condition_prefix_and} limit 1"
            )
            count = self._mysqldb.find(sql)  # [(1,)]  / []
        elif self._task_table_type == "redis":
            count = self._redisdb.zget_count(self._task_table)
        else:
            raise Exception(
                "task_table_type expect mysql or redis，bug got "
                f"{self._task_table_type}"
            )

        if not count:
            log.info("种子表中任务均已完成")
            is_done = True

        return is_done

    def run(self) -> None:
        """启动爬虫，定期检查种子表中的任务是否做完，做完后停止。"""
        try:
            if not self.is_reach_next_spider_time():
                return

            if not self._parsers:  # 不是add_parser 模式
                self._parsers.append(self)

            self._start()

            while True:
                try:
                    if self._stop_spider or (
                        self.all_thread_is_done()
                        and self.task_is_done()
                        and self.related_spider_is_done()
                    ):
                        # redis全部的任务已经做完 并且mysql中的任务已经做完
                        # （检查各个线程all_thread_is_done，
                        # 防止任务没做完，就更新任务状态，导致程序结束的情况）
                        if not self._is_notify_end:
                            self.spider_end()
                            self._is_notify_end = True

                        if not self._keep_alive:
                            self._stop_all_thread()
                            break
                        log.info("常驻爬虫，等待新任务")
                    else:
                        self._is_notify_end = False

                    self.check_task_status()

                except Exception as e:
                    log.exception(e)

                tools.delay_time(10)  # 10秒钟检查一次爬虫状态

        except Exception as e:
            msg = f"《{self.name}》主线程异常 爬虫结束 exception: {e}"
            log.error(msg)
            self.send_msg(
                msg, level="error", message_prefix=f"《{self.name}》爬虫异常结束"
            )

            os._exit(137)  # 使退出码为35072 方便爬虫管理器重启

    @classmethod
    def to_DebugTaskSpider(cls, *args: Any, **kwargs: Any) -> DebugTaskSpider:
        """以当前类为父类创建 DebugTaskSpider 实例。

        Args:
            *args: 透传给 DebugTaskSpider 的位置参数。
            **kwargs: 透传给 DebugTaskSpider 的关键字参数。

        Returns:
            继承自当前类的 DebugTaskSpider 实例。
        """
        # DebugBatchSpider 继承 cls
        DebugTaskSpider.__bases__ = (cls,)
        DebugTaskSpider.__name__ = cls.__name__
        return DebugTaskSpider(*args, **kwargs)


class DebugTaskSpider(TaskSpider):
    """Debug 任务爬虫，默认不更新任务状态且数据不入库，仅用于调试。"""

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
        task: tuple | dict | None = None,
        save_to_db: bool = False,
        update_task: bool = False,
        *args: Any,
        **kwargs: Any,
    ) -> None:
        """初始化 Debug 任务爬虫。

        Args:
            task_id: 任务 id。
            task: 任务，task 与 task_id 二者选一即可，如 task = {"url":""}。
            save_to_db: 数据是否入库，默认否。
            update_task: 是否更新任务，默认否。
            *args: 透传给 TaskSpider 的位置参数。
            **kwargs: 透传给 TaskSpider 的关键字参数，必须包含 redis_key。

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
            raise Exception("task_id 与 task 不能同时为空")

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
