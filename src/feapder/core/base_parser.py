"""parser 的基类。

Created on 2018-07-25 11:41:57
@author: Boris
@email:  boris_liu@foxmail.com
"""

from __future__ import annotations

import os
from collections.abc import Callable, Iterable
from typing import TYPE_CHECKING

import feapder.utils.tools as tools
from feapder.db.mysqldb import MysqlDB
from feapder.network.item import UpdateItem
from feapder.network.request import Request
from feapder.network.response import Response
from feapder.utils.log import log
from feapder.utils.perfect_dict import PerfectDict

if TYPE_CHECKING:
    from feapder.network.item import Item


class BaseParser:
    """parser 基类，定义请求下载、校验、解析及异常处理的各个钩子。"""

    def start_requests(self) -> Iterable[Request | Item | Callable[[], object]] | None:
        """生成初始任务。

        Returns:
            可迭代的 Request、Item 或无参回调，通常写成 ``yield Request(...)``。
        """

    def download_midware(
        self, request: Request
    ) -> Request | tuple[Request, Response] | None:
        """下载中间件，可修改请求的参数，或自定义下载。

        Args:
            request: 待下载的请求。

        Returns:
            修改后的 request；自定义下载时返回 ``(request, response)``；
            返回 None 时使用原始请求下载。
        """

    def validate(self, request: Request, response: Response) -> bool | None:
        """校验 response 是否正确。

        若函数内抛出异常，则重试请求；若返回 True 或 None，则进入解析函数；
        若返回 False，则丢弃当前请求，并调用 failed_request 回调
        （request.is_abandoned=True）。

        可通过 request.callback_name 区分不同的回调函数，编写不同的校验逻辑。
        响应性质差异较大时（如接口 JSON 与文件二进制流），更推荐在请求上传
        ``Request(validate=你的方法)``，让各自的校验逻辑分离，本方法作为未指定
        时的兜底。

        Args:
            request: 请求。
            response: 响应。

        Returns:
            True / None 表示校验通过，False 表示丢弃请求。
        """

    def parse(
        self, request: Request, response: Response | None
    ) -> Iterable[Request | Item | Callable[[], object] | None] | None:
        """默认的解析函数。

        Args:
            request: 请求。
            response: 响应；``request.auto_request`` 为 False 时为 None。

        Returns:
            可迭代的 Request、Item 或无参回调，其中的 None 会被忽略。
        """

    def exception_request(
        self, request: Request, response: Response | None, e: Exception
    ) -> Iterable[Request | Callable[[], object]] | None:
        """处理下载或解析时出现异常的请求。

        Args:
            request: 出现异常的请求。
            response: 响应；下载失败时为 None。
            e: 异常。

        Returns:
            可迭代的 request 或回调；返回 None 时重试原请求。
        """

    def failed_request(
        self, request: Request, response: Response | None, e: Exception
    ) -> Iterable[Request | Item | Callable[[], object] | None] | None:
        """失败请求回调（超过最大重试次数或 validate 返回 False）。

        可返回修改后的 request；若不返回 request，则将传进来的 request 直接
        存入 redis 的 failed 表，否则将修改后的 request 存入 failed 表。
        AirSpider 无 failed 表，只有新 request 会入队，返回的 item /
        callback 会入库。

        Args:
            request: 失败的请求。
            response: 响应；下载失败时为 None。
            e: 异常。

        Returns:
            可迭代的 request、item 或回调，其中的 None 会被忽略。
        """

    def start_callback(self) -> None:
        """程序开始的回调。"""

    def end_callback(self) -> None:
        """程序结束的回调。"""

    @property
    def name(self) -> str:
        """当前 parser 的名称，即类名。"""
        return self.__class__.__name__

    def close(self) -> None:
        """关闭 parser，释放资源。"""


class TaskParser(BaseParser):
    """任务爬虫的 parser，从 mysql 任务表中获取任务。"""

    def __init__(
        self, task_table: str, task_state: str, mysqldb: MysqlDB | None = None
    ) -> None:
        """初始化任务 parser。

        Args:
            task_table: mysql 中的任务表。
            task_state: mysql 中任务表的 state 字段名。
            mysqldb: mysql 连接，默认新建。
        """
        self._mysqldb = mysqldb or MysqlDB()  # mysqldb

        self._task_state = task_state  # mysql中任务表的state字段名
        self._task_table = task_table  # mysql中的任务表

    def add_task(self) -> None:
        """添加任务，每次启动 start_monitor 都会调用，且在 init_task 之前调用。"""

    def _claim_tasks(self, tasks: list[tuple], task_keys: list[str]) -> None:
        """仅领取待做任务。部分成功时留给已有的处理中任务回收流程。"""
        if not tasks:
            return
        id_index = task_keys.index("id")
        for offset in range(0, len(tasks), 10000):
            batch = tasks[offset : offset + 10000]
            ids = tools.list2str(row[id_index] for row in batch)
            sql = (
                f"update {self._task_table} set {self._task_state} = 2 "
                f"where id in {ids} and {self._task_state} = 0"
            )
            affected = self._mysqldb.update(sql)
            # 影响行数无法指出哪些行属于本次领取，不能派发查询得到的整批。
            if affected != len(batch):
                raise RuntimeError(
                    f"任务表 {self._task_table} 领取未确认，"
                    f"期望 {len(batch)} 行，实际 {affected} 行"
                )

    def start_requests(  # ty: ignore[incompatible-method-override] 任务爬虫必须把任务传给 start_requests
        self, task: PerfectDict
    ) -> Iterable[Request | Item | Callable[[], object] | None] | None:
        """根据任务生成请求。

        Args:
            task: 任务信息。

        Returns:
            可迭代的 Request、Item 或无参回调，其中的 None 会被忽略。
        """

    def update_task_state(
        self, task_id: int | str, state: int = 1, **kwargs: object
    ) -> None:
        """更新任务表中的任务状态，做完每个任务时代码逻辑中要主动调用，可能会重写。

        调用方法为 ``yield lambda : self.update_task_state(task_id, state)``。

        Args:
            task_id: 任务 id。
            state: 任务状态。
            **kwargs: 需一并更新的其他字段。
        """
        kwargs[self._task_state] = state

        sql = tools.make_update_sql(
            self._task_table, kwargs, condition=f"id = {task_id}"
        )

        affect_count = self._mysqldb.update(sql)
        if affect_count is None:
            log.error("置任务%s状态失败，数据库执行异常 sql=%s", task_id, sql)
        elif affect_count == 0:
            log.warning(
                "置任务%s状态未发生变化，任务可能不存在或目标状态已经是%s sql=%s",
                task_id,
                state,
                sql,
            )
        else:
            log.debug("置任务%s状态成功", task_id)

    update_task = update_task_state

    def update_task_batch(
        self, task_id: int | str, state: int = 1, **kwargs: object
    ) -> UpdateItem | None:
        """生成批量更新任务状态的 UpdateItem，多处调用时更新的字段必须一致。

        注意：需要写成 ``yield update_task_batch(...)``，否则不会更新。

        Args:
            task_id: 任务 id。
            state: 任务状态。
            **kwargs: 需一并更新的其他字段。

        Returns:
            指向任务表的 UpdateItem；子类（如调试爬虫）可返回 None 表示不更新。
        """
        kwargs["id"] = task_id
        kwargs[self._task_state] = state

        update_item = UpdateItem(**kwargs)
        update_item.table_name = self._task_table
        update_item.name_underline = self._task_table + "_item"

        return update_item


class BatchParser(TaskParser):
    """批次爬虫的 parser 模版。"""

    def __init__(
        self,
        task_table: str,
        batch_record_table: str,
        task_state: str,
        date_format: str,
        mysqldb: MysqlDB | None = None,
    ) -> None:
        """初始化批次 parser。

        Args:
            task_table: mysql 中的任务表。
            batch_record_table: mysql 中的批次记录表。
            task_state: mysql 中任务表的 state 字段名。
            date_format: 批次日期格式。
            mysqldb: mysql 连接，默认新建。
        """
        super().__init__(task_table=task_table, task_state=task_state, mysqldb=mysqldb)
        self._batch_record_table = batch_record_table  # mysql 中的批次记录表
        self._date_format = date_format  # 批次日期格式

    @property
    def batch_date(self) -> str:
        """当前批次时间。

        优先读取环境变量 batch_date，否则查询批次记录表中最新的批次；
        查不到批次时以退出码 137 结束进程。
        """
        batch_date = os.environ.get("batch_date")
        if not batch_date:
            sql = (
                'select date_format(batch_date, "{date_format}") from '
                "{batch_record_table} order by id desc limit 1"
            ).format(
                date_format=self._date_format.replace(":%M", ":%i"),
                batch_record_table=self._batch_record_table,
            )
            batch_info = MysqlDB().find(sql)  # (('2018-08-19'),)
            if batch_info:
                os.environ["batch_date"] = batch_date = batch_info[0][0]
            else:
                log.error("需先运行 start_monitor_task()")
                os._exit(137)  # 使退出码为35072 方便爬虫管理器重启

        return batch_date
