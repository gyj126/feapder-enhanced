"""item 管理器，负责缓冲添加到数据库中的 item。

由该 manager 统一入库，防止多线程同时访问数据库。

Created on 2018-06-19 17:17
---------
@author: Boris
@email: boris_liu@foxmail.com
"""

from __future__ import annotations

import threading
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from itertools import groupby
from queue import Queue
from typing import Any, ClassVar

from redis.exceptions import RedisError

import feapder.utils.tools as tools
from feapder import _scope
from feapder.buffer.delivery import Delivery, current_delivery
from feapder.buffer.request_buffer import _Lease
from feapder.db.redisdb import RedisDB
from feapder.dedup import Dedup
from feapder.network.item import Item, UpdateItem
from feapder.pipelines import BasePipeline
from feapder.pipelines.mysql_pipeline import MysqlPipeline
from feapder.utils import metrics
from feapder.utils.log import log

MYSQL_PIPELINE_PATH = "feapder.pipelines.mysql_pipeline.MysqlPipeline"


@dataclass(frozen=True)
class _TaskWrite:
    """保留单请求提交入口，仅在依赖全部完成时尝试合并。"""

    buffer: ItemBuffer
    item: UpdateItem

    def __call__(self) -> bool:
        return self.buffer._commit_task(self.item)


@dataclass(frozen=True)
class _ReadyTask:
    owner: Delivery
    lease: _Lease
    item: UpdateItem
    pipeline: MysqlPipeline
    data: dict[str, Any]

    @property
    def route(self) -> tuple:
        """仅合并同一目标、相同列集和更新语义的相邻提交。"""
        return (
            id(self.lease.queue),
            id(self.pipeline),
            self.item.table_name,
            tuple(self.item.update_key or ()),
            tuple(self.data),
        )


class ItemBuffer(threading.Thread):
    """item 缓冲，由后台线程按表批量导出到各 pipeline。"""

    # CPython Thread.__init__ 创建，类型存根未声明。clear 后线程可再次 start。
    _started: threading.Event

    dedup: ClassVar[Dedup | None] = None
    __redis_db: ClassVar[RedisDB | None] = None

    def __init__(
        self, redis_key: str, task_table: str | None = None, *, air_spider: bool = False
    ) -> None:
        """初始化缓冲、加载 pipeline，并在开启 item 去重时创建类级共享的去重器。

        Args:
            redis_key: 爬虫的 redis key，用于拼接任务表名与去重器名称。
            air_spider: 是否仅使用内存队列，导出失败时由本缓冲告警。
            task_table: 任务表名，该表的更新只交给 MysqlPipeline 处理。

        Raises:
            ValueError: setting.ITEM_PIPELINES 中的类未继承 BasePipeline。
        """
        if not hasattr(self, "_table_item"):
            super().__init__()

            self._runtime_settings = _scope.current()
            self._thread_stop = False
            self._is_adding_to_db = False
            self._redis_key = redis_key
            self._task_table = task_table

            self._air_spider = air_spider
            self._flush_lock = threading.RLock()
            self._legacy_overflow = False
            self._legacy_failures: dict[str, list[Any]] = {"add": [], "update": []}
            self._legacy_retries: dict[str, int] = {}
            self._items_queue: Queue[
                tuple[Item | str | Callable[[], object], Delivery | None]
            ] = Queue(maxsize=_scope.current().ITEM_MAX_CACHED_COUNT)

            self._table_request = _scope.current().TAB_REQUESTS.format(
                redis_key=redis_key
            )
            self._table_failed_items = _scope.current().TAB_FAILED_ITEMS.format(
                redis_key=redis_key
            )

            self._pipelines = self.load_pipelines()

            self._mysql_pipeline: MysqlPipeline | None = None

            if _scope.current().ITEM_FILTER_ENABLE and not self.__class__.dedup:
                if _scope.current().ITEM_FILTER_SETTING.get(
                    "filter_type"
                ) == Dedup.BloomFilter or _scope.current().ITEM_FILTER_SETTING.get(
                    "name"
                ):
                    self.__class__.dedup = Dedup(
                        to_md5=False, **_scope.current().ITEM_FILTER_SETTING
                    )
                else:
                    self.__class__.dedup = Dedup(
                        to_md5=False,
                        name=self._redis_key,
                        **_scope.current().ITEM_FILTER_SETTING,
                    )

            # 导出重试的次数
            self.export_retry_times = 0
            # 导出失败的次数 TODO 非air爬虫使用redis统计
            self.export_falied_times = 0

    @property
    def redis_db(self) -> RedisDB:
        """类级共享、懒加载的 Redis 连接。"""
        if self.__class__.__redis_db is None:
            self.__class__.__redis_db = RedisDB()

        return self.__class__.__redis_db

    def load_pipelines(self) -> list[BasePipeline]:
        """按 setting.ITEM_PIPELINES 实例化 pipeline。

        Returns:
            pipeline 实例列表。

        Raises:
            ValueError: 配置的类未继承 BasePipeline。
        """
        pipelines = []
        for pipeline_path in _scope.current().ITEM_PIPELINES:
            pipeline = tools.import_cls(pipeline_path)()
            if not isinstance(pipeline, BasePipeline):
                raise ValueError(
                    f"{pipeline_path} 需继承 feapder.pipelines.BasePipeline"
                )
            pipelines.append(pipeline)

        return pipelines

    @property
    def _have_mysql_pipeline(self) -> bool:
        return any(isinstance(p, MysqlPipeline) for p in self._pipelines)

    @property
    def mysql_pipeline(self) -> MysqlPipeline:
        """懒加载的 MysqlPipeline，用于更新任务表。"""
        if not self._mysql_pipeline:
            self._mysql_pipeline = tools.import_cls(MYSQL_PIPELINE_PATH)()

        return self._mysql_pipeline

    @_scope.isolated
    def run(self) -> None:
        """循环导出缓冲中的数据，停止后关闭各 pipeline。"""
        self._thread_stop = False
        while not self._thread_stop:
            self.flush()
            tools.delay_time(_scope.current().ITEM_UPLOAD_INTERVAL)

        self.close()

    def stop(self) -> None:
        """停止后台导出循环。"""
        self._thread_stop = True
        self._started.clear()

    def put_item(self, item: Item | str | Callable[[], object]) -> None:
        """将数据放入缓冲，缓冲已满时阻塞。

        Args:
            item: Item / UpdateItem；入库成功后执行的回调；或入库成功后需从
                任务表删除的 request 原始字符串。
        """
        if isinstance(item, Item):
            # 入库前的回调
            item.pre_to_db()

        delivery = current_delivery()
        if delivery:
            if callable(item):
                delivery.callbacks.append(item)
                return
            if isinstance(item, UpdateItem) and item.table_name == self._task_table:
                delivery.commits.append(_TaskWrite(self, item))
                return
            delivery.register()
        self._items_queue.put((item, delivery))

    def _commit_task(self, item: UpdateItem) -> bool:
        success = self.__export_to_db(
            item.table_name,
            [item.to_dict],
            is_update=True,
            update_keys=item.update_key,
            used_pipelines=item.pipelines,
        )
        if not success:
            self._report_failure()
        return success

    def flush(self) -> None:
        """立即导出缓冲中的全部数据，出错时只记录日志。"""
        with self._flush_lock:
            self._is_adding_to_db = True
            try:
                while not self._items_queue.empty():
                    self._flush_batch()
            except Exception as error:
                log.exception(error)
            finally:
                self._is_adding_to_db = False

    def _flush_batch(self) -> None:
        groups: dict[tuple, list[tuple[Item, Delivery | None]]] = {}
        default_route = tuple(map(id, self._pipelines))
        requests = []
        callbacks = []
        for _ in range(
            min(
                self._items_queue.qsize(),
                max(1, _scope.current().ITEM_UPLOAD_BATCH_MAX_SIZE),
            )
        ):
            item, delivery = self._items_queue.get_nowait()
            if isinstance(item, Item):
                keys = (
                    tuple(item.update_key or ())
                    if isinstance(item, UpdateItem)
                    else None
                )
                pipelines = item.pipelines
                route = (
                    item.table_name,
                    keys,
                    tuple(map(id, pipelines)) if pipelines else default_route,
                )
                groups.setdefault(route, []).append((item, delivery))
            elif callable(item):
                callbacks.append(item)
            else:
                requests.append(item)
        for group in groups.values():
            self._write_group(group)
        if requests or callbacks:
            self._finish_legacy(requests, callbacks)

    def _write_group(self, group: list[tuple[Item, Delivery | None]]) -> None:
        items = [item for item, _ in group]
        first = items[0]
        update = isinstance(first, UpdateItem)
        fingerprints: list[str | None] = []
        if _scope.current().ITEM_FILTER_ENABLE and not update:
            items, fingerprints = self.__dedup_items(
                items, [item.fingerprint for item in items]
            )
        datas = [item.to_dict for item in items]
        keys = first.update_key if isinstance(first, UpdateItem) else None
        success = False
        try:
            success = not datas or self.__export_to_db(
                first.table_name,
                datas,
                is_update=update,
                update_keys=keys,
                used_pipelines=first.pipelines,
            )
        except (RedisError, RuntimeError, OSError, TypeError, ValueError) as error:
            log.exception(error)
        finally:
            if not success:
                self._report_failure()
                if not self._air_spider and any(owner is None for _, owner in group):
                    record = {"table": first.table_name, "datas": datas}
                    if update:
                        record["update_keys"] = keys
                    # 手工投递没有请求上下文。多批失败时改为重放原始请求，避免截断明细。
                    key = "update" if update else "add"
                    if self._legacy_failures[key]:
                        self._legacy_overflow = True
                    self._legacy_failures[key] = [record]
            elif fingerprints and self.dedup:
                self.dedup.add(fingerprints, skip_check=True)
            self._finish_group(group, success=success)

    def _task_candidate(self, owner: Delivery) -> _ReadyTask | None:
        write = owner._single_write
        lease = owner._finish
        if (
            not isinstance(write, _TaskWrite)
            or write.buffer is not self
            or type(write.item) is not UpdateItem
            or write.item.table_name != self._task_table
            or not isinstance(lease, _Lease)
            or "__feapder_export_retry__" in lease.raw
            or _scope.current().EXPORT_DATA_MAX_RETRY_TIMES <= 0
        ):
            return None
        item = write.item
        pipelines = [
            p for p in item.pipelines or self._pipelines if isinstance(p, MysqlPipeline)
        ]
        if not pipelines:
            pipelines = [self.mysql_pipeline]
        if len(pipelines) != 1 or type(pipelines[0]) is not MysqlPipeline:
            return None
        data = item.to_dict
        if not isinstance(data.get("id"), (int, str)):
            return None
        return _ReadyTask(owner, lease, item, pipelines[0], data)

    def _finish_group(
        self, group: list[tuple[Item, Delivery | None]], *, success: bool
    ) -> None:
        if (
            not success
            or not self._task_table
            or len(group) == 1
            or current_delivery() is not None
        ):
            for _, owner in group:
                if owner:
                    owner.complete(success=success)
            return
        # 只有使未完成计数归零的线程可以安排提交。回调或特殊作用域是顺序边界。
        pending: list[_ReadyTask] = []
        for _, owner in group:
            if owner is None or not owner._arrive(success=True):
                continue
            task = self._task_candidate(owner)
            if task is None:
                self._flush_tasks(pending)
                pending.clear()
                owner._finish(owner)
            else:
                pending.append(task)
        self._flush_tasks(pending)

    def _flush_tasks(self, tasks: list[_ReadyTask]) -> None:
        if not tasks:
            return
        ids = {str(t.data["id"]) for t in tasks}
        if len(ids) != len(tasks):
            for task in tasks:
                task.lease(task.owner)
            return
        for _, rows in groupby(tasks, key=lambda t: t.route):
            batch = list(rows)
            for i in range(0, len(batch), 1000):
                self._write_tasks(batch[i : i + 1000])

    def _write_tasks(self, tasks: list[_ReadyTask]) -> None:
        if len(tasks) == 1:
            tasks[0].lease(tasks[0].owner)
            return
        queue = tasks[0].lease.queue
        active = queue._check_leases([task.lease for task in tasks])
        current = [t for t, valid in zip(tasks, active) if valid == 1]
        if not current:
            return
        first = current[0]
        success = False
        try:
            success = self.__export_to_db(
                first.item.table_name,
                [t.data for t in current],
                is_update=True,
                update_keys=first.item.update_key,
                used_pipelines=(first.pipeline,),
            )
        finally:
            if success:
                # 最终删除仍由 RequestBuffer 的 Lua 脚本逐成员校验，避免误删新轮次。
                queue._acks.extend((t.lease.raw, t.lease.score) for t in current)
            else:
                self._report_failure()
                for task in current:
                    task.owner.failed = True
                    task.lease(task.owner)

    def _report_failure(self) -> None:
        self.export_falied_times += 1
        log.error("入库不成功，保留原任务，跳过依赖回调")
        if self.export_falied_times > _scope.current().EXPORT_DATA_MAX_FAILED_TIMES:
            self._warn_export_failed()

    def _finish_legacy(
        self, requests: list[str], callbacks: list[Callable[[], object]]
    ) -> None:
        """兼容直接向缓冲传入原始字符串的调用方，跨批保留失败状态。"""
        if any(self._legacy_failures.values()):
            if requests:
                self._retry_legacy(requests)
                self._legacy_failures = {"add": [], "update": []}
                self._legacy_overflow = False
            return
        ok = True
        for callback in callbacks:
            try:
                callback()
            except (RedisError, OSError, RuntimeError, ValueError, TypeError) as error:
                log.exception(error)
                ok = False
        if requests and ok:
            self.redis_db.zrem(self._table_request, requests)
            for raw in requests:
                self._legacy_retries.pop(raw, None)

    def _retry_legacy(self, requests: list[str]) -> None:
        pending = []
        exhausted = []
        for raw in set(requests):
            count = self._legacy_retries.get(raw, 0)
            if count > _scope.current().EXPORT_DATA_MAX_RETRY_TIMES:
                exhausted.append(raw)
                self._legacy_retries.pop(raw, None)
            else:
                pending.append(raw)
                self._legacy_retries[raw] = count + 1
        if exhausted:
            if self._legacy_overflow:
                failed = _scope.current().TAB_FAILED_REQUESTS.format(
                    redis_key=self._redis_key
                )
                self.redis_db.zadd(failed, exhausted, 300)
            else:
                self.redis_db.sadd(
                    self._table_failed_items,
                    {**self._legacy_failures, "requests": exhausted},
                )
            self.redis_db.zrem(self._table_request, exhausted)
        if pending:
            existing = self.redis_db.zexists(self._table_request, pending)
            active = [raw for raw, exists in zip(pending, existing) if exists]
            if active:
                self.redis_db.zadd(self._table_request, active, 300)
        self.export_retry_times = max(self._legacy_retries.values(), default=0)

    def get_items_count(self) -> int:
        """返回缓冲中待导出的数据数量。"""
        return self._items_queue.qsize()

    def is_adding_to_db(self) -> bool:
        """返回是否正在导出数据。"""
        return self._is_adding_to_db

    def __dedup_items(
        self, items: list[Item], items_fingerprints: list[str | None]
    ) -> tuple[list[Item], list[str | None]]:
        """过滤去重库中已存在的数据，会清空传入的两个列表。

        Args:
            items: 待入库的数据。
            items_fingerprints: 与 items 一一对应的指纹。

        Returns:
            去重后的 items 与 items_fingerprints。
        """
        if not items:
            return items, items_fingerprints

        dedup = self.__class__.dedup
        if dedup is None:
            raise RuntimeError("item 去重未初始化")
        is_exists = dedup.get(items_fingerprints)
        is_exists = is_exists if isinstance(is_exists, list) else [is_exists]

        items_count = len(items)
        if not items_count == len(items_fingerprints) == len(is_exists):
            raise ValueError("去重结果、指纹与待入库数据数量不一致")

        dedup_items = []
        dedup_items_fingerprints = []
        for item, fingerprint, exists in zip(items, items_fingerprints, is_exists):
            if not exists:
                dedup_items.append(item)
                dedup_items_fingerprints.append(fingerprint)

        items.clear()
        items_fingerprints.clear()
        dedup_items_count = len(dedup_items)
        dup_items_count = items_count - dedup_items_count

        log.info(
            "待入库数据 %s 条， 重复 %s 条，实际待入库数据 %s 条",
            items_count,
            dup_items_count,
            dedup_items_count,
        )

        return dedup_items, dedup_items_fingerprints

    def __export_to_db(
        self,
        table: str,
        datas: list[dict[str, Any]],
        is_update: bool = False,
        update_keys: list[str] | tuple[str, ...] | None = (),
        used_pipelines: Sequence[BasePipeline] | None = None,
    ) -> bool:
        pipelines = used_pipelines or self._pipelines  # 优先采用指定的pipelines
        for pipeline in pipelines:
            if is_update:
                if table == self._task_table and not isinstance(
                    pipeline, MysqlPipeline
                ):
                    continue

                if not pipeline.update_items(table, datas, update_keys=update_keys):
                    log.error(
                        "%s 更新数据失败. table: %s", pipeline.__class__.__name__, table
                    )
                    return False

            else:
                if not pipeline.save_items(table, datas):
                    log.error(
                        "%s 保存数据失败. table: %s", pipeline.__class__.__name__, table
                    )
                    return False

        # 若是任务表, 且上面的pipeline里没mysql，则需调用mysql更新任务
        if (
            is_update
            and table == self._task_table
            and not (
                self._have_mysql_pipeline
                if not used_pipelines
                else any(isinstance(p, MysqlPipeline) for p in used_pipelines)
            )
            and not self.mysql_pipeline.update_items(
                table, datas, update_keys=update_keys
            )
        ):
            log.error(
                "%s 更新数据失败. table: %s",
                self.mysql_pipeline.__class__.__name__,
                table,
            )
            return False

        self.metric_datas(table=table, datas=datas)
        return True

    def _warn_export_failed(self) -> None:
        """失败次数超限时记录错误；AirSpider 没有 Scheduler，在此直接告警。"""
        msg = (
            f"《{self._redis_key}》爬虫导出数据失败，失败次数："
            f"{self.export_falied_times}，请检查爬虫是否正常"
        )
        log.error(msg)
        # 分布式爬虫由 Scheduler.check_task_status 统一告警
        if self._air_spider:
            tools.send_msg(
                msg=msg,
                level="warning",
                message_prefix=f"《{self._redis_key}》爬虫导出数据失败",
            )

    def metric_datas(self, table: str, datas: list[dict[str, Any]]) -> None:
        """打点，记录总条数及每个 key 是否有值。

        Args:
            table: 表名。
            datas: 数据列表。
        """
        total_count = 0
        for data in datas:
            total_count += 1
            for k, v in data.items():
                metrics.emit_counter(k, int(bool(v)), classify=table)
        metrics.emit_counter("total count", total_count, classify=table)

    def close(self) -> None:
        """关闭全部 pipeline。

        单个 pipeline 关闭失败时记录日志并继续关闭其余 pipeline。
        """
        for pipeline in self._pipelines:
            try:
                pipeline.close()
            except Exception:
                # 用户自定义 pipeline 可能抛出任意异常，不能因此跳过其余 pipeline 的关闭
                log.exception("关闭 pipeline %s 失败", pipeline)
