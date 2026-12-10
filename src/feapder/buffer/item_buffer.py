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
from queue import Queue
from typing import Any, ClassVar

import feapder.utils.tools as tools
from feapder import setting
from feapder.db.redisdb import RedisDB
from feapder.dedup import Dedup
from feapder.network.item import Item, UpdateItem
from feapder.pipelines import BasePipeline
from feapder.pipelines.mysql_pipeline import MysqlPipeline
from feapder.utils import metrics
from feapder.utils.log import log

MYSQL_PIPELINE_PATH = "feapder.pipelines.mysql_pipeline.MysqlPipeline"


class ItemBuffer(threading.Thread):
    """item 缓冲，由后台线程按表批量导出到各 pipeline。"""

    # CPython Thread.__init__ 创建，类型存根未声明。clear 后线程可再次 start。
    _started: threading.Event

    dedup: ClassVar[Dedup | None] = None
    __redis_db: ClassVar[RedisDB | None] = None

    def __init__(self, redis_key: str, task_table: str | None = None) -> None:
        """初始化缓冲、加载 pipeline，并在开启 item 去重时创建类级共享的去重器。

        Args:
            redis_key: 爬虫的 redis key，用于拼接任务表名与去重器名称。
            task_table: 任务表名，该表的更新只交给 MysqlPipeline 处理。

        Raises:
            ValueError: setting.ITEM_PIPELINES 中的类未继承 BasePipeline。
        """
        if not hasattr(self, "_table_item"):
            super().__init__()

            self._thread_stop = False
            self._is_adding_to_db = False
            self._redis_key = redis_key
            self._task_table = task_table

            self._items_queue: Queue[Item | str | Callable[[], object]] = Queue(
                maxsize=setting.ITEM_MAX_CACHED_COUNT
            )

            self._table_request = setting.TAB_REQUESTS.format(redis_key=redis_key)
            self._table_failed_items = setting.TAB_FAILED_ITEMS.format(
                redis_key=redis_key
            )

            self._item_tables: dict[str, str] = {
                # 'item_name': 'table_name' # 缓存item名与表名对应关系
            }

            self._item_update_keys: dict[str, list[str] | tuple[str, ...] | None] = {
                # 'table_name': ['id', 'name'...] # 缓存table_name与__update_key__的关系
            }

            self._item_pipelines: dict[
                str, list[BasePipeline] | tuple[BasePipeline, ...] | None
            ] = {
                # 缓存 table_name 与 pipelines 的关系，
                # 如 'table_name': ['pipeline1', 'pipeline2']
            }

            self._pipelines = self.load_pipelines()

            self._have_mysql_pipeline = MYSQL_PIPELINE_PATH in setting.ITEM_PIPELINES
            self._mysql_pipeline: MysqlPipeline | None = None

            if setting.ITEM_FILTER_ENABLE and not self.__class__.dedup:
                if setting.ITEM_FILTER_SETTING.get(
                    "filter_type"
                ) == Dedup.BloomFilter or setting.ITEM_FILTER_SETTING.get("name"):
                    self.__class__.dedup = Dedup(
                        to_md5=False, **setting.ITEM_FILTER_SETTING
                    )
                else:
                    self.__class__.dedup = Dedup(
                        to_md5=False,
                        name=self._redis_key,
                        **setting.ITEM_FILTER_SETTING,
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
        for pipeline_path in setting.ITEM_PIPELINES:
            pipeline = tools.import_cls(pipeline_path)()
            if not isinstance(pipeline, BasePipeline):
                raise ValueError(
                    f"{pipeline_path} 需继承 feapder.pipelines.BasePipeline"
                )
            pipelines.append(pipeline)

        return pipelines

    @property
    def mysql_pipeline(self) -> MysqlPipeline:
        """懒加载的 MysqlPipeline，用于更新任务表。"""
        if not self._mysql_pipeline:
            self._mysql_pipeline = tools.import_cls(MYSQL_PIPELINE_PATH)()

        return self._mysql_pipeline

    def run(self) -> None:
        """循环导出缓冲中的数据，停止后关闭各 pipeline。"""
        self._thread_stop = False
        while not self._thread_stop:
            self.flush()
            tools.delay_time(setting.ITEM_UPLOAD_INTERVAL)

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

        self._items_queue.put(item)

    def flush(self) -> None:
        """立即导出缓冲中的全部数据，出错时只记录日志。"""
        try:
            items = []
            update_items = []
            requests = []
            callbacks = []
            items_fingerprints = []
            data_count = 0

            while not self._items_queue.empty():
                data = self._items_queue.get_nowait()
                data_count += 1

                # data 分类
                if callable(data):
                    callbacks.append(data)

                elif isinstance(data, UpdateItem):
                    update_items.append(data)

                elif isinstance(data, Item):
                    items.append(data)
                    if setting.ITEM_FILTER_ENABLE:
                        items_fingerprints.append(data.fingerprint)

                else:  # request-redis
                    requests.append(data)

                if data_count >= setting.ITEM_UPLOAD_BATCH_MAX_SIZE:
                    self.__add_item_to_db(
                        items, update_items, requests, callbacks, items_fingerprints
                    )

                    items = []
                    update_items = []
                    requests = []
                    callbacks = []
                    items_fingerprints = []
                    data_count = 0

            if data_count:
                self.__add_item_to_db(
                    items, update_items, requests, callbacks, items_fingerprints
                )

        except Exception as e:
            log.exception(e)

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

        dedup_items = []
        dedup_items_fingerprints = []
        items_count = dedup_items_count = dup_items_count = 0

        while is_exists:
            item = items.pop(0)
            items_fingerprint = items_fingerprints.pop(0)
            is_exist = is_exists.pop(0)

            items_count += 1

            if not is_exist:
                dedup_items.append(item)
                dedup_items_fingerprints.append(items_fingerprint)
                dedup_items_count += 1
            else:
                dup_items_count += 1

        log.info(
            "待入库数据 %s 条， 重复 %s 条，实际待入库数据 %s 条",
            items_count,
            dup_items_count,
            dedup_items_count,
        )

        return dedup_items, dedup_items_fingerprints

    def __pick_items(
        self, items: list[Item] | list[UpdateItem], is_update_item: bool = False
    ) -> dict[str, list[dict[str, Any]]]:
        """按表名拆分数据，拆分后原 items 为空。

        同时缓存 item 名与表名、表名与 pipelines、表名与更新字段的对应关系。

        Args:
            items: 待拆分的数据。
            is_update_item: 是否为 UpdateItem。

        Returns:
            表名与数据的字典。
        """
        datas_dict = {
            # 'table_name': [{}, {}]
        }

        while items:
            item = items.pop(0)
            # 取item下划线格式的名
            # 下划线类的名先从dict中取，没有则现取，然后存入dict。加快下次取的速度
            item_name = item.item_name
            table_name = self._item_tables.get(item_name)
            if not table_name:
                table_name = item.table_name
                self._item_tables[item_name] = table_name
                self._item_pipelines[table_name] = item.pipelines

            if is_update_item and table_name not in self._item_update_keys:
                if not isinstance(item, UpdateItem):
                    raise TypeError("更新数据必须是 UpdateItem")
                self._item_update_keys[table_name] = item.update_key

            if table_name not in datas_dict:
                datas_dict[table_name] = []

            datas_dict[table_name].append(item.to_dict)

        return datas_dict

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
            not self._have_mysql_pipeline
            and is_update
            and table == self._task_table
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

    def __add_item_to_db(
        self,
        items: list[Item],
        update_items: list[UpdateItem],
        requests: list[str],
        callbacks: list[Callable[[], object]],
        items_fingerprints: list[str | None],
    ) -> None:
        self._is_adding_to_db = True

        if setting.ITEM_FILTER_ENABLE:
            items, items_fingerprints = self.__dedup_items(items, items_fingerprints)

        items_dict = self.__pick_items(items)
        update_items_dict = self.__pick_items(update_items, is_update_item=True)
        failed_items = self._export_items(items_dict, update_items_dict)

        if failed_items["add"] or failed_items["update"]:
            failed_items["requests"] = requests
            self._handle_export_failure(failed_items, callbacks, requests)
        else:
            self._finish_export(callbacks, requests, items_fingerprints)

        self._is_adding_to_db = False

    def _export_items(
        self,
        items_dict: dict[str, list[dict[str, Any]]],
        update_items_dict: dict[str, list[dict[str, Any]]],
    ) -> dict[str, list[Any]]:
        """按表批量入库与更新，导出后两个字典均被清空。

        Args:
            items_dict: 表名与待入库数据。
            update_items_dict: 表名与待更新数据。

        Returns:
            导出失败的数据，键为 add、update、requests，requests 由调用方填充。
        """
        failed_items: dict[str, list[Any]] = {"add": [], "update": [], "requests": []}
        while items_dict:
            table, datas = items_dict.popitem()
            used_pipelines = self._item_pipelines.get(table)

            log.debug(
                "item批量入库 表名: %s datas: %s",
                table,
                tools.dumps_json(datas, indent=None),
            )

            if not self.__export_to_db(table, datas, used_pipelines=used_pipelines):
                failed_items["add"].append({"table": table, "datas": datas})

        # 执行批量update
        while update_items_dict:
            table, datas = update_items_dict.popitem()
            used_pipelines = self._item_pipelines.get(table)

            log.debug(
                "item批量更新 表名: %s datas: %s",
                table,
                tools.dumps_json(datas, indent=None),
            )

            update_keys = self._item_update_keys.get(table)
            if not self.__export_to_db(
                table,
                datas,
                is_update=True,
                update_keys=update_keys,
                used_pipelines=used_pipelines,
            ):
                failed_items["update"].append(
                    {"table": table, "datas": datas, "update_keys": update_keys}
                )

        return failed_items

    def _finish_export(
        self,
        callbacks: list[Callable[[], object]],
        requests: list[str],
        items_fingerprints: list[str | None],
    ) -> None:
        """导出成功后执行回调、删除已完成的 request 并写入去重库。"""
        while callbacks:
            try:
                callback = callbacks.pop(0)
                callback()
            except Exception as e:
                log.exception(e)

        if requests:
            self.redis_db.zrem(self._table_request, requests)

        if setting.ITEM_FILTER_ENABLE and items_fingerprints:
            self.__class__.dedup.add(items_fingerprints, skip_check=True)

    def _handle_export_failure(
        self,
        failed_items: dict[str, list[Any]],
        callbacks: list[Callable[[], object]],
        requests: list[str],
    ) -> None:
        """导出失败时安排重试，超过重试次数则放弃并记录失败数据。"""
        if self.export_retry_times > setting.EXPORT_DATA_MAX_RETRY_TIMES:
            self._give_up_export(failed_items, requests)
        else:
            self._schedule_export_retry(callbacks, requests)

        if self.export_falied_times > setting.EXPORT_DATA_MAX_FAILED_TIMES:
            self._warn_export_failed()

    def _give_up_export(
        self, failed_items: dict[str, list[Any]], requests: list[str]
    ) -> None:
        """不再重试：分布式爬虫把失败数据记录到 Redis 并删除对应 request。"""
        if self._redis_key != "air_spider":
            self.redis_db.sadd(self._table_failed_items, failed_items)
            if requests:
                self.redis_db.zrem(self._table_request, requests)
            log.error(
                "入库超过最大重试次数，不再重试，数据记录到redis %s",
                self._table_failed_items,
            )
        self.export_retry_times = 0

    def _schedule_export_retry(
        self, callbacks: list[Callable[[], object]], requests: list[str]
    ) -> None:
        """保留回调与 request 等待重试，并累计失败次数。"""
        tip = ["入库不成功"]
        if callbacks:
            tip.append("不执行回调")
        if requests:
            tip.append("不删除任务")
            exists = self.redis_db.zexists(self._table_request, requests)
            for exist, _request in zip(exists, requests):
                if exist:
                    self.redis_db.zadd(self._table_request, requests, 300)

        if setting.ITEM_FILTER_ENABLE:
            tip.append("数据不入去重库")

        if self._redis_key != "air_spider":
            tip.append("将自动重试")

        log.error("，".join(tip))

        self.export_falied_times += 1
        if self._redis_key != "air_spider":
            self.export_retry_times += 1

    def _warn_export_failed(self) -> None:
        """失败次数超限时记录错误；AirSpider 没有 Scheduler，在此直接告警。"""
        msg = (
            f"《{self._redis_key}》爬虫导出数据失败，失败次数："
            f"{self.export_falied_times}，请检查爬虫是否正常"
        )
        log.error(msg)
        # 分布式爬虫由 Scheduler.check_task_status 统一告警
        if self._redis_key == "air_spider":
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
