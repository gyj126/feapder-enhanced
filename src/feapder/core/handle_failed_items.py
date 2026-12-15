"""将入库失败的 item 重新导出。

Created on 2022/11/18 11:33 AM
@author: Boris
@email: boris_liu@foxmail.com
"""

from __future__ import annotations

from functools import partial

from redis.exceptions import RedisError

import feapder.setting as setting
from feapder.buffer.delivery import Delivery
from feapder.buffer.item_buffer import ItemBuffer
from feapder.db.redisdb import RedisDB
from feapder.network.item import Item, UpdateItem
from feapder.utils.log import log
from feapder.utils.records import parse_record


class HandleFailedItems:
    """读取 redis 中入库失败的 item，重新交给 ItemBuffer 导出。"""

    def __init__(
        self,
        redis_key: str,
        task_table: str | None = None,
        item_buffer: ItemBuffer | None = None,
    ) -> None:
        """初始化。

        Args:
            redis_key: 爬虫的 redis key，也可直接传失败 item 表名。
            task_table: 任务表名，新建 ItemBuffer 时使用。
            item_buffer: 用于导出的 ItemBuffer，默认新建。
        """
        if redis_key.endswith(":s_failed_items"):
            redis_key = redis_key.replace(":s_failed_items", "")

        self._redisdb = RedisDB()
        self._item_buffer = item_buffer or ItemBuffer(redis_key, task_table=task_table)

        self._table_failed_items = setting.TAB_FAILED_ITEMS.format(redis_key=redis_key)

    def get_failed_items(self, count: int = 1) -> list[str]:
        """随机读取失败的 item 记录，不删除。

        Args:
            count: 读取的数量。

        Returns:
            失败 item 记录的字符串列表。
        """
        return self._redisdb.sget(self._table_failed_items, count=count, is_pop=False)

    def reput_failed_items_to_db(self) -> None:
        """将失败的 item 重新导出，导出成功后从失败表中删除。"""
        try:
            while records := self.get_failed_items():
                for raw in records:
                    if not self._replay(raw):
                        log.error("重放未完成，保留失败数据")
                        return
        except (
            RedisError,
            OSError,
            TypeError,
            ValueError,
            KeyError,
            RuntimeError,
        ) as error:
            log.error("重放中断，保留失败数据 %s", type(error).__name__)

    def _replay(self, raw: str) -> bool:
        record = parse_record(raw)
        remove = partial(self._redisdb.srem, self._table_failed_items, raw)
        if not isinstance(self._item_buffer, ItemBuffer):
            self._enqueue(record)
            self._item_buffer.put_item(remove)
            self._item_buffer.flush()
            return True
        owner = Delivery(Delivery.commit)
        owner.callbacks.append(remove)
        with owner.producing():
            self._enqueue(record)
        self._item_buffer.flush()
        return not owner.failed and not self._redisdb.sismember(
            self._table_failed_items, raw
        )

    def _enqueue(self, record: dict) -> None:
        for operation in ("add", "update"):
            for group in record[operation]:
                for data in group["datas"]:
                    if operation == "update":
                        item = UpdateItem(**data)
                        item.update_key = group.get("update_keys")
                    else:
                        item = Item(**data)
                    item.table_name = group["table"]
                    self._item_buffer.put_item(item)
                    if (
                        isinstance(self._item_buffer, ItemBuffer)
                        and self._item_buffer.get_items_count()
                        >= setting.ITEM_MAX_CACHED_COUNT
                    ):
                        self._item_buffer.flush()

    def close(self) -> None:
        """关闭 ItemBuffer。"""
        self._item_buffer.close()
