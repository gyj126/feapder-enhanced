"""将入库失败的 item 重新导出。

Created on 2022/11/18 11:33 AM
@author: Boris
@email: boris_liu@foxmail.com
"""

from __future__ import annotations

from functools import partial

import feapder.setting as setting
from feapder.buffer.item_buffer import ItemBuffer
from feapder.db.redisdb import RedisDB
from feapder.network.item import Item, UpdateItem
from feapder.utils.log import log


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
        log.debug("正在重新写入失败的items...")
        total_count = 0
        while True:
            try:
                failed_items = self.get_failed_items()
                if not failed_items:
                    break

                for data_str in failed_items:
                    data = eval(data_str)

                    for add in data.get("add"):
                        table = add.get("table")
                        datas = add.get("datas")
                        for _data in datas:
                            item = Item(**_data)
                            item.table_name = table
                            self._item_buffer.put_item(item)
                            total_count += 1

                    for update in data.get("update"):
                        table = update.get("table")
                        datas = update.get("datas")
                        update_keys = update.get("update_keys")
                        for _data in datas:
                            item = UpdateItem(**_data)
                            item.table_name = table
                            item.update_key = update_keys
                            self._item_buffer.put_item(item)
                            total_count += 1

                    # 入库成功后删除
                    self._item_buffer.put_item(
                        partial(self._redisdb.srem, self._table_failed_items, data_str)
                    )
                    self._item_buffer.flush()

            except Exception as e:
                log.exception(e)

        if total_count:
            log.debug("导入%s条失败item到数库", total_count)
        else:
            log.debug("没有失败的item")

    def close(self) -> None:
        """关闭 ItemBuffer。"""
        self._item_buffer.close()
