"""导出数据到 MySQL 的 pipeline。

Created on 2018-07-29 22:48:30
---------
@author: Boris
@email:  boris_liu@foxmail.com
"""

from __future__ import annotations

from typing import Any

import feapder.utils.tools as tools
from feapder.db.mysqldb import MysqlDB
from feapder.pipelines import BasePipeline
from feapder.utils.log import log


class MysqlPipeline(BasePipeline):
    """导出数据到 MySQL 的 pipeline，连接参数读取 setting。"""

    def __init__(self) -> None:
        """初始化，数据库连接在首次使用时创建。"""
        self._to_db: MysqlDB | None = None

    @property
    def to_db(self) -> MysqlDB:
        """懒加载的 MySQL 连接。"""
        if not self._to_db:
            self._to_db = MysqlDB()

        return self._to_db

    def save_items(self, table: str, items: list[dict[str, Any]]) -> bool:
        """以 insert ignore 方式批量保存数据。

        Args:
            table: 表名。
            items: 数据，[{},{},...]。

        Returns:
            是否保存成功，SQL 执行出错时为 False。若为 False，不会将本批数据
            入到去重库，以便再次入库。
        """
        if not items:
            return True
        sql, datas = tools.make_batch_sql(table, items)
        add_count = self.to_db.add_batch(sql, datas)
        datas_size = len(datas)
        if add_count:
            log.info(
                "共导出 %s 条数据 到 %s, 重复 %s 条",
                datas_size,
                table,
                datas_size - add_count,
            )
        else:
            log.debug("没有插入数据，可能全部重复")

        return add_count is not None

    def update_items(
        self,
        table: str,
        items: list[dict[str, Any]],
        update_keys: list[str] | tuple[str, ...] | None = (),
    ) -> bool:
        """批量保存数据，唯一键冲突时更新指定字段。

        Args:
            table: 表名。
            items: 数据，[{},{},...]。
            update_keys: 更新的字段，如 ("title", "publish_time")，为空时更新
                全部字段。

        Returns:
            是否更新成功，SQL 执行出错时为 False。若为 False，不会将本批数据
            入到去重库，以便再次入库。
        """
        if not items:
            return True
        sql, datas = tools.make_batch_sql(
            table, items, update_columns=update_keys or list(items[0].keys())
        )
        # ON DUPLICATE KEY UPDATE 的影响行数：新增计 1、更新计 2、未变化计 0，
        # 无法换算成条数
        affected = self.to_db.add_batch(sql, datas)
        if affected is not None:
            msg = (
                f"共更新 {len(datas)} 条数据到 {table}，MySQL affected_rows={affected}"
            )
            if update_keys:
                msg += f" 更新字段为 {update_keys}"
            log.info(msg)

        return affected is not None
