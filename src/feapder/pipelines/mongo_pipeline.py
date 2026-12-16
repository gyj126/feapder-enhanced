"""导出数据到 MongoDB 的 pipeline。

Created on 2021-04-18 14:12:21
---------
@author: Mkdir700
@email:  mkdir700@gmail.com
"""

from __future__ import annotations

from typing import Any

from pymongo.errors import BulkWriteError, PyMongoError

from feapder.db.mongodb import MongoDB
from feapder.pipelines import BasePipeline
from feapder.utils.log import log


class MongoPipeline(BasePipeline):
    """导出数据到 MongoDB 的 pipeline，连接参数读取 setting。"""

    def __init__(self) -> None:
        """初始化，数据库连接在首次使用时创建。"""
        self._to_db: MongoDB | None = None

    @property
    def to_db(self) -> MongoDB:
        """懒加载的 MongoDB 连接。"""
        if not self._to_db:
            self._to_db = MongoDB()

        return self._to_db

    def save_items(self, table: str, items: list[dict[str, Any]]) -> bool:
        """保存数据，唯一索引冲突的数据会被忽略。

        Args:
            table: 集合名。
            items: 数据，[{},{},...]。

        Returns:
            是否保存成功。若为 False，不会将本批数据入到去重库，以便再次入库。
        """
        try:
            add_count = self.to_db.add_batch(coll_name=table, datas=items)
            datas_size = len(items)
            log.info(
                "共导出 %s 条数据到 %s,  新增 %s条, 重复 %s 条",
                datas_size,
                table,
                add_count,
                datas_size - add_count,
            )
            return True
        except BulkWriteError:
            # 驱动的异常详情可能包含完整文档。
            log.error("MongoDB 批量写入未确认，集合 %s", table)
            return False
        except (PyMongoError, OSError, RuntimeError, TypeError, ValueError) as e:
            log.exception(e)
            return False

    def update_items(
        self,
        table: str,
        items: list[dict[str, Any]],
        update_keys: list[str] | tuple[str, ...] | None = (),
    ) -> bool:
        """保存数据，唯一索引冲突时更新指定字段。

        Args:
            table: 集合名。
            items: 数据，[{},{},...]。
            update_keys: 更新的字段，如 ("title", "publish_time")，为空时更新
                全部字段。

        Returns:
            是否更新成功。若为 False，不会将本批数据入到去重库，以便再次入库。
        """
        try:
            add_count = 0
            for batch in self._update_batches(items, update_keys):
                add_count += self.to_db.add_batch(
                    coll_name=table,
                    datas=batch,
                    update_columns=update_keys or list(batch[0]),
                )
            datas_size = len(items)
            update_count = datas_size - add_count
            msg = (
                f"共导出 {datas_size} 条数据到 {table},  "
                f"新增 {add_count} 条, 更新 {update_count} 条"
            )
            if update_keys:
                msg += f" 更新字段为 {update_keys}"
            log.info(msg)

            return True
        except BulkWriteError:
            log.error("MongoDB 批量更新未确认，集合 %s", table)
            return False
        except (PyMongoError, OSError, RuntimeError, TypeError, ValueError) as e:
            log.exception(e)
            return False
