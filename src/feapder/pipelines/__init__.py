"""数据导出 pipeline 的基类。

Created on 2021/3/17 10:57 下午
---------
@author: Boris
@email: boris_liu@foxmail.com
"""

from __future__ import annotations

import abc
from typing import Any


class BasePipeline(metaclass=abc.ABCMeta):
    """数据导出 pipeline 的基类。

    pipeline 是单线程的，用于批量保存数据，不建议在这里写网络请求代码，
    如下载图片等。
    """

    @abc.abstractmethod
    def save_items(self, table: str, items: list[dict[str, Any]]) -> bool:
        """保存数据。

        Args:
            table: 表名。
            items: 数据，[{},{},...]。

        Returns:
            是否保存成功。若为 False，不会将本批数据入到去重库，以便再次入库。
        """
        return True

    def update_items(
        self,
        table: str,
        items: list[dict[str, Any]],
        update_keys: list[str] | tuple[str, ...] | None = (),
    ) -> bool:
        """更新数据。

        与 UpdateItem 配合使用，若爬虫中没使用 UpdateItem，则可不实现此接口。

        Args:
            table: 表名。
            items: 数据，[{},{},...]。
            update_keys: 更新的字段，如 ("title", "publish_time")。

        Returns:
            是否更新成功。若为 False，不会将本批数据入到去重库，以便再次入库。
        """
        return True

    def close(self) -> None:
        """关闭，爬虫结束时调用。

        可选钩子，默认不做任何处理；持有连接等资源的子类按需覆盖。
        """
        return
