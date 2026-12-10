"""在日志中输出导出数据条数的调试 pipeline。

Created on 2021/3/18 12:39 上午
---------
@author: Boris
@email: boris_liu@foxmail.com
"""

from __future__ import annotations

from typing import Any

from feapder.pipelines import BasePipeline
from feapder.utils.log import log


class ConsolePipeline(BasePipeline):
    """只在日志中输出导出数据条数的调试 pipeline。

    pipeline 是单线程的，用于批量保存数据，不建议在这里写网络请求代码，
    如下载图片等。
    """

    def save_items(self, table: str, items: list[dict[str, Any]]) -> bool:
        """输出保存的数据条数。

        Args:
            table: 表名。
            items: 数据，[{},{},...]。

        Returns:
            恒为 True。
        """
        log.info("【调试输出】共导出 %s 条数据 到 %s", len(items), table)
        return True

    def update_items(
        self,
        table: str,
        items: list[dict[str, Any]],
        update_keys: list[str] | tuple[str, ...] | None = (),
    ) -> bool:
        """输出更新的数据条数。

        Args:
            table: 表名。
            items: 数据，[{},{},...]。
            update_keys: 更新的字段，如 ("title", "publish_time")，此处未使用。

        Returns:
            恒为 True。
        """
        log.info("【调试输出】共导出 %s 条数据 到 %s", len(items), table)
        return True
