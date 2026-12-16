"""CSV 数据导出 pipeline。

Created on 2025-10-16
---------
@author: 道长
@email: ctrlf4@yeah.net
"""

from __future__ import annotations

import csv
import os
import threading
from typing import Any, ClassVar

from feapder.pipelines import BasePipeline
from feapder.utils.log import log


class CsvPipeline(BasePipeline):
    """CSV 数据导出 pipeline。

    将爬虫数据保存为CSV文件。支持批量保存、并发写入控制、断点续爬等功能。

    特点：
    - 单表单锁设计，避免全局锁带来的性能问题
    - 自动创建导出目录
    - 支持追加模式，便于断点续爬
    - 通过fsync确保数据落盘
    - 续写时以磁盘表头为准，保持列顺序一致
    """

    # 用于保护每个表的文件写入操作（Per-Table Lock）
    _file_locks: ClassVar[dict[str, threading.Lock]] = {}

    def __init__(self, csv_dir: str | None = None) -> None:
        """初始化 CSV pipeline，并确保保存目录存在。

        Args:
            csv_dir: CSV 文件保存目录，不传时读取 setting.CSV_EXPORT_PATH。
                支持相对路径（如 "data/csv"）和绝对路径（如
                "/Users/xxx/exports/csv"）。
        """
        super().__init__()

        # 如果未传入参数，从配置文件读取
        if csv_dir is None:
            import feapder.setting as setting

            csv_dir = setting.CSV_EXPORT_PATH

        # 支持绝对路径和相对路径，统一转换为绝对路径
        self.csv_dir = os.path.abspath(csv_dir)
        self._ensure_csv_dir_exists()

    def _ensure_csv_dir_exists(self) -> None:
        """确保 CSV 保存目录存在。"""
        if not os.path.exists(self.csv_dir):
            try:
                os.makedirs(self.csv_dir, exist_ok=True)
                log.info("创建CSV保存目录: %s", self.csv_dir)
            except Exception as e:
                log.error("创建CSV目录失败: %s", e)
                raise

    def _get_csv_file_path(self, table: str) -> str:
        """获取表对应的 CSV 文件路径。

        Args:
            table: 表名。

        Returns:
            CSV 文件的完整路径。
        """
        return os.path.join(self.csv_dir, f"{table}.csv")

    def save_items(self, table: str, items: list[dict[str, Any]]) -> bool:
        """保存数据到 CSV 文件。

        采用追加模式打开文件，支持断点续爬。第一次写入时会自动添加表头。
        使用Per-Table Lock确保多线程写入时的数据一致性。

        Args:
            table: 表名，对应 CSV 文件名。
            items: 数据列表，[{}, {}, ...]。

        Returns:
            是否保存成功。失败时 ItemBuffer 会自动重试。
        """
        if not items:
            return True

        csv_file = self._get_csv_file_path(table)

        if not all(isinstance(row, dict) for row in items):
            log.error("CSV 数据格式错误，表 %s 需要字典", table)
            return False

        try:
            lock = self._file_locks.setdefault(csv_file, threading.Lock())
            with lock, open(csv_file, "a+", encoding="utf-8", newline="") as file:
                file.seek(0)
                header = next(csv.reader(file, strict=True), None)
                fieldnames = list(items[0]) if header is None else header
                # DictWriter 逐行检查会在中途失败，重试时会重复追加前几行。
                columns = set(fieldnames)
                if not columns or any(row.keys() - columns for row in items):
                    raise ValueError("CSV 数据字段与已有表头不匹配")
                file.seek(0, os.SEEK_END)
                writer = csv.DictWriter(file, fieldnames=fieldnames)
                if header is None:
                    writer.writeheader()
                writer.writerows(items)
                file.flush()
                os.fsync(file.fileno())

            # 记录导出日志
            log.info(
                "共导出 %s 条数据 到 %s.csv (文件路径: %s)", len(items), table, csv_file
            )
            return True

        except (OSError, csv.Error, TypeError, ValueError) as e:
            log.error(
                "CSV写入失败. table: %s, csv_file: %s, error: %s", table, csv_file, e
            )
            return False

    def update_items(
        self,
        table: str,
        items: list[dict[str, Any]],
        update_keys: list[str] | tuple[str, ...] | None = (),
    ) -> bool:
        """更新数据，实现为追加写入。

        注意：CSV文件本身不支持真正的"更新"操作（需要查询后替换）。
        目前的实现是直接追加写入，相当于INSERT操作。

        如果需要真正的UPDATE操作，建议：
        1. 定期重新生成CSV文件
        2. 使用数据库（MySQL/MongoDB）来处理UPDATE
        3. 或在应用层进行去重和更新

        Args:
            table: 表名。
            items: 数据列表，[{}, {}, ...]。
            update_keys: 更新的字段，此实现中未使用。

        Returns:
            是否写入成功。
        """
        # 对于CSV，update操作实现为追加写入
        # 若需要真正的UPDATE操作，建议在应用层处理
        return self.save_items(table, items)

    def close(self) -> None:
        """关闭 pipeline，释放资源。

        在爬虫结束时由ItemBuffer自动调用。
        """
        try:
            # 清理文件锁字典（可选，用于释放内存）
            # 在长期运行的场景下，可能需要定期清理
            pass
        except Exception as e:
            log.error("关闭CSV Pipeline时出错: %s", e)
