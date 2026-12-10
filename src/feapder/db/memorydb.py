"""基于内存的队列，代替 redis。

Created on 2020/4/21 11:42 PM
@author: Boris
@email: boris_liu@foxmail.com
"""

from __future__ import annotations

from queue import Empty, PriorityQueue
from typing import Any

from feapder import setting


class MemoryDB:
    """基于优先级队列的内存任务队列。"""

    def __init__(self) -> None:
        """创建队列，最大长度为 setting.TASK_MAX_CACHED_SIZE。"""
        self.priority_queue = PriorityQueue(maxsize=setting.TASK_MAX_CACHED_SIZE)

    def add(self, item: object, ignore_max_size: bool = False) -> None:
        """添加任务。

        Args:
            item: 数据，支持小于号比较的类或者 (priority, item)。
            ignore_max_size: queue 满时是否等待，为 True 时无视队列的 maxsize，
                直接往里塞。
        """
        if ignore_max_size:
            self.priority_queue._put(item)
            self.priority_queue.unfinished_tasks += 1
        else:
            self.priority_queue.put(item)

    def get(self) -> Any:  # noqa: ANN401 队列中可存放任意可比较的对象
        """获取优先级最高的任务，最多等待 1 秒。

        Returns:
            任务；1 秒内没有任务时返回 None。
        """
        try:
            return self.priority_queue.get(timeout=1)
        except Empty:
            return None

    def empty(self) -> bool:
        """判断队列是否为空。

        Returns:
            队列是否为空。
        """
        return self.priority_queue.empty()
