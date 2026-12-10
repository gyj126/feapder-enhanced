"""创建 KafkaItem。

Created on 2026-04-10
"""

from __future__ import annotations

import os

from .create_init import CreateInit
from .create_item import CreateItem, deal_file_info


class CreateKafkaItem(CreateItem):
    """以 topic 名称生成 KafkaItem 代码文件。"""

    def __init__(self) -> None:
        """初始化生成器，不连接 MySQL。"""
        # KafkaItem 的字段在 message 中，无需像 CreateItem 一样连接 MySQL 读取表结构
        self._create_init = CreateInit()

    def create(self, topic_name: str) -> None:  # ty: ignore[incompatible-method-override] KafkaItem 只需 topic 名，不读表结构
        """生成 ``<topic_name>_item.py``。

        Args:
            topic_name: kafka topic 名称，同时作为 item 的表名。
        """
        template_path = os.path.abspath(
            os.path.join(__file__, "../../../templates/kafka_item_template.tmpl")
        )
        with open(template_path, encoding="utf-8") as file:
            template = file.read()

        template = template.replace(
            "${item_name}", self.convert_table_name_to_hump(topic_name)
        )
        template = template.replace("${command}", topic_name)
        template = template.replace("${table_name}", topic_name)

        self.save_template_to_file(deal_file_info(template), topic_name)
