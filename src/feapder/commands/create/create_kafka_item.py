"""创建 KafkaItem。

Created on 2026-04-10
"""

from __future__ import annotations

import hashlib
import keyword
import os
import re

from .create_init import CreateInit
from .create_item import CreateItem, deal_file_info


class CreateKafkaItem(CreateItem):
    """以 topic 名称生成 KafkaItem 代码文件。"""

    def __init__(self) -> None:
        """初始化生成器，不连接 MySQL。"""
        # KafkaItem 的字段在 value 中，无需像 CreateItem 一样连接 MySQL 读取表结构
        self._create_init = CreateInit()

    def create(self, topic_name: str) -> None:  # ty: ignore[incompatible-method-override] KafkaItem 只需 topic 名，不读表结构
        """生成可导入的 KafkaItem 模块，保留原始主题名。

        Args:
            topic_name: kafka topic 名称。
        """
        template_path = os.path.abspath(
            os.path.join(__file__, "../../../templates/kafka_item_template.tmpl")
        )
        with open(template_path, encoding="utf-8") as file:
            template = file.read()

        if not re.fullmatch(r"[a-zA-Z0-9_.-]{1,249}", topic_name) or topic_name in {
            ".",
            "..",
        }:
            raise ValueError("无效的 Kafka topic")
        name = re.sub("[.-]", "_", topic_name)
        if (
            not name.lstrip("_")
            or name.lstrip("_")[0].isdigit()
            or keyword.iskeyword(name)
        ):
            name = "topic_" + name
        # 为哈希、_item.py 和字节码缓存文件的后缀预留空间。
        name = name[:200]
        if name != topic_name or name != name.lower():
            name += "_" + hashlib.sha256(topic_name.encode()).hexdigest()[:10]
        template = template.replace(
            "${item_name}", self.convert_table_name_to_hump(name)
        )
        template = template.replace("${command}", topic_name)
        template = template.replace("${topic_name}", topic_name)

        code = deal_file_info(template)
        compile(code, f"{name}_item.py", "exec")
        self.save_template_to_file(code, name)
