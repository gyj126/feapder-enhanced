# -*- coding: utf-8 -*-
"""
Created on 2026-04-10
---------
@summary: 创建KafkaItem
---------
"""

import os

from .create_init import CreateInit
from .create_item import CreateItem, deal_file_info


class CreateKafkaItem(CreateItem):
    def __init__(self):
        # KafkaItem 的字段在 message 中，无需像 CreateItem 一样连接 MySQL 读取表结构
        self._create_init = CreateInit()

    def create(self, topic_name):
        template_path = os.path.abspath(
            os.path.join(__file__, "../../../templates/kafka_item_template.tmpl")
        )
        with open(template_path, "r", encoding="utf-8") as file:
            template = file.read()

        template = template.replace(
            "${item_name}", self.convert_table_name_to_hump(topic_name)
        )
        template = template.replace("${command}", topic_name)
        template = template.replace("${table_name}", topic_name)

        self.save_template_to_file(deal_file_info(template), topic_name)
