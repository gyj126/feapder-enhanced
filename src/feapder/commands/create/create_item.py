"""根据 MySQL 表结构创建 item。

Created on 2018-08-28 17:38:43
@author: Boris
@email:  boris_liu@foxmail.com
"""

from __future__ import annotations

import getpass
import os
from collections.abc import Iterable, Sequence
from typing import Any

import feapder.utils.tools as tools
from feapder import setting
from feapder.db.mysqldb import MysqlDB

from .create_init import CreateInit


def deal_file_info(file: str) -> str:
    """替换模板中的 {DATE} 和 {USER} 占位符。

    用户名优先取环境变量 FEAPDER_USER，否则取当前登录用户。

    Args:
        file: 模板内容。

    Returns:
        替换后的内容。
    """
    file = file.replace("{DATE}", tools.get_current_date())
    return file.replace("{USER}", os.getenv("FEAPDER_USER") or getpass.getuser())


class CreateItem:
    """读取 MySQL 表结构，生成 Item 或 UpdateItem 代码文件。"""

    def __init__(self) -> None:
        """初始化生成器并按全局配置创建 MySQL 连接。"""
        self._db = MysqlDB()
        self._create_init = CreateInit()

    def select_columns(self, table_name: str) -> Sequence[tuple[Any, ...]]:
        """查询表的字段信息。

        Args:
            table_name: 表名。

        Returns:
            每个字段一行，依次为 COLUMN_NAME、COLUMN_TYPE、IS_NULLABLE、
            COLUMN_DEFAULT、EXTRA、COLUMN_KEY、COLUMN_COMMENT。
        """
        # sql = 'SHOW COLUMNS FROM ' + table_name
        sql = (
            "SELECT COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE, COLUMN_DEFAULT, EXTRA, "
            "COLUMN_KEY, COLUMN_COMMENT FROM INFORMATION_SCHEMA.Columns WHERE "
            f"table_name = '{table_name}' and table_schema = '{setting.MYSQL_DB}'"
        )
        return self._db.find(sql)

    def select_tables_name(self, tables_name: str) -> Sequence[tuple[Any, ...]]:
        """按 LIKE 模式查询当前库中的表名。

        Args:
            tables_name: 表名或 LIKE 模式，如 ``qidian%``。

        Returns:
            匹配的表，每行只有表名一列。
        """
        sql = (
            "select table_name from information_schema.tables where table_name like "
            f"'{tables_name}' and table_schema = '{setting.MYSQL_DB}'"
        )
        return self._db.find(sql)

    def convert_table_name_to_hump(self, table_name: str) -> str:
        """将下划线格式的表名转为首字母大写的驼峰格式。

        Args:
            table_name: 表名。

        Returns:
            驼峰格式的名称，如 ``spider_data`` 转为 ``SpiderData``。
        """
        table_hump_format = ""

        words = table_name.split("_")
        for word in words:
            table_hump_format += word.capitalize()  # 首字母大写

        return table_hump_format

    def get_item_template(self, item_type: str) -> str:
        """读取 item 模板。

        Args:
            item_type: 为 ``"Item"`` 时使用 Item 模板，否则使用 UpdateItem 模板。

        Returns:
            模板内容。
        """
        if item_type == "Item":
            template_path = os.path.abspath(
                os.path.join(__file__, "../../../templates/item_template.tmpl")
            )
        else:
            template_path = os.path.abspath(
                os.path.join(__file__, "../../../templates/update_item_template.tmpl")
            )
        with open(template_path, encoding="utf-8") as file:
            return file.read()

    def create_item(
        self,
        item_template: str,
        columns: Iterable[Sequence[Any]],
        table_name: str,
        support_dict: bool,
    ) -> str:
        """用表结构填充 item 模板。

        自增字段和有默认值的字段生成为注释掉的赋值语句。

        Args:
            item_template: item 模板内容。
            columns: 字段信息，格式同 select_columns 的返回值。
            table_name: 表名。
            support_dict: 是否生成支持字典赋值的写法，即字段取 ``kwargs.get``。

        Returns:
            生成的 item 代码。
        """
        table_name_hump_format = self.convert_table_name_to_hump(table_name)
        # 组装 类名
        item_template = item_template.replace("${item_name}", table_name_hump_format)
        if support_dict:
            item_template = item_template.replace("${command}", table_name + " 1")
        else:
            item_template = item_template.replace("${command}", table_name)
        item_template = item_template.replace("${table_name}", table_name)

        # 组装 属性
        propertys = ""
        for column in columns:
            column_name = column[0]
            column_default = column[3]
            column_extra = column[4]
            column_comment = column[6]

            try:
                column_default = None if column_default == "NULL" else column_default
                value = (
                    f"kwargs.get('{column_name}')"
                    if support_dict
                    else (
                        (column_default != "CURRENT_TIMESTAMP" and column_default)
                        or None
                    )
                    and eval(column_default)
                )
            except (SyntaxError, NameError, TypeError, ValueError, AttributeError):
                # 默认值不是 python 字面量（如 abc、2020-01-01）时按原文生成
                value = (
                    f"kwargs.get('{column_name}')"
                    if support_dict
                    else (
                        (column_default != "CURRENT_TIMESTAMP" and column_default)
                        or None
                    )
                    and column_default
                )

            if column_extra == "auto_increment" or column_default is not None:
                propertys += f"# self.{column_name} = {value}"

            else:
                if value is None or isinstance(value, (float, int)) or support_dict:
                    propertys += f"self.{column_name} = {value}"
                else:
                    propertys += f"self.{column_name} = '{value}'"

            if column_comment:
                propertys += f"  # {column_comment}"
            propertys += "\n" + " " * 8

        item_template = item_template.replace("${propertys}", propertys.strip())
        return deal_file_info(item_template)

    def save_template_to_file(self, item_template: str, table_name: str) -> None:
        """将 item 代码写入当前目录的 ``<table_name>_item.py``。

        文件已存在时询问是否覆盖；当前目录名为 items 时同时更新 __init__.py。

        Args:
            item_template: item 代码。
            table_name: 表名。
        """
        item_file = table_name + "_item.py"
        if os.path.exists(item_file):
            confirm = input(f"{item_file} 文件已存在 是否覆盖 (y/n).  ")
            if confirm != "y":
                print("取消覆盖  退出")
                return

        with open(item_file, "w", encoding="utf-8") as file:
            file.write(item_template)
            print(f"\n{item_file} 生成成功")

        if os.path.basename(os.path.dirname(os.path.abspath(item_file))) == "items":
            self._create_init.create()

    def create(self, tables_name: str, item_type: str, support_dict: bool) -> None:
        """为匹配的每张表生成 item 文件。

        Args:
            tables_name: 表名或 LIKE 模式，如 ``spider_%``。
            item_type: ``"Item"`` 或 ``"UpdateItem"``。
            support_dict: 是否生成支持字典赋值的写法。

        Raises:
            KeyError: 没有匹配的表。
        """
        input_tables_name = tables_name

        tables = self.select_tables_name(tables_name)
        if not tables:
            print(tables)
            tip = f"mysql数据库中无 {input_tables_name} 表 "
            raise KeyError(tip)

        for table_name in tables:
            table_name = table_name[0]

            columns = self.select_columns(table_name)
            item_template = self.get_item_template(item_type)
            item_template = self.create_item(
                item_template, columns, table_name, support_dict
            )
            self.save_template_to_file(item_template, table_name)
