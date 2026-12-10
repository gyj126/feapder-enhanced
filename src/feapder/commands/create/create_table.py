"""根据 json 生成 MySQL 表。

Created on 2018-08-28 17:38:43
@author: Boris
@email:  boris_liu@foxmail.com
"""

from __future__ import annotations

import time

import pyperclip

import feapder.setting as setting
import feapder.utils.tools as tools
from feapder.db.mysqldb import MysqlDB
from feapder.utils.tools import key2underline

_COLUMN_TEMPLATE = "`{key}` {key_type} COMMENT '{comment}',\n                "


class CreateTable:
    """读取剪切板中的 json，交互式生成 MySQL 建表语句并执行。"""

    def __init__(self) -> None:
        """初始化生成器并按全局配置创建 MySQL 连接。"""
        self._db = MysqlDB()

    def is_valid_date(self, date: str) -> bool:
        """判断字符串是否为 ``%Y-%m-%d`` 或 ``%Y-%m-%d %H:%M:%S`` 格式的日期。

        Args:
            date: 待判断的字符串。

        Returns:
            是合法日期时为 True。
        """
        try:
            if ":" in date:
                time.strptime(date, "%Y-%m-%d %H:%M:%S")
            else:
                time.strptime(date, "%Y-%m-%d")
            return True
        except ValueError:
            return False

    def get_key_type(self, value: object) -> str:
        """根据 json 值推断 MySQL 字段类型。

        Args:
            value: json 中的值。

        Returns:
            MySQL 字段类型，如 ``int``、``varchar(255)``。
        """
        if isinstance(value, int):
            key_type = "int"
        elif isinstance(value, float):
            key_type = "double"
        elif isinstance(value, str):
            if self.is_valid_date(value):
                key_type = "datetime" if ":" in value else "date"
            elif len(value) > 50:
                key_type = "text"
            else:
                key_type = "varchar(255)"
        elif isinstance(value, (dict, list)):
            key_type = "longtext"
        else:
            key_type = "varchar(255)"

        return key_type

    def get_data(self) -> object:
        """提示用户复制 json 后读取剪切板、回显并解析。

        Returns:
            解析后的 json 值。
        """
        input("请复制json格式数据, 复制后按任意键读取剪切板内容\n")

        text = pyperclip.paste()
        print(text + "\n")

        return tools.get_json(text)

    def _column_definitions(self, data: dict[str, object]) -> str:
        """把 json 的每个字段转为建表语句中的列定义。

        字段名转为下划线格式，名为 id 的字段改名为 data_id。
        """
        other_key = ""
        for key, value in data.items():
            column = key2underline(key)
            comment = ""
            if column == "id":
                column = "data_id"
                comment = "原始数据id"
            other_key += _COLUMN_TEMPLATE.format(
                key=column, key_type=self.get_key_type(value), comment=comment
            )
        return other_key

    @staticmethod
    def _ask_yes_no(prompt: str) -> bool:
        """反复询问直到用户输入 y 或 n。"""
        while True:
            answer = input(prompt)
            if answer in ("y", "n"):
                return answer == "y"

    def _ask_unique_index(self) -> str:
        """交互式设置唯一索引，返回索引定义，不设置时返回空字符串。"""
        while True:
            if not self._ask_yes_no("是否设置唯一索引（y/n）:"):
                return ""
            unique = input("请设置唯一索引, 多个逗号间隔\n等待输入：\n").replace(
                "，", ","
            )
            if unique:
                columns = "`,`".join(unique.split(","))
                return f"UNIQUE `idx` USING BTREE (`{columns}`) comment '',"

    def create(self, table_name: str) -> None:
        """生成并执行建表语句。

        依次询问是否添加批次字段 batch_date、是否设置唯一索引。字段名转为下划线格式，
        名为 id 的字段改名为 data_id，并自动添加自增主键 id 和采集时间 crawl_time。

        Args:
            table_name: 表名。

        Raises:
            Exception: 剪切板中的 json 不是对象。
        """
        # 输入表字段
        data = self.get_data()

        if not isinstance(data, dict):
            raise Exception("表数据格式不正确")

        # 拼接表结构
        sql = """
            CREATE TABLE `{db}`.`{table_name}` (
                `id` bigint(20) unsigned NOT NULL AUTO_INCREMENT COMMENT 'id主键',
                {other_key}
                `crawl_time` datetime DEFAULT CURRENT_TIMESTAMP COMMENT '采集时间',
                {unique}
                PRIMARY KEY (`id`)
            ) COMMENT='';
        """

        other_key = self._column_definitions(data)
        print("\n")
        if self._ask_yes_no("是否添加批次字段 batch_date（y/n）:"):
            other_key += _COLUMN_TEMPLATE.format(
                key="batch_date", key_type="date", comment="批次时间"
            )
        print("\n")
        unique = self._ask_unique_index()

        sql = sql.format(
            db=setting.MYSQL_DB,
            table_name=table_name,
            other_key=other_key.strip(),
            unique=unique,
        )
        print(sql)
        result = self._db.execute(sql)
        # 建立表成功。受影响的行数为 0，因此返回0
        if result == 0:
            print(f"\n{table_name} 创建成功")
            print("注意手动检查下字段类型，确保无误！！！")
        else:
            print(f"\n{table_name} 创建失败")
