"""创建爬虫。

Created on 2018-08-28 17:38:43
@author: Boris
@email:  boris_liu@foxmail.com
"""

from __future__ import annotations

import getpass
import os
import re

import feapder.utils.tools as tools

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


class CreateSpider:
    """根据爬虫模板生成爬虫代码文件。"""

    def __init__(self) -> None:
        """初始化生成器。"""
        self._create_init = CreateInit()

    def cover_to_underline(self, key: str) -> str:
        """将驼峰格式的名称转为下划线格式，用作文件名。

        Args:
            key: 爬虫名，如 ``TestSpider``。

        Returns:
            下划线格式的名称，如 ``test_spider``。
        """
        regex = "[A-Z]*"
        capitals = re.findall(regex, key)

        if capitals:
            for pos, capital in enumerate(capitals):
                if not capital:
                    continue
                if pos == 0:
                    if len(capital) > 1:
                        key = key.replace(capital, capital.lower() + "_", 1)
                    else:
                        key = key.replace(capital, capital.lower(), 1)
                else:
                    if len(capital) > 1:
                        key = key.replace(capital, "_" + capital.lower() + "_", 1)
                    else:
                        key = key.replace(capital, "_" + capital.lower(), 1)

        return key

    def get_spider_template(self, spider_type: str) -> str:
        """读取爬虫模板。

        Args:
            spider_type: AirSpider、Spider、TaskSpider、BatchSpider 或 FileSpider。

        Returns:
            模板内容。

        Raises:
            ValueError: 不支持的爬虫类型。
        """
        if spider_type == "AirSpider":
            template_path = "air_spider_template.tmpl"
        elif spider_type == "Spider":
            template_path = "spider_template.tmpl"
        elif spider_type == "TaskSpider":
            template_path = "task_spider_template.tmpl"
        elif spider_type == "BatchSpider":
            template_path = "batch_spider_template.tmpl"
        elif spider_type == "FileSpider":
            template_path = "file_spider_template.tmpl"
        else:
            raise ValueError(
                "spider type error, only support AirSpider、Spider、TaskSpider、"
                "BatchSpider、FileSpider"
            )

        template_path = os.path.abspath(
            os.path.join(__file__, "../../../templates", template_path)
        )
        with open(template_path, encoding="utf-8") as file:
            return file.read()

    def create_spider(
        self, spider_template: str, spider_name: str, file_name: str
    ) -> str:
        """用爬虫名和文件名填充爬虫模板。

        Args:
            spider_template: 爬虫模板内容。
            spider_name: 爬虫类名。
            file_name: 爬虫文件名。

        Returns:
            生成的爬虫代码。
        """
        spider_template = spider_template.replace("${spider_name}", spider_name)
        spider_template = spider_template.replace("${file_name}", file_name)
        return deal_file_info(spider_template)

    def save_spider_to_file(
        self, spider: str, spider_name: str, file_name: str
    ) -> None:
        """将爬虫代码写入当前目录。

        文件已存在时询问是否覆盖；当前目录名为 spiders 时同时更新 __init__.py。

        Args:
            spider: 爬虫代码。
            spider_name: 爬虫类名，用于提示信息。
            file_name: 爬虫文件名。
        """
        if os.path.exists(file_name):
            confirm = input(f"{file_name} 文件已存在 是否覆盖 (y/n).  ")
            if confirm != "y":
                print("取消覆盖  退出")
                return

        with open(file_name, "w", encoding="utf-8") as file:
            file.write(spider)
            print(f"\n{spider_name} 生成成功")

        if os.path.basename(os.path.dirname(os.path.abspath(file_name))) == "spiders":
            self._create_init.create()

    def create(self, spider_name: str, spider_type: str) -> None:
        """生成爬虫文件，类名为驼峰格式，文件名为下划线格式。

        爬虫名不符合命名规范时只打印提示。

        Args:
            spider_name: 爬虫名，支持蛇形或驼峰命名。
            spider_type: AirSpider、Spider、TaskSpider、BatchSpider 或 FileSpider。

        Raises:
            ValueError: 不支持的爬虫类型。
        """
        # 检查spider_name
        if not re.search("^[a-zA-Z][a-zA-Z0-9_]*$", spider_name):
            print("爬虫命名不符合规范，请用蛇形或驼峰命名方式")
            return

        underline_format = self.cover_to_underline(spider_name)
        spider_name = tools.key2hump(underline_format)
        file_name = underline_format + ".py"

        print(spider_name, file_name)

        spider_template = self.get_spider_template(spider_type)
        spider = self.create_spider(spider_template, spider_name, file_name)
        self.save_spider_to_file(spider, spider_name, file_name)
