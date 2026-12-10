"""feapder create 命令：生成项目、爬虫、item 等代码或配置。

Created on 2021/2/8 11:21 上午
@author: Boris
@email: boris_liu@foxmail.com
"""

from __future__ import annotations

import argparse
from typing import Callable

from terminal_layout import Fore
from terminal_layout.extensions.choice import Choice, StringStyle

import feapder.setting as setting
from feapder.commands.create import (
    CreateCookies,
    CreateInit,
    CreateItem,
    CreateJson,
    CreateKafkaItem,
    CreateParams,
    CreateProject,
    CreateSetting,
    CreateSpider,
    CreateTable,
)


def _build_parser() -> argparse.ArgumentParser:
    """构建 feapder create 的参数解析器。"""
    spider = argparse.ArgumentParser(description="生成器")

    spider.add_argument(
        "-p",
        "--project",
        help="创建项目 如 feapder create -p <project_name>",
        metavar="",
    )
    spider.add_argument(
        "-s",
        "--spider",
        help="创建爬虫 如 feapder create -s <spider_name>",
        metavar="",
    )
    spider.add_argument(
        "-i",
        "--item",
        help=(
            "创建item 如 feapder create -i <table_name> 支持模糊匹配 如 feapder create "
            "-i %%table_name%%"
        ),
        metavar="",
    )
    spider.add_argument(
        "-t",
        "--table",
        help="根据json创建表 如 feapder create -t <table_name>",
        metavar="",
    )
    spider.add_argument(
        "-init", help="创建__init__.py 如 feapder create -init", action="store_true"
    )
    spider.add_argument("-j", "--json", help="创建json", action="store_true")
    spider.add_argument("-sj", "--sort_json", help="创建有序json", action="store_true")
    spider.add_argument("-c", "--cookies", help="创建cookie", action="store_true")
    spider.add_argument("--params", help="解析地址中的参数", action="store_true")
    spider.add_argument(
        "--setting",
        help="创建全局配置文件feapder create --setting",
        action="store_true",
    )

    # 指定数据库
    spider.add_argument("--host", type=str, help="mysql 连接地址", metavar="")
    spider.add_argument("--port", type=str, help="mysql 端口", metavar="")
    spider.add_argument("--username", type=str, help="mysql 用户名", metavar="")
    spider.add_argument("--password", type=str, help="mysql 密码", metavar="")
    spider.add_argument("--db", type=str, help="mysql 数据库名", metavar="")
    return spider


def _override_mysql_setting(args: argparse.Namespace) -> None:
    """用命令行指定的 MySQL 连接参数覆盖全局配置。"""
    if args.host:
        setting.MYSQL_IP = args.host
    if args.port:
        setting.MYSQL_PORT = int(args.port)
    if args.username:
        setting.MYSQL_USER_NAME = args.username
    if args.password:
        setting.MYSQL_USER_PASS = args.password
    if args.db:
        setting.MYSQL_DB = args.db


def _create_item(item_name: str) -> None:
    """交互式选择 Item 类型并生成 item，取消选择则不生成。"""
    choice = Choice(
        "请选择Item类型",
        [
            "Item",
            "Item 支持字典赋值",
            "UpdateItem",
            "UpdateItem 支持字典赋值",
            "KafkaItem table_name为topic名称",
        ],
        icon_style=StringStyle(fore=Fore.green),
        selected_style=StringStyle(fore=Fore.green),
    ).get_choice()
    if not choice:
        return

    index, _value = choice
    if index == 4:
        CreateKafkaItem().create(item_name)
        return
    item_type = "Item" if index <= 1 else "UpdateItem"
    CreateItem().create(item_name, item_type, index in (1, 3))


def _create_spider(spider_name: str) -> None:
    """交互式选择爬虫模板并生成爬虫，取消选择则不生成。"""
    choice = Choice(
        "请选择爬虫模板",
        ["AirSpider", "Spider", "TaskSpider", "BatchSpider", "FileSpider"],
        icon_style=StringStyle(fore=Fore.green),
        selected_style=StringStyle(fore=Fore.green),
    ).get_choice()
    if not choice:
        return

    _index, spider_type = choice
    CreateSpider().create(spider_name, spider_type)


def main() -> None:
    """解析 feapder create 的命令行参数并执行对应的生成器。

    指定 MySQL 连接参数时会覆盖全局配置；创建 item 和爬虫时会交互式选择模板，
    取消选择则不生成。同时指定多个操作时只执行优先级最高的一个，未指定任何操作时
    打印帮助信息。
    """
    parser = _build_parser()
    args = parser.parse_args()
    _override_mysql_setting(args)

    # 按优先级排列，只执行第一个被指定的操作
    actions: list[tuple[object, Callable[[], object]]] = [
        (args.item, lambda: _create_item(args.item)),
        (args.spider, lambda: _create_spider(args.spider)),
        (args.project, lambda: CreateProject().create(args.project)),
        (args.table, lambda: CreateTable().create(args.table)),
        (args.init, lambda: CreateInit().create()),
        (args.json, lambda: CreateJson().create()),
        (args.sort_json, lambda: CreateJson().create(sort_keys=True)),
        (args.cookies, lambda: CreateCookies().create()),
        (args.setting, lambda: CreateSetting().create()),
        (args.params, lambda: CreateParams().create()),
    ]
    for enabled, action in actions:
        if enabled:
            action()
            return
    parser.print_help()


if __name__ == "__main__":
    main()
