"""feapder retry 命令：重试失败的请求或入库失败的 item。

Created on 2022/11/18 12:33 PM
@author: Boris
@email: boris_liu@foxmail.com
"""

from __future__ import annotations

import argparse

from feapder.core.handle_failed_items import HandleFailedItems
from feapder.core.handle_failed_requests import HandleFailedRequests


def retry_failed_requests(redis_key: str) -> None:
    """将失败的请求重新放回任务队列。

    Args:
        redis_key: 爬虫的 redis 根 key。
    """
    handle_failed_requests = HandleFailedRequests(redis_key)
    handle_failed_requests.reput_failed_requests_to_requests()


def retry_failed_items(redis_key: str) -> None:
    """将入库失败的 item 重新写入数据库。

    Args:
        redis_key: 爬虫的 redis 根 key。
    """
    handle_failed_items = HandleFailedItems(redis_key)
    handle_failed_items.reput_failed_items_to_db()
    handle_failed_items.close()


def parse_args() -> argparse.Namespace:
    """解析 feapder retry 的命令行参数。

    Returns:
        解析结果，包含 request 和 item 两个 redis key，未指定时为 None。
    """
    parser = argparse.ArgumentParser(
        description="重试失败的请求或入库失败的item",
        usage="usage: feapder retry [options] [args]",
    )
    parser.add_argument(
        "-r",
        "--request",
        help="重试失败的request 如 feapder retry --request <redis_key>",
        metavar="",
    )
    parser.add_argument(
        "-i",
        "--item",
        help="重试失败的item 如 feapder retry --item <redis_key>",
        metavar="",
    )
    return parser.parse_args()


def main() -> None:
    """执行 feapder retry 命令，request 与 item 可同时指定。"""
    args = parse_args()
    if args.request:
        retry_failed_requests(args.request)
    if args.item:
        retry_failed_items(args.item)


if __name__ == "__main__":
    main()
