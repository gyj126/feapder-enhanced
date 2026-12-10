"""爬虫启动入口，通过命令行参数选择要运行的爬虫。

只有一个爬虫时可以不使用本文件，直接运行爬虫文件。

查看全部命令::

    python main.py --help

运行示例爬虫::

    python main.py --crawl_demo

添加自己的爬虫时，参照 ``crawl_demo`` 编写启动函数并注册命令行参数。
分布式爬虫 Spider 需要传入 ``redis_key``；批次爬虫 BatchSpider 通常用一个整数参数
区分操作，例如 ``python main.py --crawl_batch 1``::

    def crawl_batch(args: int) -> None:
        spider = BatchDemoSpider(
            task_table="",  # mysql 中的任务表
            batch_record_table="",  # mysql 中的批次记录表
            batch_name="xxx(周全)",  # 批次名字
            batch_interval=7,  # 批次时间，天为单位，若为小时可写 1 / 24
            task_keys=["id", "xxx"],  # 需要获取的任务表字段，可添加多个
            redis_key="xxx:xxxx",  # redis 中存放 request 等信息的根 key
            task_state="state",  # mysql 中任务状态字段
        )
        if args == 1:
            spider.start_monitor_task()  # 下发任务
        elif args == 2:
            spider.start()  # 采集
        elif args == 3:
            spider.init_task()  # 重置任务

    parser.add_argument(
        "--crawl_batch", type=int, nargs=1, choices=[1, 2, 3], function=crawl_batch
    )

Created on {DATE}
@author: {USER}
"""

from __future__ import annotations

from spiders.demo_spider import DemoSpider

from feapder import ArgumentParser


def crawl_demo() -> None:
    """启动示例爬虫。"""
    DemoSpider().start()


if __name__ == "__main__":
    parser = ArgumentParser(description="爬虫启动入口")
    parser.add_argument(
        "--crawl_demo", action="store_true", help="示例爬虫", function=crawl_demo
    )
    parser.start()
