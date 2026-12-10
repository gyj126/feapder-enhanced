"""Created on 2020/4/21 10:41 PM
---------
@summary:
---------
@author: Boris
@email: boris_liu@foxmail.com
"""

import os
import re
import sys

sys.path.insert(0, re.sub(r"([\\/]items$)|([\\/]spiders$)", "", os.getcwd()))

__all__ = [
    "AirSpider",
    "ArgumentParser",
    "BaseParser",
    "BatchParser",
    "BatchSpider",
    "FileSpider",
    "FileTaskStats",
    "Item",
    "KafkaItem",
    "Request",
    "Response",
    "Spider",
    "TaskParser",
    "TaskSpider",
    "UpdateItem",
]

from feapder.core.base_parser import BaseParser, BatchParser, TaskParser
from feapder.core.spiders import AirSpider, BatchSpider, FileSpider, Spider, TaskSpider
from feapder.core.spiders.file_spider import FileTaskStats
from feapder.network.item import Item, KafkaItem, UpdateItem
from feapder.network.request import Request
from feapder.network.response import Response
from feapder.utils.custom_argparse import ArgumentParser
