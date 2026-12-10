"""feapder create 子命令的各类生成器。"""

__all__ = [
    "CreateCookies",
    "CreateInit",
    "CreateItem",
    "CreateJson",
    "CreateKafkaItem",
    "CreateParams",
    "CreateProject",
    "CreateSetting",
    "CreateSpider",
    "CreateTable",
]

from .create_cookies import CreateCookies
from .create_init import CreateInit
from .create_item import CreateItem
from .create_json import CreateJson
from .create_kafka_item import CreateKafkaItem
from .create_params import CreateParams
from .create_project import CreateProject
from .create_setting import CreateSetting
from .create_spider import CreateSpider
from .create_table import CreateTable
