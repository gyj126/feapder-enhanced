"""Debug 爬虫的调试配置不得写回共享的类属性，泄漏给之后创建的爬虫。"""

from unittest.mock import Mock

import pytest

import feapder.setting as setting
from feapder.core import scheduler as scheduler_module
from feapder.core.scheduler import Scheduler
from feapder.core.spiders.batch_spider import BatchSpider, DebugBatchSpider
from feapder.core.spiders.file_spider import DebugFileSpider, FileSpider
from feapder.core.spiders.spider import CONSOLE_PIPELINE_PATH, DebugSpider, Spider
from feapder.core.spiders.task_spider import DebugTaskSpider, TaskSpider
from feapder.network.request import Request

DEBUG_CASES = [
    pytest.param(
        DebugSpider, Spider, {"request": Request("https://example.com")}, id="spider"
    ),
    pytest.param(DebugBatchSpider, BatchSpider, {"task_id": 1}, id="batch"),
    pytest.param(DebugTaskSpider, TaskSpider, {"task_id": 1}, id="task"),
    pytest.param(DebugFileSpider, FileSpider, {"task_id": 1}, id="file"),
]


@pytest.fixture(autouse=True)
def isolated_scheduler_setting(monkeypatch):
    monkeypatch.setattr(Scheduler, "__custom_setting__", {})


def make_debug_spider(monkeypatch, debug_cls, parent_cls, kwargs, **extra):
    monkeypatch.setattr(parent_cls, "__init__", Mock())
    with pytest.warns(Warning, match="debug"):
        return debug_cls(redis_key="rk", **kwargs, **extra)


@pytest.mark.parametrize(("debug_cls", "parent_cls", "kwargs"), DEBUG_CASES)
def test_debug_spider_does_not_leak_into_later_normal_spider(
    monkeypatch, debug_cls, parent_cls, kwargs
):
    class NormalSpider(parent_cls):
        pass

    debug_setting = dict(debug_cls.__debug_custom_setting__)

    make_debug_spider(monkeypatch, debug_cls, parent_cls, kwargs)

    assert NormalSpider.__custom_setting__ == {}
    assert Scheduler.__custom_setting__ == {}
    assert debug_cls.__debug_custom_setting__ == debug_setting


def test_scheduler_applies_debug_setting_to_global_setting(monkeypatch):
    for name in ("RequestBuffer", "ItemBuffer", "Collector", "RedisDB"):
        monkeypatch.setattr(scheduler_module, name, Mock())
    monkeypatch.setattr(Scheduler, "init_metrics", lambda self: None)
    monkeypatch.setattr(Scheduler, "reset_task", lambda self: None)
    monkeypatch.setattr(Scheduler, "delete_tables", Mock())
    monkeypatch.setattr(Request, "cached_redis_key", None)
    for key in [*DebugSpider.__debug_custom_setting__, "ITEM_PIPELINES"]:
        monkeypatch.setattr(setting, key, getattr(setting, key, None), raising=False)

    with pytest.warns(Warning, match="debug"):
        DebugSpider(request=Request("https://example.com"), redis_key="rk")

    assert setting.ITEM_PIPELINES == [CONSOLE_PIPELINE_PATH]
    assert setting.SPIDER_THREAD_COUNT == 1
    Scheduler.delete_tables.assert_called_once_with(True)
    assert Scheduler.__custom_setting__ == {}


@pytest.mark.parametrize(("debug_cls", "parent_cls", "kwargs"), DEBUG_CASES)
def test_debug_spider_effective_setting(monkeypatch, debug_cls, parent_cls, kwargs):
    monkeypatch.setattr(
        Scheduler, "__custom_setting__", {"SPIDER_THREAD_COUNT": 9, "OTHER": 1}
    )

    console = make_debug_spider(monkeypatch, debug_cls, parent_cls, kwargs)
    to_db = make_debug_spider(
        monkeypatch, debug_cls, parent_cls, kwargs, save_to_db=True
    )

    custom_setting = console._custom_setting()
    assert custom_setting["ITEM_PIPELINES"] == [CONSOLE_PIPELINE_PATH]
    assert custom_setting["SPIDER_THREAD_COUNT"] == 1
    assert custom_setting["DELETE_KEYS"] is True
    assert custom_setting["OTHER"] == 1
    assert "ITEM_PIPELINES" not in to_db._custom_setting()
