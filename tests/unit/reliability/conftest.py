"""增强版兼容性与可靠性探针，断言表示期望行为。"""

from __future__ import annotations

from unittest.mock import Mock

import pytest

from feapder import setting
from feapder.buffer.item_buffer import ItemBuffer
from feapder.core.parser_control import AirSpiderParserControl, ParserControl
from feapder.utils import tools


@pytest.fixture(autouse=True)
def isolate(monkeypatch):
    for name, value in {
        "ITEM_PIPELINES": [],
        "ITEM_FILTER_ENABLE": False,
        "REQUEST_FILTER_ENABLE": False,
        "RESPONSE_CACHED_ENABLE": False,
        "RESPONSE_CACHED_USED": False,
        "SPIDER_SLEEP_TIME": 0,
        "SAVE_FAILED_REQUEST": True,
        "EXPORT_DATA_MAX_FAILED_TIMES": 10,
    }.items():
        monkeypatch.setattr(setting, name, value)
    monkeypatch.setattr(setting, "INFLUXDB_URL", None)
    monkeypatch.setattr(tools, "send_msg", Mock())
    monkeypatch.setattr(ItemBuffer, "_ItemBuffer__redis_db", Mock(), raising=False)
    for control in (ParserControl, AirSpiderParserControl):
        for key in ("_success_task_count", "_failed_task_count", "_total_task_count"):
            monkeypatch.setattr(control, key, 0)
    monkeypatch.setattr(ParserControl, "_hook_parsers", set(), raising=False)
