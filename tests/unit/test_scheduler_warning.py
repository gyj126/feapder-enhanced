import threading
import time
from unittest.mock import Mock

import pytest

import feapder.setting as setting
from feapder.buffer.item_buffer import ItemBuffer
from feapder.core.parser_control import ParserControl
from feapder.core.scheduler import Scheduler


@pytest.fixture(autouse=True)
def warning_settings(monkeypatch):
    monkeypatch.setattr(setting, "WARNING_FAILED_COUNT", 1000)
    monkeypatch.setattr(setting, "WARNING_SUCCESS_RATE", 0.8)
    monkeypatch.setattr(setting, "WARNING_SUCCESS_RATE_MIN_COUNT", 100)
    monkeypatch.setattr(setting, "WARNING_CHECK_TASK_COUNT_INTERVAL", 1200)
    monkeypatch.setattr(setting, "EXPORT_DATA_MAX_FAILED_TIMES", 10)
    monkeypatch.setattr(setting, "EXPORT_DATA_MAX_RETRY_TIMES", 100)
    monkeypatch.setattr(setting, "ITEM_FILTER_ENABLE", False)


def make_scheduler(monkeypatch, task_status=(0, 0, 0), export_failed_times=0):
    monkeypatch.setattr(
        ParserControl, "get_task_status_count", Mock(return_value=task_status)
    )
    scheduler = Scheduler.__new__(Scheduler)
    scheduler._last_check_task_status_time = 0
    scheduler._last_export_failed_times = 0
    scheduler._last_check_task_count_time = time.time()
    scheduler._last_task_count = 0
    scheduler._spider_name = "MySpider"
    scheduler._tab_failed_requests = "failed"
    scheduler._tab_requests = "requests"
    scheduler._redisdb = Mock(zget_count=Mock(return_value=0))
    scheduler._item_buffer = Mock(export_falied_times=export_failed_times)
    scheduler.send_msg = Mock()
    return scheduler


def check(scheduler):
    # check_task_status 每 60 秒最多检查一次
    scheduler._last_check_task_status_time = 0
    scheduler.check_task_status()


def sent_prefixes(scheduler):
    return [c.kwargs["message_prefix"] for c in scheduler.send_msg.call_args_list]


@pytest.mark.parametrize(
    ("failed", "success", "alerted"),
    [
        (60, 39, False),  # 样本数 99 < 100，不计算成功率
        (60, 40, True),  # 样本数 100，成功率 0.4
        (20, 80, False),  # 成功率 0.8 不低于阈值
    ],
)
def test_success_rate_warning(monkeypatch, failed, success, alerted):
    scheduler = make_scheduler(monkeypatch, task_status=(failed, success, 0))

    check(scheduler)

    assert ("《MySpider》爬虫当前请求成功率报警" in sent_prefixes(scheduler)) is alerted


def test_export_failed_warning_only_on_new_failures(monkeypatch):
    scheduler = make_scheduler(monkeypatch, export_failed_times=11)

    check(scheduler)
    check(scheduler)
    scheduler._item_buffer.export_falied_times = 12
    check(scheduler)

    messages = [c.args[0] for c in scheduler.send_msg.call_args_list]
    assert len(messages) == 2
    assert "失败次数：11" in messages[0]
    assert "失败次数：12" in messages[1]
    assert sent_prefixes(scheduler) == ["《MySpider》爬虫导出数据失败"] * 2


@pytest.mark.parametrize(
    ("redis_key", "alerted"), [("spider:key", False), ("air_spider", True)]
)
def test_item_buffer_export_failed_warning(monkeypatch, redis_key, alerted):
    send_msg = Mock()
    monkeypatch.setattr("feapder.buffer.item_buffer.tools.send_msg", send_msg)
    monkeypatch.setattr(
        ItemBuffer, "_ItemBuffer__pick_items", Mock(side_effect=[{"table": [{}]}, {}])
    )
    monkeypatch.setattr(
        ItemBuffer, "_ItemBuffer__export_to_db", Mock(return_value=False)
    )
    buffer = ItemBuffer.__new__(ItemBuffer)
    buffer._redis_key = redis_key
    buffer.export_falied_times = 10
    buffer.export_retry_times = 0
    buffer._item_pipelines = {}

    buffer._ItemBuffer__add_item_to_db([], [], [], [], [])

    assert buffer.export_falied_times == 11
    assert send_msg.called is alerted


def test_task_status_count_is_thread_safe(monkeypatch):
    for name in ("_success_task_count", "_failed_task_count", "_total_task_count"):
        monkeypatch.setattr(ParserControl, name, 0)

    def incr():
        for _ in range(10000):
            ParserControl.incr_task_status_count(success=1, total=1)

    threads = [threading.Thread(target=incr) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert ParserControl.get_task_status_count() == (0, 80000, 80000)
