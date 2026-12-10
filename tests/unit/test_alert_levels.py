from unittest.mock import Mock

import pytest

import feapder.setting as setting
from feapder.core.spiders.batch_spider import BatchSpider
from feapder.core.spiders.task_spider import TaskSpider
from feapder.utils import tools


@pytest.fixture
def channel(monkeypatch):
    for name in (
        "WECHAT_WARNING_URL",
        "FEISHU_WARNING_URL",
        "QMSG_WARNING_URL",
        "EMAIL_RECEIVER",
    ):
        monkeypatch.setattr(setting, name, "")
    monkeypatch.setattr(setting, "DINGDING_WARNING_URL", "https://example.com/hook")
    warning = Mock()
    monkeypatch.setattr(tools, "dingding_warning", warning)
    return warning


@pytest.mark.parametrize(
    ("threshold", "level", "sent"),
    [
        ("INFO", "info", True),
        ("WARNING", "info", False),
        ("WARNING", "warning", True),
        ("WARNING", "error", True),
        ("ERROR", "warning", False),
        ("ERROR", "error", True),
        # 兼容旧配置与旧调用：无法识别的阈值全量发送，无法识别的等级按 INFO
        ("DEBUG", "info", True),
        (None, "info", True),
        ("WARNING", "debug", False),
        ("INFO", "debug", True),
    ],
)
def test_send_msg_level_threshold(monkeypatch, channel, threshold, level, sent):
    monkeypatch.setattr(setting, "WARNING_LEVEL", threshold)

    tools.send_msg("msg", level=level)

    assert channel.called is sent


@pytest.mark.parametrize(
    ("spider_cls", "name_attr", "entry"),
    [
        (TaskSpider, "name", "is_reach_next_spider_time"),
        (BatchSpider, "_batch_name", "create_batch_record_table"),
    ],
)
def test_main_thread_error_prefix_is_formatted(
    monkeypatch, spider_cls, name_attr, entry
):
    spider = spider_cls.__new__(spider_cls)
    if name_attr == "_batch_name":
        spider._batch_name = "MySpider"
    else:
        monkeypatch.setattr(spider_cls, "name", "MySpider", raising=False)
    setattr(spider, entry, Mock(side_effect=RuntimeError("boom")))
    spider.send_msg = Mock()
    monkeypatch.setattr("os._exit", Mock(side_effect=SystemExit))

    with pytest.raises(SystemExit):
        spider.run()

    assert spider.send_msg.call_args.kwargs == {
        "level": "error",
        "message_prefix": "《MySpider》爬虫异常结束",
    }
