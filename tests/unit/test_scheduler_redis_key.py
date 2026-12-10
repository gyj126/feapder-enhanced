from unittest.mock import Mock

import pytest

import feapder.setting as setting
from feapder.core import scheduler as scheduler_module
from feapder.core.scheduler import Scheduler
from feapder.network.request import Request


@pytest.fixture
def patched(monkeypatch):
    recorded = {}
    for name in ("RequestBuffer", "ItemBuffer", "Collector"):
        cls = Mock(
            side_effect=lambda *args, _name=name, **kw: (
                recorded.setdefault(_name, args) and Mock()
            )
        )
        monkeypatch.setattr(scheduler_module, name, cls)
    monkeypatch.setattr(scheduler_module, "RedisDB", Mock())
    monkeypatch.setattr(Scheduler, "init_metrics", lambda self: None)
    monkeypatch.setattr(Scheduler, "reset_task", lambda self: None)
    monkeypatch.setattr(Scheduler, "__custom_setting__", {}, raising=False)
    monkeypatch.setattr(setting, "DELETE_KEYS", None)
    monkeypatch.setattr(Request, "cached_redis_key", None)
    return recorded


def test_redis_key_from_setting_is_used_everywhere(patched, monkeypatch):
    monkeypatch.setattr(setting, "REDIS_KEY", "from_setting")

    scheduler = Scheduler()

    assert scheduler._redis_key == "from_setting"
    assert patched["RequestBuffer"][0] == "from_setting"
    assert patched["ItemBuffer"][0] == "from_setting"
    assert patched["Collector"][0] == "from_setting"
    assert scheduler._tab_requests == "from_setting:z_requests"
    assert scheduler._tab_failed_requests == "from_setting:z_failed_requests"
    assert Request.cached_redis_key == "from_setting"


def test_explicit_redis_key_wins(patched, monkeypatch):
    monkeypatch.setattr(setting, "REDIS_KEY", "from_setting")

    scheduler = Scheduler(redis_key="explicit")

    assert patched["RequestBuffer"][0] == "explicit"
    assert scheduler._tab_requests == "explicit:z_requests"
