"""增强版兼容性与可靠性探针，断言表示期望行为。"""

from __future__ import annotations

from unittest.mock import Mock

import pytest

from feapder import BatchSpider, Request, setting


def test_batch_uses_setting_for_own_queue(monkeypatch):
    from feapder.core import scheduler
    from feapder.core.spiders import batch_spider

    for module, names in (
        (scheduler, ("RedisDB", "Collector", "RequestBuffer", "ItemBuffer")),
        (batch_spider, ("RedisDB", "MysqlDB")),
    ):
        for name in names:
            monkeypatch.setattr(module, name, Mock())
    monkeypatch.setattr(scheduler.Scheduler, "reset_task", Mock())
    monkeypatch.setattr(setting, "REDIS_KEY", "demo")
    monkeypatch.setattr(Request, "cached_redis_key", None)
    spider = BatchSpider("jobs", "batches", "demo", 1, ["id"])
    spider._redisdb.exists_key.side_effect = lambda name: name == "demo:z_requests"
    assert not spider.related_spider_is_done()


@pytest.mark.parametrize(("affected", "expected"), [(None, 0), (0, 1)])
def test_batch_reset_outcome(affected, expected):
    spider = BatchSpider.__new__(BatchSpider)
    spider._batch_name = "demo"
    spider._task_table = "jobs"
    spider._task_state = "state"
    spider._task_condition_prefix_where = ""
    spider._mysqldb = Mock()
    spider._mysqldb.update.return_value = affected
    spider.record_batch = Mock(return_value=1)
    spider.send_msg = Mock()
    spider.have_alive_spider = Mock(return_value=False)
    spider._start_next_batch(is_first_check=True)
    assert spider.record_batch.call_count == expected


def test_nonblocking_exhausted_account(monkeypatch):
    from feapder.network.user_pool import gold_user_pool as gold

    pool = gold.GoldUserPool.__new__(gold.GoldUserPool)
    user = Mock()
    user.is_overwork.return_value = True
    user.is_at_work_time.return_value = True
    user.get_used_for_spider_name.return_value = None
    monkeypatch.setattr(gold, "GoldUser", Mock(return_value=user))

    def read(username):
        if pool._fetch_user_str.call_count > 2:
            pytest.fail("指定账号已达限额，非阻塞调用仍在反复查询")
        return "{}"

    pool._fetch_user_str = Mock(side_effect=read)
    assert pool.get_user(block=False, username="xxx") is None


@pytest.mark.parametrize(
    ("reset", "written", "expected"),
    [(False, 1, False), (None, 1, True), (0, 1, True), (1, 0, False)],
)
def test_first_batch_requires_successful_initialization(reset, written, expected):
    spider = BatchSpider.__new__(BatchSpider)
    spider._batch_name = "demo"
    spider._date_format = "%Y"
    spider._batch_record_table = "batches"
    spider._mysqldb = Mock()
    spider._mysqldb.find.return_value = []
    spider.init_task = Mock(return_value=reset)
    spider.record_batch = Mock(return_value=written)
    spider.send_msg = Mock()
    assert (spider.check_batch() is False) == expected
    assert spider.record_batch.called == (reset is not False)
    assert spider._batch_blocked != expected


@pytest.mark.parametrize(
    "state", ["empty", "overwork", "outside", "exclusive", "interval", "logged_out"]
)
def test_nonblocking_checks_one_round(monkeypatch, state):
    from feapder.network.user_pool import gold_user_pool as gold

    pool = gold.GoldUserPool.__new__(gold.GoldUserPool)
    pool._tab_user_pool = "demo"
    pool._redisdb = Mock()
    pool._redisdb.hkeys.return_value = [] if state == "empty" else ["first", "second"]
    pool._users_id = []
    pool._redisdb.hget.side_effect = ["{}", "{}", AssertionError("extra read")]
    pool.run = Mock(side_effect=AssertionError("login"))
    user = Mock(cookies=state != "logged_out")
    user.is_overwork.return_value = state == "overwork"
    user.is_at_work_time.return_value = state != "outside"
    user.is_time_to_use.return_value = state != "interval"
    pool._is_exclusive_to_other = Mock(return_value=state == "exclusive")
    monkeypatch.setattr(gold, "GoldUser", Mock(return_value=user))
    monkeypatch.setattr(gold.time, "sleep", lambda *_: pytest.fail("sleep"))
    assert pool.get_user(block=False) is None
    assert pool._redisdb.hget.call_count == (0 if state == "empty" else 2)


def test_invalid_seed_stays_in_redis():
    from feapder import TaskSpider

    spider = TaskSpider.__new__(TaskSpider)
    spider._task_table = "seed"
    spider._task_limit = 2
    spider._redisdb = Mock()
    spider._redisdb.zget.return_value = ["{'id':1}", "dict(id=2)"]
    with pytest.raises(ValueError, match="队列记录"):
        spider.get_task_from_redis()
    assert spider._redisdb.zget.call_args.kwargs["is_pop"] is False
    spider._redisdb.zrem.assert_not_called()
