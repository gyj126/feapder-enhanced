import datetime
from unittest.mock import Mock

import pytest

import feapder.core.spiders.batch_spider as batch_spider_module
from feapder.core.spiders.batch_spider import BatchSpider

pytestmark = pytest.mark.integration

TASK_TABLE = "batch_spider_it_task"
RECORD_TABLE = "batch_spider_it_record"
REDIS_KEY = "batch_spider_it"


@pytest.fixture
def tables(mysql_db, monkeypatch):
    # record_batch / task_is_done 直接写 os.environ，先登记以便测试后还原
    monkeypatch.setenv("batch_date", "")
    for table in (TASK_TABLE, RECORD_TABLE):
        mysql_db.execute(f"DROP TABLE IF EXISTS {table}")
    mysql_db.execute(
        f"CREATE TABLE {TASK_TABLE} "
        "(id INT PRIMARY KEY, url VARCHAR(32), state INT, category VARCHAR(8))"
    )
    mysql_db.execute(
        f"INSERT INTO {TASK_TABLE} VALUES "
        "(1, 'a', 0, 'x'), (2, 'b', 2, 'x'), (3, 'c', 1, 'x'), "
        "(4, 'd', -1, 'x'), (5, 'e', 1, 'y')"
    )
    yield
    for table in (TASK_TABLE, RECORD_TABLE):
        mysql_db.execute(f"DROP TABLE IF EXISTS {table}")


@pytest.fixture
def make_spider(tables, redis_db):
    def make_spider(**kwargs):
        kwargs.setdefault("batch_interval", 1)
        spider = BatchSpider(
            task_table=TASK_TABLE,
            batch_record_table=RECORD_TABLE,
            batch_name="集成测试批次",
            task_keys=["id", "url"],
            redis_key=REDIS_KEY,
            delete_keys=True,
            **kwargs,
        )
        spider.send_msg = Mock()
        spider.spider_begin = Mock()
        spider.create_batch_record_table()
        return spider

    return make_spider


def set_today(monkeypatch, value):
    monkeypatch.setattr(
        batch_spider_module.tools, "get_current_date", Mock(return_value=value)
    )


def latest_record(mysql_db):
    return mysql_db.find(
        "SELECT date_format(batch_date, '%Y-%m-%d %H:%i'), total_count, done_count, "
        f"fail_count, `interval`, interval_unit, is_done FROM {RECORD_TABLE} "
        "ORDER BY id DESC LIMIT 1"
    )[0]


def states(mysql_db):
    return dict(mysql_db.find(f"SELECT id, state FROM {TASK_TABLE}"))


@pytest.mark.parametrize(
    ("batch_interval", "today", "expected"),
    [
        (1, "2024-01-10", ("2024-01-10 00:00", 5, 0, None, 1.0, "day", 0)),
        (1 / 24, "2024-01-10 08", ("2024-01-10 08:00", 5, 0, None, 1.0, "hour", 0)),
    ],
)
def test_record_batch(
    monkeypatch, make_spider, mysql_db, batch_interval, today, expected
):
    set_today(monkeypatch, today)
    spider = make_spider(batch_interval=batch_interval)

    assert spider.record_batch() == 1

    assert latest_record(mysql_db) == expected
    assert spider.batch_date == today
    spider.spider_begin.assert_called_once()


def test_first_check_records_batch_and_resets_tasks(monkeypatch, make_spider, mysql_db):
    set_today(monkeypatch, "2024-01-10")
    spider = make_spider(task_condition="category = 'x'")

    assert spider.check_batch(is_first_check=True) is False

    assert latest_record(mysql_db)[:3] == ("2024-01-10 00:00", 4, 0)
    assert states(mysql_db) == {1: 0, 2: 0, 3: 0, 4: 0, 5: 1}


def test_update_task_done_count_and_lose_count(monkeypatch, make_spider, mysql_db):
    set_today(monkeypatch, "2024-01-10")
    spider = make_spider(batch_interval=0.5)
    spider.record_batch()

    spider.update_task_done_count()

    assert latest_record(mysql_db) == ("2024-01-10 00:00", 5, 3, 1, 12.0, "hour", 0)
    assert spider.get_lose_task_count() == 2

    spider.update_is_done()
    assert latest_record(mysql_db)[-1] == 1


def test_todo_and_lost_tasks(make_spider, mysql_db):
    spider = make_spider(task_condition="category = 'x'", task_order_by="id desc")

    assert spider.get_todo_task_from_mysql() == [(1, "a")]
    assert spider.get_doing_task_from_mysql() == [(2, "b"), (1, "a")]
    assert spider.reset_lose_task_from_mysql() == 2
    assert states(mysql_db) == {1: 0, 2: 0, 3: 1, 4: -1, 5: 1}


def finish_all_tasks(mysql_db):
    mysql_db.execute(f"UPDATE {TASK_TABLE} SET state = 1")


def test_check_batch_completes_and_task_is_done(monkeypatch, make_spider, mysql_db):
    set_today(monkeypatch, datetime.date.today().strftime("%Y-%m-%d"))
    spider = make_spider(batch_interval=7)
    spider.record_batch()
    assert spider.task_is_done() == 0

    finish_all_tasks(mysql_db)
    spider.update_task_done_count()

    assert spider.check_batch() is True
    assert latest_record(mysql_db)[-1] == 1
    assert spider.task_is_done() == 1

    mysql_db.execute(f"UPDATE {TASK_TABLE} SET state = 0 WHERE id = 1")
    assert spider.task_is_done() is False
    assert latest_record(mysql_db)[-1] == 0


def test_check_batch_starts_next_batch_when_interval_passed(
    monkeypatch, make_spider, mysql_db
):
    set_today(monkeypatch, "2024-01-01")
    spider = make_spider()
    spider.record_batch()
    finish_all_tasks(mysql_db)
    spider.update_task_done_count()

    set_today(monkeypatch, "2024-01-02")
    assert spider.check_batch() is False

    assert latest_record(mysql_db)[:3] == ("2024-01-02 00:00", 5, 0)
    assert set(states(mysql_db).values()) == {0}
    assert spider.batch_date == "2024-01-02"


def test_related_spider_is_done_with_batch_record(make_spider, mysql_db):
    related = f"{RECORD_TABLE}_related"
    mysql_db.execute(f"DROP TABLE IF EXISTS {related}")
    spider = make_spider(related_batch_record=related)
    try:
        spider._batch_record_table = related
        spider.create_batch_record_table()
        assert spider.related_spider_is_done() is True

        mysql_db.execute(f"INSERT INTO {related} (is_done) VALUES (0)")
        assert spider.related_spider_is_done() is False

        mysql_db.execute(f"UPDATE {related} SET is_done = 1")
        assert spider.related_spider_is_done() is True
    finally:
        mysql_db.execute(f"DROP TABLE IF EXISTS {related}")
