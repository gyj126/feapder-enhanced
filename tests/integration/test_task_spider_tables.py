from unittest.mock import Mock

import pytest

import feapder.setting as setting
from feapder.core.spiders.task_spider import TaskSpider
from feapder.network.request import Request

pytestmark = pytest.mark.integration

TASK_TABLE = "task_spider_it_task"
RELATED_RECORD = "task_spider_it_related_record"
REDIS_KEY = "task_spider_it"


class UrlTaskSpider(TaskSpider):
    def start_requests(self, task):
        yield Request(f"https://localhost/{task.url}", task_id=task.id)


@pytest.fixture
def task_table(mysql_db):
    mysql_db.execute(f"DROP TABLE IF EXISTS {TASK_TABLE}")
    mysql_db.execute(
        f"CREATE TABLE {TASK_TABLE} "
        "(id INT PRIMARY KEY, url VARCHAR(32), state INT, category VARCHAR(8))"
    )
    mysql_db.execute(
        f"INSERT INTO {TASK_TABLE} VALUES "
        "(1, 'a', 0, 'x'), (2, 'b', 0, 'x'), (3, 'c', 0, 'y'), "
        "(4, 'd', 2, 'x'), (5, 'e', 1, 'x')"
    )
    yield TASK_TABLE
    mysql_db.execute(f"DROP TABLE IF EXISTS {TASK_TABLE}")


@pytest.fixture
def make_spider(redis_db):
    def make_spider(**kwargs):
        kwargs.setdefault("task_table", TASK_TABLE)
        kwargs.setdefault("task_keys", ["id", "url"])
        return UrlTaskSpider(redis_key=REDIS_KEY, delete_keys=True, **kwargs)

    return make_spider


def states(mysql_db):
    return dict(mysql_db.find(f"SELECT id, state FROM {TASK_TABLE}"))


def test_get_todo_task_marks_selected_tasks_doing(task_table, make_spider, mysql_db):
    spider = make_spider(task_condition="category = 'x'", task_order_by="id desc")
    spider._task_limit = 1

    assert spider.get_todo_task_from_mysql() == [(2, "b")]

    assert states(mysql_db) == {1: 0, 2: 2, 3: 0, 4: 2, 5: 1}


def test_stale_claim_cannot_reopen_finished_task(
    task_table, make_spider, mysql_db, monkeypatch
):
    spider = make_spider(task_condition="category = 'x'")
    update = spider._mysqldb.update

    def finish_before_claim(sql):
        mysql_db.update(f"UPDATE {task_table} SET state = 1 WHERE id = 1")
        return update(sql)

    monkeypatch.setattr(spider._mysqldb, "update", finish_before_claim)
    with pytest.raises(RuntimeError, match="领取"):
        spider.get_todo_task_from_mysql()
    assert states(mysql_db)[1] == 1


def test_lost_task_queries(task_table, make_spider, mysql_db):
    spider = make_spider(task_condition="category = 'x'")
    spider.get_todo_task_from_mysql()

    assert spider.get_doing_task_from_mysql() == [(1, "a"), (2, "b"), (4, "d")]
    assert spider.get_lose_task_count() == 3
    assert spider.reset_lose_task_from_mysql() == 3
    assert states(mysql_db) == {1: 0, 2: 0, 3: 0, 4: 0, 5: 1}


def test_task_is_done_by_mysql_state(task_table, make_spider, mysql_db):
    spider = make_spider(task_condition="category = 'z'")
    assert spider.task_is_done() is True

    spider = make_spider()
    assert spider.task_is_done() is False


def test_distribute_task_pushes_requests_to_redis(task_table, make_spider, redis_db):
    spider = make_spider()
    spider._parsers.append(spider)
    spider._is_more_parsers = False

    spider.distribute_task(spider.get_task(0))

    requests = redis_db.zget(setting.TAB_REQUESTS.format(redis_key=REDIS_KEY), count=-1)
    assert len(requests) == 3
    assert all("UrlTaskSpider" in request for request in requests)


def test_redis_task_table(make_spider, redis_db):
    seeds = f"{REDIS_KEY}:seeds"
    spider = make_spider(task_table=seeds, task_table_type="redis", task_keys=None)
    redis_db.zadd(seeds, ['{"url": "a"}', '{"url": "b"}'])
    spider._task_limit = 1

    assert spider.task_is_done() is False
    assert spider.get_task(0) == [{"url": "a"}]
    assert spider.get_task(0) == [{"url": "b"}]
    assert spider.task_is_done() is True


@pytest.fixture
def related_record(mysql_db):
    mysql_db.execute(f"DROP TABLE IF EXISTS {RELATED_RECORD}")
    mysql_db.execute(
        f"CREATE TABLE {RELATED_RECORD} "
        "(id INT AUTO_INCREMENT PRIMARY KEY, is_done INT)"
    )
    yield RELATED_RECORD
    mysql_db.execute(f"DROP TABLE IF EXISTS {RELATED_RECORD}")


def test_related_spider_is_done(task_table, related_record, make_spider, mysql_db):
    spider = make_spider(related_batch_record=related_record, related_redis_key="dep")
    assert spider.related_spider_is_done() is True

    mysql_db.execute(f"INSERT INTO {related_record} (is_done) VALUES (1), (0)")
    assert spider.related_spider_is_done() is False

    mysql_db.execute(f"INSERT INTO {related_record} (is_done) VALUES (1)")
    assert spider.related_spider_is_done() is True

    spider._redisdb.zadd("dep:z_requests", "request")
    assert spider.related_spider_is_done() is False


def test_start_monitor_task_feeds_redis_until_done(
    monkeypatch, task_table, make_spider, mysql_db, redis_db
):
    monkeypatch.setattr("feapder.core.spiders.task_spider.time.sleep", Mock())
    spider = make_spider(min_task_count=10)
    tab_requests = setting.TAB_REQUESTS.format(redis_key=REDIS_KEY)
    spider.have_alive_spider = Mock(return_value=False)
    original_get_task = spider.get_task

    def get_task(todo_task_count):
        # 模拟 worker 消费完 redis 中的请求并完成任务
        redis_db.clear(tab_requests)
        tasks = original_get_task(todo_task_count)
        for task in tasks:
            spider.update_task_state(task[0])
        return tasks

    spider.get_task = get_task

    spider.start_monitor_task()

    assert set(states(mysql_db).values()) == {1}
