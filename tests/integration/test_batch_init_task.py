import pytest

from feapder.core.spiders.batch_spider import BatchSpider

pytestmark = pytest.mark.integration


@pytest.fixture
def make_spider(mysql_db):
    mysql_db.execute(
        "CREATE TABLE IF NOT EXISTS batch_init_task "
        "(id INT PRIMARY KEY, state INT, category VARCHAR(16))"
    )
    mysql_db.execute("TRUNCATE TABLE batch_init_task")
    mysql_db.execute(
        "INSERT INTO batch_init_task VALUES "
        "(1, 1, 'a'), (2, -1, 'a'), (3, 2, 'a'), (4, -1, 'b')"
    )

    def make_spider(task_condition=""):
        spider = BatchSpider.__new__(BatchSpider)
        spider._mysqldb = mysql_db
        spider._task_table = "batch_init_task"
        spider._task_state = "state"
        spider._task_condition_prefix_where = (
            task_condition and f" where {task_condition}"
        )
        return spider

    return make_spider


def states(mysql_db):
    return mysql_db.find("SELECT id, state FROM batch_init_task ORDER BY id")


def test_init_task_resets_all_tasks_including_failed(make_spider, mysql_db):
    make_spider().init_task()

    assert states(mysql_db) == [(1, 0), (2, 0), (3, 0), (4, 0)]


def test_init_task_respects_task_condition(make_spider, mysql_db):
    make_spider("category = 'a'").init_task()

    assert states(mysql_db) == [(1, 0), (2, 0), (3, 0), (4, -1)]
