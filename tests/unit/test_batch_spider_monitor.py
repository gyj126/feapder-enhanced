from unittest.mock import Mock, call

from feapder.core.spiders.batch_spider import BatchSpider


def make_spider():
    spider = BatchSpider.__new__(BatchSpider)
    spider._batch_record_table = "batch_record"
    spider._redis_key = "test"
    spider._mysqldb = Mock()
    return spider


def test_create_batch_record_table_is_idempotent_ddl():
    spider = make_spider()

    spider.create_batch_record_table()

    (sql,) = spider._mysqldb.execute.call_args.args
    assert "CREATE TABLE IF NOT EXISTS `batch_record`" in sql
    assert "information_schema" not in sql


def test_done_count_updated_before_each_check_when_redis_backlogged():
    spider = make_spider()
    spider._parsers = [Mock()]
    spider._keep_alive = False
    spider._check_task_interval = 0
    spider._min_task_count = 10
    # redis 积压，不会走从 mysql 取任务的分支
    spider._redisdb = Mock(zget_count=Mock(return_value=100))
    calls = Mock()
    spider.check_batch = calls.check_batch
    spider.check_batch.side_effect = [False, True]
    spider.update_task_done_count = calls.update_task_done_count

    spider.start_monitor_task()

    assert calls.mock_calls == [
        call.check_batch(True),
        call.update_task_done_count(),
        call.check_batch(False),
    ]
