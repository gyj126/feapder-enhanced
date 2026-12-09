import pytest

from feapder.core.spiders.batch_spider import BatchSpider

pytestmark = pytest.mark.integration


def table_exists(mysql_db, table):
    return bool(
        mysql_db.find(
            "SELECT table_name FROM information_schema.tables "
            f"WHERE table_schema = DATABASE() AND table_name = '{table}'"
        )
    )


def test_batch_record_table_created_despite_like_wildcard_match(mysql_db):
    mysql_db.execute("DROP TABLE IF EXISTS test_batch_record")
    # `_` 在 LIKE 中是通配符，旧实现会把这张表误认为批次记录表已存在
    mysql_db.execute("CREATE TABLE IF NOT EXISTS test_batchxrecord (id INT)")
    spider = BatchSpider.__new__(BatchSpider)
    spider._batch_record_table = "test_batch_record"
    spider._mysqldb = mysql_db

    spider.create_batch_record_table()
    spider.create_batch_record_table()

    assert table_exists(mysql_db, "test_batch_record")
