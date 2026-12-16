from decimal import Decimal

import pytest

from feapder.core.base_parser import TaskParser
from feapder.core.spiders.batch_spider import DebugBatchSpider
from feapder.core.spiders.task_spider import DebugTaskSpider
from feapder.utils import tools


def test_make_insert_sql_keeps_decimal_precision():
    sql = tools.make_insert_sql("goods", {"price": Decimal("12345678901234567.89")})

    assert sql == "insert into `goods` (`price`) values ('12345678901234567.89')"


def test_insert_only_converts_actual_nulls():
    sql = tools.make_insert_sql(
        "NoneTable",
        {"NoneColumn": "None", "path": "/NoneThing", "note": None},
        update_columns="NoneColumn",
    )
    assert sql == (
        "insert into `NoneTable` (`NoneColumn`, `path`, `note`) "
        "values ('None', '/NoneThing', null) "
        "on duplicate key update NoneColumn=values(NoneColumn)"
    )


def test_make_update_sql_keeps_decimal_precision():
    sql = tools.make_update_sql("goods", {"price": Decimal("0.10")}, "id = 1")

    assert sql == "update `goods` set `price`='0.10' where id = 1"


class FakeMysqlDB:
    def __init__(self):
        self.sqls = []

    def update(self, sql):
        self.sqls.append(sql)
        return 1


@pytest.mark.parametrize("parser_cls", [TaskParser, DebugTaskSpider, DebugBatchSpider])
def test_update_task_state_does_not_set_id(parser_cls):
    parser = object.__new__(parser_cls)
    parser._update_task = True
    parser._task_table = "task"
    parser._task_state = "state"
    parser._mysqldb = FakeMysqlDB()

    parser.update_task_state(7, state=1, remark="done")

    assert parser._mysqldb.sqls == [
        "update `task` set `remark`='done', `state`=1 where id = 7"
    ]
