"""使用专属表测试 MySQL Pipeline、TaskSpider 与批次切换。"""

from __future__ import annotations

from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from time import perf_counter as now

import pymysql
from common import delta, mysql_counts, quantiles, sql
from micro import Flow, checked

from feapder import BatchSpider, Item, Request, TaskSpider, setting
from feapder.pipelines.mysql_pipeline import MysqlPipeline
from feapder.utils.perfect_dict import PerfectDict


@contextmanager
def tables(
    key: str,
) -> Iterator[tuple[pymysql.connections.Connection, pymysql.cursors.Cursor]]:
    """各轮独立表，避免前轮数据和唯一键冲突。"""
    db = sql()
    with db.cursor() as cur:
        cur.execute(
            f"CREATE TABLE {key} (id BIGINT PRIMARY KEY,title VARCHAR(60) NOT NULL)"
        )
        try:
            yield db, cur
        finally:
            cur.execute(f"DROP TABLE IF EXISTS {key},{key}tasks,{key}records")
            db.close()


def pipeline(c: dict) -> dict:
    """直接测 INSERT IGNORE 或已有主键的 ON DUPLICATE KEY UPDATE。"""
    key = c["prefix"]
    n = c.get("n", 1000)
    batch = c["batch"]
    update = c["kind"] == "update"
    data = [{"id": i, "title": f"page-{i}"} for i in range(n)]
    writer = MysqlPipeline()
    with tables(key) as (db, cur):
        if update:
            cur.executemany(
                f"INSERT INTO {key} VALUES (%s,'before')", [(i,) for i in range(n)]
            )
        before = mysql_counts(db)
        lat = []
        ok = True
        start = now()
        for i in range(0, n, batch):
            rows = data[i : i + batch]
            t = now()
            if update:
                ok &= bool(writer.update_items(key, rows, ("title",)))
            else:
                ok &= bool(writer.save_items(key, rows))
            lat.append(1000 * (now() - t))
        elapsed = now() - start
        counts = delta(before, mysql_counts(db))
        cur.execute(f"SELECT id FROM {key} WHERE title=concat('page-',id)")
        ids = [row[0] for row in cur.fetchall()]
    writer.close()
    return checked(
        n,
        ids,
        elapsed,
        bad=int(not ok),
        sql=counts,
        latency_ms={"commit": quantiles(lat)},
    )


class Tasks(TaskSpider):
    """通过真实任务表领取并回写状态。"""

    def start_requests(self, task: PerfectDict) -> Iterator[Request]:
        """去掉网络后单独考察数据库路径。"""
        if self.origin:
            yield Request(f"{self.origin}/{task.id}/0/{self._redis_key}", index=task.id)
            return
        yield Request(f"http://localhost/{task.id}", index=task.id, auto_request=False)

    def parse(self, request: Request, response: object) -> Iterator[Item]:
        """先提交业务数据，再提交状态。"""
        if (
            self.origin
            and response.xpath("//title/text()").get() != f"page-{request.index:09d}"
        ):
            raise ValueError("标题和任务不符")
        row = Item(id=request.index, title=f"page-{request.index}")
        row.table_name = self._redis_key
        yield row
        yield self.update_task_batch(request.index, state=1)


def _seed(cur, key, n, state):
    cur.execute(f"CREATE TABLE {key}tasks (id BIGINT PRIMARY KEY, state INT NOT NULL)")
    cur.executemany(
        f"INSERT INTO {key}tasks VALUES (%s,%s)", [(i, state) for i in range(n)]
    )


def tasks(c: dict) -> dict:
    """核对所有结果及其任务的完成状态。"""
    key = c["prefix"]
    n = c.get("n", 400)
    setting.ITEM_PIPELINES = ["feapder.pipelines.mysql_pipeline.MysqlPipeline"]
    setting.COLLECTOR_TASK_COUNT = 200
    with tables(key) as (db, cur):
        _seed(cur, key, n, 0)
        spider = Tasks(
            redis_key=key, task_table=key + "tasks", task_keys=["id"], task_limit=n
        )
        # 对应 start_monitor_task 的单模板分支，跳过其永久轮询。
        spider._is_more_parsers = False
        spider._parsers = [spider]
        spider.origin = (
            f"http://127.0.0.1:{c['http']}/page/{c['size']}/{c['delay']}"
            if c["label"] == "http"
            else None
        )
        flow = Flow(key, spider=spider)
        before = mysql_counts(db)
        t = now()
        spider.distribute_task(spider.get_task(0))
        dispatch = now() - t
        if spider.origin:
            with ThreadPoolExecutor(max_workers=c["threads"]) as pool:
                pending = flow.drain(pool=pool)
        else:
            pending = flow.drain()
        elapsed = now() - t
        counts = delta(before, mysql_counts(db))
        cur.execute(
            f"SELECT id FROM {key} JOIN {key}tasks USING(id) "
            "WHERE state=1 AND title=concat('page-',id)"
        )
        ids = [row[0] for row in cur.fetchall()]
    return checked(
        n,
        ids,
        elapsed,
        remaining=pending,
        sql=counts,
        dispatch_s=dispatch,
        phase_s={k: sum(v) / 1000 for k, v in flow.times.items()},
    )


def batches(c: dict) -> dict:
    """初始化后模拟已完成且过期的批次，触发实际切换。"""
    key = c["prefix"]
    n = c.get("n", 5000)
    with tables(key) as (db, cur):
        _seed(cur, key, n, 1)
        spider = BatchSpider(
            redis_key=key,
            task_table=key + "tasks",
            task_keys=["id"],
            batch_record_table=key + "records",
            batch_name=key,
            batch_interval=1,
        )
        spider.create_batch_record_table()
        before = mysql_counts(db)
        start = now()
        spider.check_batch(is_first_check=True)
        first = now() - start
        cur.execute(f"SELECT count(*) FROM {key}tasks WHERE state=0")
        reset = cur.fetchone()[0]
        cur.execute(f"UPDATE {key}tasks SET state=1")
        cur.execute(
            f"UPDATE {key}records SET is_done=1,done_count=total_count,"
            "batch_date=DATE_SUB(NOW(),INTERVAL 3 DAY)"
        )
        start = now()
        spider.check_batch(is_first_check=True)
        switch = now() - start
        counts = delta(before, mysql_counts(db))
        cur.execute(f"SELECT count(*) FROM {key}records")
        records = cur.fetchone()[0]
        cur.execute(f"SELECT id FROM {key}tasks WHERE state=0")
        ids = [row[0] for row in cur.fetchall()]
    return checked(
        n,
        ids,
        first + switch,
        first_s=first,
        switch_s=switch,
        records=records,
        bad=int(records != 2 or reset != n),
        sql=counts,
    )
