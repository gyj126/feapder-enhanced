"""隔离进程内的故障注入，按主键、领取记录和已有文件对账。"""

from __future__ import annotations

import hashlib
import multiprocessing
import os
import time
from contextlib import suppress
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter as now
from unittest.mock import Mock, patch

import redis
from common import configure
from database import tables
from micro import Flow, Rows

from feapder import Request, setting
from feapder.db.mysqldb import MysqlDB


def _commit(c):
    key = c["prefix"]
    db = MysqlDB()
    with tables(key) as (_, cur):
        connection, cursor = db.get_connection()

        def lost():
            connection.commit()
            raise OSError("reply lost")

        proxy = Mock(wraps=connection)
        proxy.commit.side_effect = lost
        query = f"INSERT IGNORE INTO {key} VALUES (1,'ok')"
        t = now()
        with patch.object(db, "get_connection", return_value=(proxy, cursor)):
            ack = db.add(query)
        retry = db.add(query)
        elapsed = now() - t
        cur.execute(f"SELECT COUNT(*) FROM {key} WHERE id=1 AND title='ok'")
        actual = cur.fetchone()[0]
    return {
        "valid": actual == 1 and retry == 0 and ack is None,
        "actual": actual,
        "false_ack": ack is not None,
        "recovery_s": elapsed,
    }


def _exit_after_claim(c):
    configure(c)
    setting.REQUEST_LOST_TIMEOUT = 1
    flow = Flow(c["prefix"])
    flow.collector._Collector__input_data()
    if flow.collector.get_request():
        os._exit(9)
    raise RuntimeError("未领取任务")


def _wait(flow):
    members = flow.r.zrange(flow.queue, 0, -1, withscores=True)
    if members:
        time.sleep(max(0, min(1.1, members[0][1] - time.time() + 0.025)))


def _worker(c):
    flow = Flow(c["prefix"])
    flow.push(0, 1)
    proc = multiprocessing.get_context("spawn").Process(
        target=_exit_after_claim, args=(c,)
    )
    proc.start()
    proc.join(20)
    if proc.is_alive():
        proc.terminate()
        proc.join()
    assert proc.exitcode == 9
    t = now()
    _wait(flow)
    flow.drain()
    return _finish(flow, t, 1)


def _stale(c):
    setting.REQUEST_LOST_TIMEOUT = 1
    flow = Flow(c["prefix"])
    flow.push(0, 1)
    flow.collector._Collector__input_data()
    old = flow.collector.get_request()
    t = now()
    _wait(flow)
    flow.collector._Collector__input_data()
    new = flow.collector.get_request()
    assert new
    assert old
    _process(flow, old)
    intact = flow.r.zcard(flow.queue) == 1
    _process(flow, new)
    result = _finish(flow, t, 1)
    result["false_ack"] = not intact
    result["valid"] &= intact
    return result


def _finish(flow, t, expected):
    elapsed = now() - t
    actual = len(set(flow.rows.ids))
    remaining = flow.r.zcard(flow.queue)
    return {
        "valid": not remaining and set(flow.rows.ids) == set(range(expected)),
        "actual": actual,
        "missing": expected - actual,
        "remaining": remaining,
        "duplicates": len(flow.rows.ids) - actual,
        "recovery_s": elapsed,
        "false_ack": actual < expected and not remaining,
    }


def _process(flow, record):
    flow.control.deal_request(record)
    flow.items.flush()
    flow.requests.flush()


def _disconnect(c):
    setting.REQUEST_LOST_TIMEOUT = 1
    flow = Flow(c["prefix"])
    flow.push(0, 1)
    flow.collector._Collector__input_data()
    record = flow.collector.get_request()
    t = now()

    # 在客户端命令边界主动断开真实连接。故障窗口只覆盖这次确认。
    real = redis.Redis.execute_command

    def offline(r, *args, **kwargs):
        # 允许健康探测和后续重连，通过具体的确认命令定位故障。
        if (
            not args
            or str(args[0]).upper() not in ("ZREM", "EVAL", "EVALSHA")
            or now() - t > 0.25
        ):
            return real(r, *args, **kwargs)
        r.connection_pool.disconnect()
        raise redis.ConnectionError("injected outage")

    # 框架允许将未确认的结果留在 Redis，由另一个 worker 重领。
    with (
        patch.object(redis.Redis, "execute_command", offline),
        suppress(redis.ConnectionError),
    ):
        _process(flow, record)
    retained = flow.r.zcard(flow.queue)
    _wait(flow)
    recovery = Flow(c["prefix"])
    recovery.drain()
    flow.rows.ids.extend(recovery.rows.ids)
    result = _finish(flow, t, 1)
    result["retained"] = retained
    result["valid"] &= retained == 1
    return result


class Partial(Rows):
    """第一个批次拒收，其余实际交付。"""

    rejected = False

    def save_items(self, table: str, items: list[dict]) -> bool:
        """只注入一次写入失败。"""
        if not self.rejected:
            self.rejected = True
            return False
        return super().save_items(table, items)


def _partial(c):
    setting.ITEM_UPLOAD_BATCH_MAX_SIZE = 1
    setting.REQUEST_LOST_TIMEOUT = 1
    flow = Flow(c["prefix"], 2)
    flow.rows = Partial()
    flow.items._pipelines = [flow.rows]
    flow.push(0, 1)
    t = now()
    flow.step()
    _wait(flow)
    flow.drain(5)
    return _finish(flow, t, 2)


def _file(c):
    from outputs import Downloads

    with TemporaryDirectory() as folder:
        spider = Downloads(c, folder)
        target = Path(folder) / "0"
        target.write_bytes(b"complete")
        digest = hashlib.sha256(target.read_bytes()).digest()
        progress = setting.TAB_FILE_PROGRESS.format(redis_key=c["prefix"], task_id=1)
        spider._redisdb.get_redis_obj().hset(progress, "run_id", "current")
        late = c["case"] == "F08"
        req = Request(
            "http://localhost/file",
            file_path=str(target),
            index=0,
            task_id=1,
            run_id="old" if late else "current",
        )

        def stream(chunk_size):
            yield b"partial"
            if not late:
                raise ConnectionResetError("download interrupted")

        t = now()
        # 模拟下载中途断开，必须核对原件是否完好。
        with suppress(ConnectionResetError):
            spider.process_file(req, Mock(iter_content=stream, headers={}))
        intact = (
            target.exists() and hashlib.sha256(target.read_bytes()).digest() == digest
        )
        req.run_id = "current"
        spider.process_file(
            req, Mock(iter_content=lambda chunk_size: [b"new"], headers={})
        )
        ok = target.read_bytes() == b"new"
        return {
            "valid": ok and intact,
            "actual": int(ok),
            "original_intact": intact,
            "recovery_s": now() - t,
        }


def probe(c: dict) -> dict:
    """故障轮次只报告恢复耗时，不计入正常吞吐。"""
    if c["case"] == "F06":
        from outputs import lost_receipt

        result = lost_receipt(c)
    else:
        result = {
            "F01": _disconnect,
            "F02": _commit,
            "F03": _partial,
            "F04": _worker,
            "F05": _stale,
            "F07": _file,
            "F08": _file,
        }[c["case"]](c)
    return dict(
        rps=0,
        sent=2 if c["case"] == "F03" else 1,
        **{"missing": 0, "duplicates": 0, **result},
    )
