"""在清理独立 Redis 前核对失败记录和被中止轮次的积压。"""

from __future__ import annotations

import ast
import json
import re
import time
from collections import Counter
from pathlib import Path

import pymysql
import redis


def _recoverable(client, run):
    name = run["prefix"]
    raw = client.zrange(name + ":z_failed_requests", 0, -1)
    ids = set()
    retries = Counter()
    unavailable = 0
    responses = 0
    for item in raw:
        row = ast.literal_eval(item)
        ids.add(row.get("seq"))
        retries[row.get("retry_times", 0)] += 1
        unavailable += "Errno 49" in row.get("error_msg", "")
        responses += "[503]" in str(row.get("response"))
    return {
        "prefix": name,
        "case": run["case"],
        "label": run["label"],
        "missing": run["missing"],
        "records": len(raw),
        "distinct_ids": len(ids),
        "address_unavailable": unavailable,
        "last_http_503": responses,
        "retry_histogram": dict(retries),
    }


def _interrupted(client, db, event):
    prefix = event["prefix"]
    if not re.fullmatch("b[0-9a-f]{14}", prefix):
        raise ValueError("无效的轮次编号")
    key = prefix + ":z_requests"
    result = {
        "prefix": prefix,
        "backlog": client.zcard(key),
        "ready_at_audit": client.zcount(key, "-inf", time.time()),
    }
    path = Path(prefix + ".samples")
    if event["case"] != "P05" or not path.exists():
        return result
    samples = path.read_text().splitlines()
    if not samples:
        return result
    with db.cursor() as cur:
        cur.execute(
            "SELECT COUNT(*) FROM information_schema.tables "
            "WHERE TABLE_SCHEMA=database() AND TABLE_NAME=%s",
            (prefix,),
        )
        if not cur.fetchone()[0]:
            return result
        cur.execute(
            f"SELECT id FROM {prefix} WHERE title=concat('page-',lpad(id,9,'0'))"
        )
        delivered = {r[0] for r in cur.fetchall()}
    waiting = {ast.literal_eval(s)["seq"] for s in client.zrange(key, 0, -1)}
    sent = json.loads(samples[-1]).get("sent", 0)
    expected = set(range(sent))
    result.update(
        last_sample_sent=sent,
        delivered=len(delivered),
        queued_ids=len(waiting),
        overlap=len(delivered & waiting),
        unaccounted=len(expected - delivered - waiting),
        beyond_sample=len((waiting | delivered) - expected),
    )
    return result


def main() -> None:
    """只读核对，导出计数，不复制队列内容。"""
    cfg = json.loads(Path("lab.json").read_text())
    if not cfg["project"].startswith("feapbench"):
        raise ValueError("必须在临时基准环境运行")
    client = redis.Redis(host="127.0.0.1", port=cfg["ports"][0], decode_responses=True)
    failures = []
    for line in Path("raw.jsonl").read_text().splitlines():
        row = json.loads(line)
        if row["case"] in ("P04", "P05", "P15") and row.get("failed"):
            failures.append(_recoverable(client, row))
    interrupted = []
    path = Path("incomplete.jsonl")
    if path.exists():
        with pymysql.connect(
            host="127.0.0.1",
            port=cfg["ports"][1],
            user="root",
            password=cfg["secret"],
            database="feapder_test",
            autocommit=True,
        ) as db:
            for line in path.read_text().splitlines():
                interrupted.append(_interrupted(client, db, json.loads(line)))
    Path("audit.json").write_text(
        json.dumps({"failures": failures, "interrupted": interrupted}, indent=2)
    )


if __name__ == "__main__":
    main()
