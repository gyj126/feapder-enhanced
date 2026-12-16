"""独立工作进程的预热、计量与剖析入口。"""

from __future__ import annotations

import cProfile
import pstats
import tracemalloc
from pathlib import Path

import database
import micro
from common import Sampler


def _select(case):
    funcs = {
        "P01": micro.codec,
        "P02": micro.schedule,
        "P06": micro.schedule,
        "P07": database.pipeline,
        "P08": database.tasks,
        "P09": database.batches,
        "P10": micro.dedup,
        "P11": micro.scaling,
        "P12": micro.schedule,
    }
    if case in funcs:
        return funcs[case]
    if case in ("P13", "P14"):
        import outputs

        return outputs.files if case == "P13" else outputs.kafka
    import failures

    return failures.probe


def _profile(func, c):
    with cProfile.Profile() as profile:
        result = func(c)
    entries = []
    for (filename, line, name), (_primitive, count, own, total, _) in pstats.Stats(
        profile
    ).stats.items():
        entries.append(
            {
                "file": Path(filename).name,
                "line": line,
                "name": name,
                "calls": count,
                "own": own,
                "total": total,
            }
        )
    result["functions"] = sorted(entries, key=lambda e: e["total"], reverse=True)[:180]
    return result


def _alloc(func, c):
    tracemalloc.start()
    result = func(c)
    result["alloc_peak"] = tracemalloc.get_traced_memory()[1]
    result["live"] = [
        {
            "file": Path(s.traceback[0].filename).name,
            "line": s.traceback[0].lineno,
            "size": s.size,
            "count": s.count,
        }
        for s in tracemalloc.take_snapshot().statistics("lineno")[:20]
    ]
    tracemalloc.stop()
    return result


def run(c: dict) -> dict:
    """预热不进入统计，剖析轮次单独保存。"""
    case = c["case"]
    func = _select(case)
    if case.startswith("P"):
        warm = dict(c, prefix=c["prefix"] + "w", n=200)
        if case == "P10":
            from feapder.buffer.item_buffer import ItemBuffer
            from feapder.buffer.request_buffer import RequestBuffer

            warm.update(n=1000)
            func(warm)
            RequestBuffer.dedup = None
            ItemBuffer.dedup = None
        elif case == "P12":
            func(dict(warm, monitor=False))
        elif case in ("P13", "P14"):
            func(dict(warm, n=2))
        else:
            func(warm)
    sampler = Sampler(c["prefix"])
    sampler.start()
    run_case = {"cpu": _profile, "memory": _alloc}.get(c.get("profile"))
    result = run_case(func, c) if run_case else func(c)
    return {**sampler.finish(), **result}
