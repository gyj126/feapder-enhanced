"""单因素矩阵。只把确认完整的轮次纳入有效吞吐。"""

from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path

from lab import VERSIONS
from runner import identity, series

HTTP = ("P03", "P04", "P05")
SPECIAL = ("P13", "P14", "F06", "F07", "F08")


def fixed() -> Iterator[dict]:
    """固定工作量基准和故障探针。"""
    yield {"case": "P02", "n": 50000}
    yield {"case": "P08", "n": 400}
    yield {"case": "P09", "n": 5000}
    for label in ("simple", "complex", "callback", "headers", "cookies"):
        yield {"case": "P01", "label": label, "n": 100000}
    for count in (1, 10, 100):
        yield {"case": "P06", "label": str(count), "fanout": count, "n": 1000}
    for kind in ("insert", "update"):
        for b in (1, 100, 1000):
            yield {
                "case": "P07",
                "label": f"{kind}-{b}",
                "kind": kind,
                "batch": b,
                "n": 1000,
            }
    for kind in ("request", "item"):
        for rate in (0, 30, 90):
            yield {
                "case": "P10",
                "label": f"{kind}-{rate}",
                "kind": kind,
                "repeat": rate,
                "n": 10000,
            }
    for n in (1, 2, 4):
        yield {"case": "P11", "label": str(n), "workers": n, "n": 50000}
    for mode in ("off", "on"):
        yield {"case": "P12", "label": mode, "monitor": mode == "on", "n": 5000}
    yield from _extras()


def _extras():
    for label, size, n in (
        ("10K", 10, 32),
        ("1M", 1024, 8),
        ("20M", 20480, 2),
        ("cache", 10, 32),
        ("resolve", 10, 32),
    ):
        yield {"case": "P13", "label": label, "size": size * 1024, "n": n}
    for size in (1, 10, 100):
        for multi in (False, True):
            label = f"{size}K-{'two' if multi else 'one'}"
            yield {
                "case": "P14",
                "label": label,
                "size": size * 1024,
                "multi": multi,
                "n": 500,
                "chunk": 100,
            }
    for i in range(1, 9):
        yield {"case": f"F{i:02d}"}


def screens(p: str) -> Iterator[dict]:
    """短测每次只改变一个因素，默认性能参数组合另测。"""
    values = {
        "threads": [1, 8, 16, 64, 128],
        "delay": [0, 10, 200],
        "size": [2048, 512000],
        "session": [False],
    }
    if p != "P03":
        values["take"] = [200, 1000]
    if p == "P05":
        values["batch"] = [1, 100]
    for key, options in values.items():
        for v in options:
            yield {"case": p, "label": f"{key}-{v}", key: v}
    yield {"case": p, "label": "defaults", "threads": 1, "session": False}


def _gap(history, c):
    values = [
        d["parsed_rps"]
        for d in history.values()
        if d
        and d["case"] == c["case"]
        and d["label"] == c["label"]
        and d.get("mode", "full") == "full"
        and d["valid"]
    ]
    if len(values) < len(VERSIONS) or not min(values):
        return True
    return max(values) / min(values) > 1.05


def _mini(c):
    case = c["case"]
    if case in HTTP or case == "P15":
        return dict(c, seconds=4, warm=2)
    if case.startswith("F"):
        return c
    return dict(c, n=min(c["n"], {"P13": 4, "P14": 40, "P10": 1000}.get(case, 200)))


def _versions(p, *, candidate=False):
    if candidate:
        return (*VERSIONS, "candidate") if p == "P08" else (VERSIONS[-1], "candidate")
    return VERSIONS[1:] if p in SPECIAL else VERSIONS


def controls() -> Iterator[dict]:
    """调度批量和多 Item 长负载的独立验证。"""
    yield {"case": "P05", "label": "confirm-64", "threads": 64}
    yield {"case": "P08", "label": "http", "n": 400}
    for size in (1, 10, 100):
        yield {
            "case": "P14",
            "n": 500,
            "chunk": 100,
            "size": size * 1024,
            "distinct": True,
            "label": f"{size}K-distinct",
        }
    for rate in (0, 30, 90):
        yield {
            "case": "P10",
            "n": 100000,
            "kind": "item",
            "repeat": rate,
            "label": f"extended-{rate}",
        }
    for size in (32, 1000):
        yield {"case": "P02", "n": 50000, "chunk": size, "label": f"chunk-{size}"}
    for count in (10, 100):
        yield {"case": "P06", "n": 5000, "fanout": count, "label": f"extended-{count}"}


def _jobs(mode, stages):
    fast = mode != "full"
    rounds = 1 if fast else 6
    if "control" in stages:
        yield from ((c, rounds) for c in controls())
    if "main" in stages:
        for p in HTTP[::-1]:
            yield {"case": p}, rounds
    if "fixed" in stages:
        yield from ((c, rounds) for c in fixed())
    if "errors" in stages:
        for pct in (1, 5, 10):
            yield {"case": "P05", "errors": pct, "label": f"errors-{pct}"}, rounds
    yield from _no_session(stages, rounds)
    if "long" in stages:
        yield {"case": "P15", "seconds": 1800, "warm": 10}, 1
    if "profile" in stages:
        yield from _profiles()


def _no_session(stages, rounds):
    if "limited" in stages:
        for pct in (5, 10):
            yield (
                {
                    "case": "P05",
                    "errors": pct,
                    "session": False,
                    "threads": 16,
                    "label": f"limited-{pct}",
                },
                rounds,
            )
    if "ports" in stages:
        for pct in (5, 10):
            yield (
                {
                    "case": "P05",
                    "errors": pct,
                    "session": False,
                    "origins": 4,
                    "label": f"four-ports-{pct}",
                },
                rounds,
            )
    if "recovery" not in stages:
        return
    for pct in (5, 10):
        yield (
            {
                "case": "P05",
                "errors": pct,
                "session": False,
                "label": f"no-session-{pct}",
            },
            rounds,
        )


def _profiles():
    for c in fixed():
        if c.get("label", "main") not in ("main", "10", "10K", "10K-one", "item-90"):
            continue
        if c["case"] not in ("P02", "P06", "P08", "P13", "P14", "P10"):
            continue
        for profile in ("cpu", "memory"):
            yield dict(c, profile=profile, n=min(3000, c["n"])), 1


def _run_case(folder, c, rounds, history):
    versions = _versions(c["case"], candidate=(folder / "candidate-spec.json").exists())
    series(folder, [c], rounds, versions, history=history)


def _screen(folder, selected, history):
    for p in HTTP:
        if selected and p not in selected:
            continue
        for c in screens(p):
            c.update(seconds=5, warm=2)
            _run_case(folder, c, 1, history)
            if _gap(history, c):
                _run_case(folder, c, 3, history)


def bench(folder: Path, mode: str, selected: set[str], stages: set[str]) -> None:
    """从日志按场景与轮次恢复，保留失败数据。"""
    log = folder / "raw.jsonl"
    rows = (
        [json.loads(line) for line in log.read_text().splitlines()]
        if log.exists()
        else []
    )
    exclusions = folder / "exclusions.json"
    omitted = json.loads(exclusions.read_text()) if exclusions.exists() else {}
    history = {identity(d): d for d in rows if d["prefix"] not in omitted}
    for case, rounds in _jobs(mode, stages):
        if selected and case["case"] not in selected:
            continue
        c = case if mode == "full" else dict(_mini(case), mode=mode)
        _run_case(folder, c, rounds, history)
    if mode == "full" and "screen" in stages:
        _screen(folder, selected, history)
