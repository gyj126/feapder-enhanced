"""整理可公开的性能证据，保留失败样本并按轮次配对。"""

from __future__ import annotations

import csv
import json
import random
import re
from bisect import bisect_left
from collections import defaultdict
from pathlib import Path
from statistics import median

from lab import VERSIONS

NAMES = (
    "",
    "请求往返",
    "Redis 调度",
    "AirSpider",
    "分布式抓取",
    "MySQL 全链路",
    "多 Item",
    "MySQL 写入",
    "TaskSpider",
    "批次切换",
    "去重",
    "多进程",
    "监控",
    "文件",
    "Kafka",
    "长测",
)
FAULTS = (
    "",
    "Redis 确认时断连",
    "MySQL 提交回执丢失",
    "首批写入失败",
    "领取后进程退出",
    "过期工作线程返回",
    "Kafka 回执未知",
    "文件流中断",
    "旧文件延迟发布",
)


def _json(path):
    return json.loads(path.read_text())


def _lines(path):
    if not path.exists():
        return []
    with path.open() as stream:
        return [json.loads(line) for line in stream if line.strip()]


def _flat(row, prefix=""):
    for key, value in row.items():
        name = prefix + key
        if isinstance(value, dict):
            yield from _flat(value, name + ".")
        elif isinstance(value, list):
            yield name, json.dumps(value, ensure_ascii=False)
        else:
            yield name, value


def _save_csv(path, rows):
    keys = list(dict.fromkeys(key for row in rows for key in row))
    with path.open("w", encoding="utf-8-sig", newline="") as f:
        writer = csv.DictWriter(f, keys)
        writer.writeheader()
        writer.writerows(rows)


def _long(series):
    rows = [s for s in series if s["t"] > 120 and "rows" in s]
    if len(rows) < 100:
        return {}
    rows = rows[:-10]
    # 10 秒抽样点上拟合直线，排除启动期与退出。
    spaced = rows[::10]
    mean = sum(r["t"] for r in spaced) / len(spaced)
    slope = sum((s["t"] - mean) * s["rss"] for s in spaced) / sum(
        (s["t"] - mean) ** 2 for s in spaced
    )

    def rate(group):
        a, b = group[0], group[-1]
        return round((b["rows"] - a["rows"]) / (b["t"] - a["t"]), 2)

    return {
        "rss_mib_min": round(slope * 60, 3),
        "start_rps": rate(rows[:300]),
        "end_rps": rate(rows[-300:]),
        **{
            k: [min(s[k] for s in rows), max(s[k] for s in rows)]
            for k in ("clients", "sql_clients", "fds", "threads", "backlog")
        },
        "minute_rss": [
            round(median(s["rss"] for s in rows[i : i + 60]), 2)
            for i in range(0, len(rows) - 59, 60)
        ],
    }


def _containers(folder):
    rows = _lines(folder / "docker.jsonl")
    return [
        {
            "epoch": r["epoch"],
            "service": r["Name"].split("-")[-2],
            "cpu": float(r["CPUPerc"].strip("%")),
            "memory": r["MemUsage"].split()[0],
            "network": r["NetIO"],
        }
        for r in rows
    ]


def _stacks(path):
    # 仅保留文件名、行号和函数名，不复制请求、线程地址或宿主机路径。
    if not path.exists():
        return []
    dump = path.read_text(errors="replace").partition("Timeout (")[2]
    frames = []
    for block in dump.split("\n\n"):
        stack = re.findall(r'File "([^"]+)", line (\d+) in ([\w<>]+)', block)
        if stack:
            frames.append(
                [f"{Path(file).name}:{line} {func}" for file, line, func in stack]
            )
    return frames


def _failures(folder, samples):
    incomplete = _lines(folder / "incomplete.jsonl")
    for event in incomplete:
        key = event["prefix"]
        samples[key] = _lines(folder / (key + ".samples"))
        event["stacks"] = _stacks(folder / (key + ".log"))
        if samples[key]:
            last = samples[key][-1]
            event["last_sample"] = {
                k: last[k]
                for k in ("t", "sent", "rows", "eligible", "backlog")
                if k in last
            }
    return incomplete


def _attach(folder, rows):
    samples = {}
    path = folder / "exclusions.json"
    exclusions = _json(path) if path.exists() else {}
    docker = sorted(_containers(folder), key=lambda r: r["epoch"])
    epochs = [r["epoch"] for r in docker]
    for d in rows:
        if isinstance(d.get("profile"), list):
            d["functions"] = d["profile"]
            d["profile"] = "cpu"
        if d["prefix"] in exclusions:
            d["excluded"] = exclusions[d["prefix"]]
        log = folder / (d["prefix"] + ".log")
        if log.exists():
            d["address_errors_in_log"] = log.read_bytes().count(b"Errno 49")
        series = _lines(folder / (d["prefix"] + ".samples"))
        samples[d["prefix"]] = series
        if d["case"] == "P15":
            d["soak"] = _long(series)
        d["rss_median"] = median([r["rss"] for r in series] or [d["peak_rss"]])
        if series and "backlog" in series[0]:
            d["max_backlog"] = max(s["backlog"] for s in series)
        group = defaultdict(list)
        if "epoch" not in d:
            continue
        start = d["epoch"] + d["cold_s"]
        for s in docker[
            bisect_left(epochs, start) : bisect_left(
                epochs, d["epoch"] + d["process_s"]
            )
        ]:
            group[s["service"]].append(s["cpu"])
        d["docker_pct"] = {k: round(sum(v) / len(v), 2) for k, v in group.items()}
    deps = {
        v: {k: d for k, d in _json(folder / f"{v}.json").items() if k != "location"}
        for v in (*VERSIONS, "candidate")
        if (folder / f"{v}.json").exists()
    }
    incomplete = _failures(folder, samples)
    return {
        "incomplete": incomplete,
        "runs": rows,
        "samples": samples,
        "containers": docker,
        "dependencies": deps,
    }


def evidence(folder: Path, out: Path) -> list[dict]:
    """导出原始报告数据和分表，不复制密钥、日志、部署文件或宿主机路径。"""
    if (folder / "raw.jsonl").exists():
        rows = [r for r in _lines(folder / "raw.jsonl") if r["label"] != "smoke"]
        data = _attach(folder, rows)
    else:
        data = {
            "incomplete": _json(folder / "incomplete.json")
            if (folder / "incomplete.json").exists()
            else [],
            **{
                name: _json(folder / f"{name}.json")
                for name in ("runs", "samples", "containers", "dependencies")
            },
        }
    if (folder / "audit.json").exists():
        data["audit"] = _json(folder / "audit.json")
    for name, content in data.items():
        (out / f"{name}.json").write_text(json.dumps(content, ensure_ascii=False))
    flat = [
        dict(_flat({k: v for k, v in row.items() if k not in ("live", "functions")}))
        for row in data["runs"]
    ]
    _save_csv(out / "runs.csv", flat)
    _save_csv(out / "incomplete.csv", data["incomplete"])
    _save_csv(out / "containers.csv", data["containers"])
    _save_csv(
        out / "samples.csv",
        [{"prefix": k, **s} for k, arr in data["samples"].items() for s in arr],
    )
    return data["runs"]


def _metric(r):
    if r["case"].startswith("F"):
        return 1000 * r["recovery_s"]
    if r["case"] in ("P03", "P04", "P05") and r["label"] != "main":
        return r["parsed_rps"]
    return r["rps"]


def percentile(values: list, p: float) -> float:
    """线性插值分位数。"""
    ordered = sorted(values)
    index = p * (len(values) - 1)
    i = int(index)
    return ordered[i] + (ordered[min(i + 1, len(values) - 1)] - ordered[i]) * (
        index - i
    )


def paired(base: list, latest: list) -> dict:
    """以同轮次为重采样单位，独立报告两中位数的变化及其百分位区间。"""
    left = {r["rep"]: _metric(r) for r in base if r["valid"]}
    right = {r["rep"]: _metric(r) for r in latest if r["valid"]}
    pairs = [
        (left[k], right[k]) for k in sorted(left.keys() & right.keys()) if left[k] > 0
    ]
    if not pairs:
        return {}

    def change(values):
        a, b = zip(*values)
        return 100 * (median(b) / median(a) - 1)

    out = {"pct": change(pairs), "pairs": len(pairs)}
    if len(pairs) >= 6:
        rng = random.Random(20261215)
        dist = [change(rng.choices(pairs, k=len(pairs))) for _ in range(4000)]
        out.update(lo=percentile(dist, 0.025), hi=percentile(dist, 0.975))
    return out


def _stats(group):
    valid = [r for r in group if r["valid"]]
    fault = group[0]["case"].startswith("F")
    rates = [_metric(r) for r in (group if fault else valid)]
    out = {
        "runs": len(group),
        "valid": len(valid),
        "missing": sum(r.get("missing", 0) for r in group),
        "duplicates": sum(r.get("duplicates", 0) for r in group),
        "bad": sum(r.get("bad", 0) for r in group),
        "sent": sum(r.get("sent", 0) for r in group),
        "failures": sum(r.get("failed", 0) for r in group),
        "address_errors_in_log": sum(r.get("address_errors_in_log", 0) for r in group),
        "false_ack": sum(bool(r.get("false_ack")) for r in group),
    }
    if not rates:
        return out
    out.update({f"p{p}": percentile(rates, p / 100) for p in (50, 95, 99)})
    for k in (
        "parsed_rps",
        "rps",
        "cpu_pct",
        "peak_cpu",
        "peak_rss",
        "gc",
        "cold_s",
        "wall_s",
        "process_s",
        "mib_s",
        "first_s",
        "last_s",
        "rss_median",
        "commits",
        "input_rps",
        "switch_s",
        "max_backlog",
        "worker_cpu_s",
        "actual",
        "errors",
        "steady_rows",
    ):
        values = [r[k] for r in valid if k in r]
        if values:
            out[k] = median(values)
    if valid:
        out["cpu_10k"] = median(
            (r.get("worker_cpu_s", r["cpu_s"])) * 10000 / max(1, r["actual"])
            for r in valid
        )
        out["cmd_1k"] = median(
            r["redis"]["total_commands_processed"] * 1000 / max(1, r["actual"])
            for r in valid
        )
        for field in ("latency_ms", "phase_s", "redis", "sql", "docker_pct"):
            values = defaultdict(list)
            for row in valid:
                for key, value in _flat(row.get(field, {})):
                    values[key].append(value)
            out[field] = {key: median(v) for key, v in values.items()}
    return out


def _with_timeouts(stats, changes, events, target):
    for event in events:
        v = event["version"]
        s = stats.setdefault(v, {"valid": 0, "runs": 0, "missing": 0, "duplicates": 0})
        s["runs"] += 1
        s["timeouts"] = s.get("timeouts", 0) + 1
        if s["valid"] < 6:
            if v == target:
                changes.clear()
            else:
                changes.pop(v, None)


def summarize(rows: list[dict], incomplete: list[dict] | None = None) -> list[dict]:
    """按场景、控制参数、模式和版本汇总，剖析另行呈现。"""
    groups = defaultdict(lambda: defaultdict(list))
    for r in rows:
        if "profile" not in r and "excluded" not in r:
            groups[r["case"], r["label"], r.get("mode", "full")][r["version"]].append(r)
    timeouts = defaultdict(list)
    for event in incomplete or []:
        key = (event["case"], event["label"], event.get("mode", "full"))
        timeouts[key].append(event)
        groups.setdefault(key, {})
    result = []
    for (case, label, mode), versions in sorted(groups.items()):
        fault = case.startswith("F")
        name = (FAULTS if fault else NAMES)[int(case[1:])]
        target = (
            "candidate"
            if "candidate" in versions
            or any(e["version"] == "candidate" for e in timeouts[case, label, mode])
            else VERSIONS[-1]
        )
        changes = (
            {}
            if fault
            else {
                v: paired(versions.get(v, []), versions.get(target, []))
                for v in VERSIONS
                if v != target
            }
        )
        stats = {v: _stats(g) for v, g in versions.items()}
        _with_timeouts(stats, changes, timeouts[case, label, mode], target)
        result.append(
            {
                "case": case,
                "label": label,
                "name": name,
                "mode": mode,
                "stats": stats,
                "changes": changes,
            }
        )
    return result


def export_summary(out: Path, data: list[dict]) -> None:
    """写出可审计的分组口径与统计量。"""
    (out / "summary.json").write_text(json.dumps(data, ensure_ascii=False, indent=2))
    _save_csv(out / "summary.csv", [dict(_flat(d)) for d in data])
