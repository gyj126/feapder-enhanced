"""从原始证据生成中文 Markdown 与离线交互报告。"""

from __future__ import annotations

import html
import json
from pathlib import Path

from analysis import evidence, export_summary, summarize
from lab import ROOT, VERSIONS


def _versions(data):
    if any("candidate" in row["stats"] for row in data):
        return (*VERSIONS, "candidate")
    return VERSIONS


def _f(x):
    return "—" if x is None else f"{x:,.2f}"


def _delta(d):
    if not d:
        return "—"
    value = f"{d['pct']:+.2f}%"
    if "lo" in d:
        value += f" [{d['lo']:+.1f}, {d['hi']:+.1f}]"
    return value


def _table(columns, body):
    def line(fields):
        return "| " + " | ".join(map(str, fields)) + " |"

    rows = list(body)
    if not rows:
        return ""
    return "\n".join(
        [line(columns), line(["---"] * len(columns)), *(line(row) for row in rows)]
    )


def _compare(data):
    versions = _versions(data)
    for d in data:
        if d["case"].startswith("F"):
            continue
        stats = d["stats"]
        n = "/".join(
            f"{s['valid']}" if s["valid"] == s["runs"] else f"{s['valid']}✓{s['runs']}"
            for s in (stats[v] for v in versions if v in stats)
        )
        yield (
            d["case"] + " " + d["name"],
            d["label"],
            n,
            *(_f(stats.get(v, {}).get("p50")) for v in versions),
            *(_delta(d["changes"].get(v)) for v in versions[:-1]),
        )


def _faults(data):
    for d in data:
        if not d["case"].startswith("F"):
            continue
        for v, s in d["stats"].items():
            yield (
                d["case"] + " " + d["name"],
                v,
                f"{s['valid']}/{s['runs']}",
                s["missing"],
                s["duplicates"],
                s["false_ack"],
                _f(s["p50"]),
                _f(s["p95"]),
            )


def _resources(data):
    for d in data:
        if d["label"] != "main" or d["case"].startswith("F"):
            continue
        for v, s in d["stats"].items():
            if not s["valid"]:
                continue
            values = (
                "cold_s",
                "process_s",
                "cpu_pct",
                "cpu_10k",
                "peak_rss",
                "gc",
                "cmd_1k",
            )
            yield (
                d["case"],
                v,
                *(_f(s.get(k)) for k in values),
                _f(s["sql"].get("Com_commit")),
                _f(s["docker_pct"].get("mysql")),
            )


def _tails(data):
    for d in data:
        if d["case"] not in ("P03", "P04", "P05", "P15") or d["label"] != "main":
            continue
        for v, s in d["stats"].items():
            if not s["valid"]:
                continue
            lat = s["latency_ms"]
            yield (
                d["case"],
                v,
                _f(s["parsed_rps"]),
                _f(s["first_s"]),
                *(
                    _f(lat.get(k + ".p95"))
                    for k in ("queue", "http", "parse", "commit", "delivery", "ack")
                ),
                _f(lat.get("http.p99")),
            )


def _soak(rows):
    for d in rows:
        s = d.get("soak")
        if s:
            yield (
                d["version"],
                d["actual"],
                _f(s["start_rps"]),
                _f(s["end_rps"]),
                s["rss_mib_min"],
                s["fds"],
                s["clients"],
                s["sql_clients"],
                s["backlog"],
            )


def _outputs(data):
    for d in data:
        if d["case"] not in ("P13", "P14"):
            continue
        for v, s in d["stats"].items():
            speed = s.get("mib_s") if d["case"] == "P13" else s.get("p50")
            if d["label"] == "cache":
                speed = s.get("p50")
            unit = "消息/s" if d["case"] == "P14" else "MiB/s"
            if d["label"] == "cache":
                unit = "命中/s"
            lat = s.get("latency_ms", {})
            yield (
                d["case"],
                d["label"],
                v,
                unit,
                _f(speed),
                s["sent"],
                s["missing"],
                s["bad"],
                _f(lat.get("commit.p95")),
                _f(lat.get("commit.p99")),
            )


def _profiles(rows):
    for r in rows:
        if r.get("profile") != "cpu":
            continue
        entries = sorted(r["functions"], key=lambda e: e["own"], reverse=True)
        top = " / ".join(f"{e['file']}·{e['name']} {e['own']:.3f}" for e in entries[:4])
        yield (r["case"], r["version"], r["n"], _f(r["bench_s"]), top)


def _intro(data):
    for d in data:
        if d["case"] != "P05" or d["label"] != "main":
            continue
        versions = _versions(data)
        value = d["stats"].get(versions[-1], {}).get("p50")
        if value:
            return (
                f"完整链路中，{versions[-1]} 每秒交付 {_f(value)} 条。"
                f"相对 {versions[-2]} {_delta(d['changes'].get(versions[-2]))}。"
            )
    return "本次为指定场景的局部测量。"


def _sections(data, rows):
    body = [
        "## 吞吐与配对差异",
        "每格为各轮中位数。有效轮数按表头版本顺序给出，"
        "省略未测版本。✓ 左侧为通过数，右侧为总数。"
        "横线表示不适用或没有通过核对的测量。方括号内为百分比变化的 95% 区间。",
        "P01 计请求构造和字典往返，P02 计完成的请求，"
        "P06 计 Item，P07 至 P09 计处理行数，"
        "P10 计通过去重的唯一记录，P11 计消费者处理量，"
        "P13 计文件槽位，P14 计收到的消息。"
        "单位均为每秒。P09 分母为初始化与切换时间之和。",
    ]
    body.append(
        _table(
            [
                "场景",
                "配置",
                "有效轮数",
                *_versions(data),
                *(f"末列版本比 {v} %" for v in _versions(data)[:-1]),
            ],
            _compare(data),
        )
    )
    resources = _table(
        [
            "场景",
            "版本",
            "导入 s",
            "进程 s",
            "CPU %",
            "CPU 秒/万条",
            "峰值 MiB",
            "GC 次",
            "Redis 命令/千条",
            "MySQL 提交",
            "MySQL 容器 CPU %",
        ],
        _resources(data),
    )
    if resources:
        body.extend(
            [
                "## 资源成本",
                resources,
                "CPU 以单个核心为 100%。进程时间包含启动、预热、收尾和核对。"
                "Redis 读数包括监控轮询及 Lua 内部命令，命令数与网络往返次数不同。"
                "服务 CPU 取进程期间 Docker 采样均值，短测可能没有样本。",
            ]
        )
    tails = _table(
        [
            "场景",
            "版本",
            "解析页/s",
            "首批 s",
            "排队",
            "HTTP",
            "解析",
            "提交",
            "交付",
            "确认观察",
            "HTTP P99",
        ],
        _tails(data),
    )
    if tails:
        body.extend(
            [
                "## HTTP 与交付延迟",
                tails,
                "时间列默认为 P95 毫秒，取逐轮分位数的中位数。"
                "交付和确认按每 50 条抽样，"
                "从构造请求算起。Redis 每秒轮询一次，确认观察包含等待采样的时间。"
                "各阶段最多保存最近 5 万个观测值。内存场景提交指 Pipeline 返回。",
            ]
        )
    long = _table(
        [
            "版本",
            "核对行数",
            "前段条/s",
            "尾段条/s",
            "RSS MiB/分",
            "FD",
            "Redis 连接",
            "MySQL 连接",
            "队列",
        ],
        _soak(rows),
    )
    if long:
        body.extend(
            [
                "## 持续运行",
                long,
                "去掉最初 120 秒和最后 10 个采样点，比较首尾各 300 个采样点。"
                "内存斜率来自每十点取一样本的线性拟合。连接数包含采样客户端。",
            ]
        )
    faults = _table(
        ["故障", "版本", "通过", "缺失", "重复", "错误确认", "P50 ms", "P95 ms"],
        _faults(data),
    )
    if faults:
        body.extend(
            [
                "## 故障恢复与数据完整性",
                faults,
                "故障列为所有轮次累计，耗时包含失败尝试和恢复操作，失败轮次也计时，"
                "只有通过对账的结果可视为恢复成功。按业务主键识别预期重投。"
                "文件覆盖和 topic 错投即使最终数量正确也判失败。",
            ]
        )
    output = _table(
        [
            "场景",
            "配置",
            "版本",
            "单位",
            "中位数",
            "总数",
            "缺失",
            "校验错误",
            "批回执 P95 ms",
            "P99 ms",
        ],
        _outputs(data),
    )
    if output:
        body.extend(
            [
                "## 文件与消息对账",
                output,
                "文件按实际下载量和 SHA-256 验证，缓存按命中数。"
                "Kafka 单分区每批 100 条，发送计至回执，计时后独立消费对账。"
                "one 为单 topic，distinct 为不同名称，two 为仅大小写不同。",
            ]
        )
    profiles = _table(
        ["场景", "版本", "输入量", "耗时 s", "前四项自身耗时 s"], _profiles(rows)
    )
    if profiles:
        body.extend(
            [
                "## 单独剖析",
                profiles,
                "剖析时间受工具影响，仅用于定位。"
                "runs.json 保留调用次数、累计时间与内存分配摘要。",
            ]
        )
    return body


def _narrative(rows, data):
    modes = sorted({d["mode"] for d in data})
    title = "# feapder 性能对比"
    warning = (
        "快速验证仅用于检查可运行性，不能作为正式排名。" if "quick" in modes else ""
    )
    analysis = next((d["mode"] for d in data), "")
    intro = (
        [title, warning, _intro(data)]
        if analysis
        else [title, "没有可比较的普通轮次。"]
    )
    result = [*intro]
    count = sum(1 for r in rows if "excluded" in r)
    if count:
        result.append(
            f"已标注 {count} 个驱动校准样本，未纳入排名。详见 excluded 字段。"
        )
    for mode in modes:
        if len(modes) > 1:
            result.append("## " + mode)
        result.extend(
            _sections(
                [d for d in data if d["mode"] == mode],
                [r for r in rows if r.get("mode", "full") == mode],
            )
        )
    result.extend(
        [
            "## 统计与复核",
            "以同配置、同序号配对。变化为末个测试版本与比较版的中位数之比减一。"
            "至少六对才以固定种子做 4,000 次配对 bootstrap。区间覆盖零时不判定领先。"
            "短筛和单次长测仅作方向性观察。发生缺失、错误内容或普通负载重复时，"
            "保留原始轮次并排除该轮的性能排名。",
            "P03 至 P05 主场景和 P15 按窗口内已成功交付的唯一记录计数。"
            "变参和 HTTP 503 按窗口内成功解析且最终全量核对通过的页面计数，"
            "以减小批次跨越时间边界的影响。对比变参时使用主场景的解析页速率。"
            "数据来自独立 uv 进程和专属 Docker 服务，负载仅指向回环地址。",
            "runs.json 和 runs.csv 可按 prefix 关联 samples.csv。"
            "containers.csv 按 epoch 对齐。"
            "summary.json 包含逐配置分位数、资源消耗和区间，"
            "dependencies.json 为实际包版本。",
        ]
    )
    return "\n\n".join(x for x in result if x) + "\n"


def _render(markdown):
    result = []
    for block in markdown.strip().split("\n\n"):
        text = html.escape(block)
        if block.startswith("|"):
            lines = text.splitlines()
            result.append('<div class="scroll"><table>')
            for idx, line in enumerate(lines):
                if idx == 1:
                    continue
                tag = "th" if not idx else "td"
                fields = line.strip("|").split("|")
                result.append(
                    "<tr>"
                    + "".join(f"<{tag}>{v.strip()}</{tag}>" for v in fields)
                    + "</tr>"
                )
            result.append("</table></div>")
        elif block.startswith("## "):
            result.append(f"<h2>{text[3:]}</h2>")
        elif block.startswith("# "):
            result.append(f"<h1>{text[2:]}</h1>")
        else:
            result.append(f"<p>{text}</p>")
    return "\n".join(result)


def build(folder: Path, out: Path) -> None:
    """只由本次证据生成可离线阅读的报告。"""
    out.mkdir(parents=True, exist_ok=True)
    rows = evidence(folder, out)
    incomplete = json.loads((out / "incomplete.json").read_text())
    data = summarize(rows, incomplete)
    export_summary(out, data)
    markdown = _narrative(rows, data)
    if incomplete:
        markdown += (
            f"\n另有 {len(incomplete)} 个进程未完成，已从速率中排除，"
            "见 incomplete.json 与对应时序。\n"
        )
    notes = folder / "findings.md"
    if notes.exists():
        commentary = notes.read_text().strip()
        (out / "findings.md").write_text(commentary + "\n")
        title, _, rest = markdown.partition("\n\n")
        markdown = title + "\n\n" + commentary + "\n\n## 分项数据\n\n" + rest
    (out / "report.md").write_text(markdown)
    template = (ROOT / "view.html").read_text()
    content = _render(markdown)
    prefix, _, body = content.partition("<h2>")
    page = template.replace("<!--header-->", prefix).replace(
        "<!--body-->", "<h2>" + body
    )
    (out / "report.html").write_text(
        page.replace(
            "/*data*/", json.dumps(data, ensure_ascii=False).replace("<", "\\u003c")
        )
    )
