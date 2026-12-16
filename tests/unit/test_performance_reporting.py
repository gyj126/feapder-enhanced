"""性能工具的统计口径回归测试，不启动任何网络服务。"""

from __future__ import annotations

import json
from pathlib import Path

import pytest


@pytest.fixture
def stats(monkeypatch):
    """脚本以独立入口执行，避免引入运行时依赖。"""
    monkeypatch.syspath_prepend(str(Path(__file__).parents[1] / "performance"))
    import analysis

    return analysis


def _row(v, rep, rps, *, valid=True):
    return {
        "version": v,
        "rep": rep,
        "rps": rps,
        "valid": valid,
        "case": "P02",
        "cpu_s": 1.0,
        "actual": 100,
        "label": "main",
        "missing": int(not valid),
        "redis": {"total_commands_processed": 100},
    }


def test_paired_requires_matching_valid_rounds(stats):
    base = [_row("old", i, 100) for i in range(8)]
    new = [_row("new", i, 90) for i in range(6)]
    new.extend([_row("new", 6, 10000, valid=False), _row("new", 8, 90000)])
    result = stats.paired(base, new)
    assert result == pytest.approx({"pairs": 6, "pct": -10, "lo": -10, "hi": -10})
    assert stats.paired(base, new[:2]) == pytest.approx({"pairs": 2, "pct": -10})
    assert stats.paired(base, new[6:]) == {}


def test_failed_results_and_profiling_are_not_ranked(stats):
    v = stats.VERSIONS[2]
    rows = [
        _row(v, 0, 100),
        _row(v, 1, 100000, valid=False),
        dict(_row(v, 2, 1000), profile="cpu"),
        dict(_row(v, 3, 1000), excluded="driver"),
    ]
    group = stats.summarize(rows)[0]["stats"][v]
    assert group["p50"] == 100
    assert group["valid"] == 1
    assert group["runs"] == 2
    assert group["missing"] == 1
    assert "p50" not in stats.summarize(rows[1:])[0]["stats"][v]


def test_http_screen_uses_verified_pages(stats):
    v = stats.VERSIONS[0]
    row = dict(_row(v, 0, 42), case="P05", parsed_rps=39)
    screen = dict(row, label="threads-1")
    summary = {d["label"]: d["stats"][v] for d in stats.summarize([screen, row])}
    assert summary["threads-1"]["p50"] == 39
    assert summary["main"]["p50"] == 42


def test_local_report_round_trip(stats, tmp_path):
    import report

    src = tmp_path / "src"
    src.mkdir()
    row = dict(
        _row(stats.VERSIONS[0], 0, 41),
        prefix="btest",
        peak_rss=7,
        cold_s=1,
        process_s=3,
    )
    (src / "raw.jsonl").write_text(json.dumps(row) + "\n")
    (src / "lab.json").write_text('{"secret":"private-example"}')
    (src / "1.9.3.json").write_text('{"location":"private-example","packages":{}}')
    out = tmp_path / "export"
    report.build(src, out)
    assert all("private-example" not in path.read_text() for path in out.iterdir())
    report.build(out, tmp_path / "second")
    for filename in ("report.html", "report.md", "runs.json", "summary.csv"):
        assert (out / filename).read_bytes() == (
            tmp_path / "second" / filename
        ).read_bytes()


def test_origin_injects_once_per_run(stats):
    from origin import payload

    failed = set()
    path = "/page/2048/50/1/5/"
    assert payload(path + "a", failed)[1] == 503
    body, code, delay, _ = payload(path + "a", failed)
    assert code == 200
    assert delay == 50
    assert len(body) == 2048
    assert payload(path + "b", failed)[1] == 503


def test_matrix_uses_independent_consumers_and_fixed_work(stats):
    import matrix
    from runner import identity

    cases = list(matrix.fixed())
    assert all(c["n"] >= 100000 for c in cases if c["case"] == "P01")
    assert all(c["n"] >= 50000 for c in cases if c["case"] == "P02")
    assert {c["workers"] for c in cases if c["case"] == "P11"} == {1, 2, 4}
    assert len({identity(dict(c, version="test", rep=0)) for c in cases}) == len(cases)
    assert len(list(matrix.screens("P05"))) == 16


def test_timeout_counts_as_attempt_and_prevents_unreliable_ranking(stats):
    first, _, last = stats.VERSIONS
    rows = [_row(first, 0, 10), _row(last, 0, 15)]
    timeout = {"case": "P02", "label": "main", "version": first}
    group = stats.summarize(rows, [timeout])[0]
    assert group["stats"][first]["runs"] == 2
    assert group["stats"][first]["valid"] == 1
    assert group["stats"][first]["timeouts"] == 1
    assert not group["changes"].get(first)


def test_interrupted_worker_keeps_only_sanitized_stack(stats, tmp_path):
    path = tmp_path / "trace"
    path.write_text(
        "irrelevant-secret\nTimeout (0:01)\nThread\n"
        '  File "/example/private/queue.py", line 99 in put\n'
    )
    assert stats._stacks(path) == [["queue.py:99 put"]]


def test_compare_candidate_against_real_baseline(stats):
    import matrix

    rows = [
        _row(v, i, speed)
        for i in range(6)
        for v, speed in [("1.9.3.4", 50), ("candidate", 100)]
    ]
    result = stats.summarize(rows)[0]
    assert result["changes"]["1.9.3.4"]["pct"] == 100
    assert matrix._versions("P08", candidate=True) == (*stats.VERSIONS, "candidate")
    assert matrix._versions("P05", candidate=True) == ("1.9.3.4", "candidate")


def test_candidate_wheel_must_match_original_digest(stats, tmp_path):
    import lab

    wheel = tmp_path / "feapder_enhanced-1.9.3.4-py3-none-any.whl"
    wheel.write_bytes(b"first")
    snapshot = lab.candidate_spec(tmp_path, wheel)
    assert snapshot["sha256"]
    assert any("file://" in arg for arg in lab.command("candidate", tmp_path))
    (tmp_path / wheel.name).write_bytes(b"second")
    with pytest.raises(ValueError, match="SHA-256"):
        lab.command("candidate", tmp_path)
