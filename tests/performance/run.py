"""发行版与候选 wheel 性能比较的统一入口。"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import tempfile
from pathlib import Path

import lab
from matrix import bench


def _options():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--mode", choices=["quick", "full"], default="quick")
    p.add_argument("--cases", help="逗号分隔的 P01…P15 或 F01…F08")
    p.add_argument(
        "--stages",
        default="main,fixed,errors,recovery,ports,limited,profile,long,screen,control",
    )
    p.add_argument("--out", type=Path, default=Path("feapder-results"))
    p.add_argument("--resume", type=Path, help="继续已有的本机隔离环境")
    p.add_argument(
        "--keep", action="store_true", help="保留本轮工作目录和隔离服务以便复测"
    )
    p.add_argument(
        "--report-only", type=Path, help="使用已导出的数据目录或原始工作目录"
    )
    source = p.add_mutually_exclusive_group()
    source.add_argument("--candidate-wheel", type=Path, help="待验证的本地 wheel")
    source.add_argument("--candidate-version", help="发布后复核的增强版版本号")
    args = p.parse_args()
    args.candidate = args.candidate_wheel or args.candidate_version
    if args.candidate and (args.resume or args.report_only):
        p.error("续跑或重新导出时沿用已保存的版本，请勿重新指定候选包")
    args.selected = set(args.cases.upper().split(",")) if args.cases else set()
    args.stages = set(args.stages.split(","))
    known = {f"P{i:02d}" for i in range(1, 16)} | {f"F{i:02d}" for i in range(1, 9)}
    if args.selected - known or args.stages - {
        "main",
        "fixed",
        "errors",
        "recovery",
        "ports",
        "limited",
        "profile",
        "long",
        "screen",
        "control",
    }:
        p.error("场景或阶段不在测试矩阵内")
    return args


def measure(folder: Path, args: argparse.Namespace) -> None:
    """启动 Docker 采样器并按固定顺序驱动测试。"""
    cfg = json.loads((folder / "lab.json").read_text())
    if not cfg["project"].startswith("feapbench"):
        raise ValueError("非本工具创建的临时环境")
    stop = folder / "stop-sampling"
    stop.unlink(missing_ok=True)
    with subprocess.Popen(
        [sys.executable, str(lab.ROOT / "services.py"), str(folder)]
    ) as proc:
        try:
            bench(folder, args.mode, args.selected, args.stages)
        finally:
            stop.touch()
            try:
                code = proc.wait(timeout=8)
            except subprocess.TimeoutExpired:
                proc.terminate()
                code = proc.wait(timeout=8)
            if code:
                print("容器采样器退出，请核验数据覆盖范围", file=sys.stderr)


def _audit(folder):
    subprocess.run(
        [*lab.command(lab.VERSIONS[-1]), str(lab.ROOT / "audit.py")],
        env={**lab.env(), "UV_OFFLINE": "1"},
        cwd=folder,
        check=True,
    )


def _export(folder, out):
    import report

    report.build(folder, out.resolve())


def main() -> None:
    """无参数时创建临时环境，导出报告后自动清理。"""
    args = _options()
    if args.report_only:
        _export(args.report_only.resolve(), args.out)
        return
    if args.resume:
        folder = args.resume.resolve()
        measure(folder, args)
        _audit(folder)
        _export(folder, args.out)
        return
    if args.keep:
        folder = Path(tempfile.mkdtemp(prefix="feapbench-")) / "lab"
        print(f"本地工作目录 {folder}", flush=True)
        lab.up(folder, args.candidate)
        measure(folder, args)
        _audit(folder)
        _export(folder, args.out)
        return
    with tempfile.TemporaryDirectory(prefix="feapbench-") as root:
        folder = Path(root) / "lab"
        try:
            lab.up(folder, args.candidate)
            measure(folder, args)
            _audit(folder)
        finally:
            if (folder / "lab.json").exists():
                lab.compose(folder, "down", "-v")
            if (folder / "raw.jsonl").exists():
                _export(folder, args.out)


if __name__ == "__main__":
    main()
