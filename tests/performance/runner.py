"""串行轮换版本并保存每次运行的原始记录。"""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import time
import uuid
from collections.abc import Iterator, Sequence
from contextlib import ExitStack, contextmanager
from pathlib import Path

from lab import ROOT, VERSIONS, command, env


@contextmanager
def server() -> Iterator[int]:
    """托管本轮本地 HTTP 进程。"""
    with subprocess.Popen(
        [sys.executable, str(ROOT / "origin.py")], stdout=subprocess.PIPE, text=True
    ) as service:
        try:
            yield int(service.stdout.readline())
        finally:
            service.terminate()


def execute(folder: Path, c: dict) -> dict:
    """运行独立工作进程，超时保留证据。"""
    name = c["prefix"]
    epoch = time.time()
    t = time.monotonic()
    with (
        (folder / f"{name}.log").open("w") as log,
        subprocess.Popen(
            [*command(c["version"], folder), str(ROOT / "worker.py"), json.dumps(c)],
            env={**env(), "UV_OFFLINE": "1"},
            cwd=folder,
            stdout=log,
            stderr=log,
            start_new_session=True,
        ) as p,
    ):
        try:
            grace = 55 if c.get("errors") else 150
            p.wait(timeout=c["seconds"] + grace)
        except (subprocess.TimeoutExpired, KeyboardInterrupt) as error:
            # uv 和实际解释器属于同一个专属进程组，退出时都要清理。
            os.killpg(p.pid, signal.SIGKILL)
            p.wait()
            with (folder / "incomplete.jsonl").open("a") as stream:
                print(
                    json.dumps({**c, "epoch": epoch, "reason": type(error).__name__}),
                    file=stream,
                )
            raise
    path = folder / f"{name}.json"
    if p.returncode or not path.exists():
        # 框架或数据库驱动的异常中可能含有本轮连接信息，只在本机临时目录保留。
        print(f"请在本机检查 {name}.log", flush=True)
        raise RuntimeError(f"基准子进程异常 {name}")
    d = json.loads(path.read_text())
    d["epoch"] = epoch
    d["process_s"] = round(time.monotonic() - t, 4)
    with (folder / "raw.jsonl").open("a") as f:
        print(json.dumps(d), file=f)
    print(
        name,
        c["case"],
        c["label"],
        c["version"],
        d["valid"],
        round(d["rps"], 2),
        d.get("missing"),
        flush=True,
    )
    return d


def identity(c: dict) -> tuple:
    """续跑时区分探测、正式轮次及剖析。"""
    return (
        c["case"],
        c.get("label", "main"),
        c["version"],
        c["rep"],
        "cpu" if isinstance(c.get("profile"), list) else c.get("profile"),
        c.get("mode", "full"),
    )


def _attempt(folder, case):
    # 保留每次未完成记录，用新的隔离前缀补测，禁止被动跳过死锁。
    limit = 5 if case.get("errors") else 3
    for attempt in range(limit):
        try:
            return execute(folder, case)
        except subprocess.TimeoutExpired:
            if attempt + 1 == limit:
                print(f"{case['prefix']} 多次超时，保留失败并继续其他配置", flush=True)
                return {**case, "valid": False, "incomplete": True}
            print(f"{case['prefix']} 进程超时，保留未完成证据并补测", flush=True)
            case = dict(case, prefix="b" + uuid.uuid4().hex[:14])
    raise RuntimeError("没有可用测量")


def series(
    folder: Path,
    cases: list[dict],
    rounds: int = 1,
    versions: Sequence[str] = VERSIONS,
    *,
    history: dict | None = None,
) -> None:
    """按轮次交替发行包，已落盘的数据可用于恢复。"""
    history = {} if history is None else history
    with ExitStack() as stack:
        port = stack.enter_context(server())
        for c in cases:
            if c.get("origins"):
                extra = [stack.enter_context(server()) for _ in range(c["origins"] - 1)]
                c = dict(c, ports=[port, *extra])
            for idx in range(rounds):
                order = list(versions)
                if (idx // len(order)) % 2:
                    order.reverse()
                k = idx % len(order)
                for v in order[k:] + order[:k]:
                    case = {
                        "threads": 32,
                        "size": 50 * 1024,
                        "delay": 50,
                        "warm": 4,
                        "seconds": 30,
                        "http": port,
                        "label": "main",
                        "version": v,
                        "rep": idx,
                    }
                    case.update(c, prefix="b" + uuid.uuid4().hex[:14])
                    stamp = identity(case)
                    if stamp not in history:
                        history[stamp] = _attempt(folder, case)


if __name__ == "__main__":
    folder = Path(sys.argv[1]).resolve()
    series(folder, json.loads(sys.argv[2]), int(sys.argv[3]), sys.argv[4:] or VERSIONS)
