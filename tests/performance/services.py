"""采集独立 Compose 项目每个容器的 CPU、内存与网络统计。"""

from __future__ import annotations

import json
import subprocess
import sys
import time
from pathlib import Path


def monitor(folder: Path) -> None:
    """限制在专属项目连接的五个容器内采样。"""
    project = json.loads((folder / "lab.json").read_text())["project"]
    ids = subprocess.check_output(
        [
            "docker",
            "compose",
            "-p",
            project,
            "-f",
            str(folder / "stack.yml"),
            "ps",
            "-q",
        ],
        text=True,
    ).split()
    assert len(ids) == 5
    with (
        subprocess.Popen(
            ["docker", "stats", "--format", "{{json .}}", *ids],
            text=True,
            stdout=subprocess.PIPE,
        ) as proc,
        (folder / "docker.jsonl").open("a") as out,
    ):
        try:
            for line in proc.stdout:
                if (folder / "stop-sampling").exists():
                    break
                if "{" not in line:
                    continue
                record, _ = json.JSONDecoder().raw_decode(line[line.index("{") :])
                print(
                    json.dumps(dict(epoch=time.time(), **record)),
                    file=out,
                    flush=True,
                )
        finally:
            proc.terminate()


if __name__ == "__main__":
    monitor(Path(sys.argv[1]).resolve())
