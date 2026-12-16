"""管理只绑定本机的临时服务、三组发行包与独立子进程。"""

from __future__ import annotations

import hashlib
import json
import os
import re
import secrets
import shutil
import socket
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parent
VERSIONS = ("1.9.3", "1.9.3.3", "1.9.3.4")
COMMON = (
    "psutil==7.2.2",
    "requests==2.34.2",
    "urllib3==2.8.0",
    "lxml==6.2.1",
    "parsel==1.12.1",
    "DBUtils==3.2.0",
    "pymysql==1.2.4",
    "loguru==0.8.0",
)


def candidate_spec(folder: Path, source: Path | str) -> dict:
    """冻结本地构建产物或指定的 PyPI 版本，避免续跑混入其他候选包。"""
    if isinstance(source, Path):
        if not re.fullmatch(r"feapder_enhanced-[\w.]+-[\w.-]+\.whl", source.name):
            raise ValueError("需要 feapder-enhanced wheel")
        target = folder / source.name
        if target != source.resolve():
            shutil.copyfile(source, target)
        spec = {
            "wheel": target.name,
            "version": target.name.split("-")[1],
            "sha256": hashlib.sha256(target.read_bytes()).hexdigest(),
        }
    else:
        if not re.fullmatch(r"\d+\.\d+\.\d+\.\d+", source):
            raise ValueError("需要四段发行版本号")
        spec = {"version": source}
    (folder / "candidate-spec.json").write_text(json.dumps(spec))
    return spec


def _candidate_dep(folder):
    spec = json.loads((folder / "candidate-spec.json").read_text())
    if "wheel" not in spec:
        return f"feapder-enhanced[kafka]=={spec['version']}"
    wheel = folder / spec["wheel"]
    if hashlib.sha256(wheel.read_bytes()).hexdigest() != spec["sha256"]:
        raise ValueError("候选包 SHA-256 发生变化")
    return f"feapder-enhanced[kafka] @ {wheel.as_uri()}"


def command(version: str, folder: Path | None = None) -> list[str]:
    """选择隔离解释器和互斥的发行包。"""
    deps = [*COMMON]
    if version == VERSIONS[0]:
        deps.extend(
            ("feapder==1.9.3", "redis==3.5.3", "six", "packaging", "setuptools<81")
        )
    else:
        deps.extend(
            (
                _candidate_dep(folder)
                if version == "candidate"
                else f"feapder-enhanced[kafka]=={version}",
                "redis==8.2.0",
                "confluent-kafka==2.16.2",
            )
        )
    args = ["uv", "run", "--no-project", "--isolated", "--python", "3.12"]
    for dep in deps:
        args.extend(["--with", dep])
    return [*args, "python"]


def env() -> dict[str, str]:
    """仅保留运行 uv 的必要环境变量。"""
    keep = (
        "HOME",
        "USER",
        "PATH",
        "TMPDIR",
        "LANG",
        "LC_ALL",
        "UV_CACHE_DIR",
        "UV_OFFLINE",
    )
    return {
        **{k: os.environ[k] for k in keep if k in os.environ},
        "LOG_LEVEL": "ERROR",
        "NO_PROXY": "*",
        "PYTHONHASHSEED": "0",
        "PYTHONUNBUFFERED": "1",
    }


def provision(folder: Path, candidate: Path | str | None = None) -> None:
    """预装并核实发行版本与实际导入位置。"""
    spec = candidate_spec(folder, candidate) if candidate else {}
    for v in (*VERSIONS, "candidate") if spec else VERSIONS:
        script = (
            "from importlib import metadata as m; import feapder,sys,json; "
            "print(json.dumps(dict(python=sys.version,location=feapder.__file__,"
            "packages={d.name:d.version for d in m.distributions()})))"
        )
        snap = subprocess.check_output(
            [*command(v, folder), "-c", script], cwd=folder, env=env(), text=True
        )
        d = json.loads(snap.strip().splitlines()[-1])
        name = "feapder" if v == VERSIONS[0] else "feapder-enhanced"
        if v == "candidate":
            d.update(spec)
        assert d["packages"][name] == d.get("version", v)
        assert "site-packages" in d["location"]
        (folder / f"{v}.json").write_text(json.dumps(d, indent=2))
        print(v, d["location"], flush=True)


def ports() -> list[int]:
    """选择本机可用的五个不同端口。"""
    sockets = []
    try:
        for _ in range(5):
            s = socket.socket()
            s.bind(("127.0.0.1", 0))
            sockets.append(s)
        return [s.getsockname()[1] for s in sockets]
    finally:
        for s in sockets:
            s.close()


def up(folder: Path, candidate: Path | str | None = None) -> None:
    """创建仅监听回环地址的临时环境。"""
    folder.mkdir(parents=True, exist_ok=False)
    provision(folder, candidate)
    conf = (ROOT.parent / "docker-compose.yml").read_text()
    numbers = ports()
    secret = secrets.token_hex(20)
    for old, num in zip([16379, 13306, 18086, 19092], numbers):
        conf = conf.replace(str(old), str(num))
    conf = conf.replace('      - "', '      - "127.0.0.1:')
    conf = conf.replace("feapder-test-token", secret).replace("feapder123", secret)
    conf = conf.replace(
        "MYSQL_ROOT_PASSWORD: feapder", "MYSQL_ROOT_PASSWORD: " + secret
    )
    conf = conf.replace("-pfeapder", "-p" + secret)
    conf += f"""
  legacy:
    image: influxdb:1.8
    ports:
      - "127.0.0.1:{numbers[4]}:8086"
    environment:
      INFLUXDB_DB: crawler
      INFLUXDB_REPORTING_DISABLED: "true"
"""
    project = "feapbench" + secrets.token_hex(5)
    for name, content in [
        ("stack.yml", conf),
        (
            "lab.json",
            json.dumps({"ports": numbers, "project": project, "secret": secret}),
        ),
    ]:
        p = folder / name
        p.touch(mode=0o600)
        p.write_text(content)
    compose(folder, "up", "-d", "--wait", "--wait-timeout", "180")


def compose(folder: Path, *args: str) -> None:
    """在本轮专属项目内调用 Compose。"""
    cfg = json.loads((folder / "lab.json").read_text())
    if not cfg["project"].startswith("feapbench"):
        raise ValueError("专用项目名称不匹配")
    subprocess.run(
        [
            "docker",
            "compose",
            "-p",
            cfg["project"],
            "-f",
            str(folder / "stack.yml"),
            *args,
        ],
        check=True,
    )


if __name__ == "__main__":
    import sys

    target = Path(sys.argv[2]).resolve()
    if sys.argv[1] == "up":
        up(target)
    elif sys.argv[1] == "down":
        compose(target, "down", "-v")
