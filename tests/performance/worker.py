"""每轮仅加载一个发行包，原始结果与进程日志分开写。"""

from __future__ import annotations

import faulthandler
import json
import sys
from importlib import metadata
from pathlib import Path
from time import perf_counter


def main() -> None:
    """校验发行包后执行一个独立测量。"""
    t = perf_counter()
    from common import configure

    c = json.loads(sys.argv[1])
    v = c["version"]
    name = "feapder" if v == "1.9.3" else "feapder-enhanced"
    snapshot = json.loads(Path(f"{v}.json").read_text())
    assert metadata.version(name) == snapshot["packages"][name]
    if v == "candidate" and "sha256" in snapshot:
        import hashlib

        wheel = Path(snapshot["wheel"])
        assert hashlib.sha256(wheel.read_bytes()).hexdigest() == snapshot["sha256"]
    configure(c)
    if c["case"] in ("P03", "P04", "P05", "P15"):
        import crawl as test
    else:
        import modules as test
    faulthandler.dump_traceback_later(c["seconds"] + (35 if c.get("errors") else 60))
    result = dict(cold_s=perf_counter() - t, **test.run(c))
    faulthandler.cancel_dump_traceback_later()
    Path(c["prefix"] + ".json").write_text(json.dumps({**c, **result}))


if __name__ == "__main__":
    main()
