"""feapder 命令行入口。

Created on 2020/5/8 2:24 PM
@author: Boris
@email: boris_liu@foxmail.com
"""

from __future__ import annotations

import os
import sys
from importlib.metadata import version as dist_version

import requests
from packaging import version

from feapder.commands import create_builder, retry, shell, zip

HELP = """
███████╗███████╗ █████╗ ██████╗ ██████╗ ███████╗██████╗
██╔════╝██╔════╝██╔══██╗██╔══██╗██╔══██╗██╔════╝██╔══██╗
█████╗  █████╗  ███████║██████╔╝██║  ██║█████╗  ██████╔╝
██╔══╝  ██╔══╝  ██╔══██║██╔═══╝ ██║  ██║██╔══╝  ██╔══██╗
██║     ███████╗██║  ██║██║     ██████╔╝███████╗██║  ██║
╚═╝     ╚══════╝╚═╝  ╚═╝╚═╝     ╚═════╝ ╚══════╝╚═╝  ╚═╝

Version: {version}
Document: https://feapder.com

Usage:
  feapder <command> [options] [args]

Available commands:
"""

NEW_VERSION_TIP = """
──────────────────────────────────────────────────────
New version available \033[31m{version}\033[0m → \033[32m{new_version}\033[0m
Run \033[33muv lock --upgrade-package feapder-enhanced\033[0m (project) \
or \033[33muv tool upgrade feapder-enhanced\033[0m (tool) to update!
"""

VERSION = dist_version("feapder-enhanced")


def _print_commands() -> None:
    print(HELP.rstrip().format(version=VERSION))
    cmds = {
        "create": "create project、spider、item and so on",
        "shell": "debug response",
        "zip": "zip project",
        "retry": "retry failed request or item",
    }
    for cmdname, cmdclass in sorted(cmds.items()):
        print(f"  {cmdname:<13} {cmdclass}")

    print('\nUse "feapder <command> -h" to see more info about a command')


def check_new_version() -> None:
    """检查 PyPI 上是否有新版本，有则打印升级提示。

    网络不可用或响应格式异常时直接跳过，不影响命令执行。
    """
    try:
        resp = requests.get("https://pypi.org/pypi/feapder-enhanced/json", timeout=3)
        last_version = resp.json()["info"]["version"]
        has_new_version = version.parse(VERSION) < version.parse(last_version)
    except (requests.RequestException, ValueError, KeyError, TypeError):
        return

    if not has_new_version:
        return

    tip = NEW_VERSION_TIP.format(
        version=f"feapder-enhanced=={VERSION}",
        new_version=f"feapder-enhanced=={last_version}",
    )
    # Windows 终端需要先执行一次 os.system 才能启用 ANSI 颜色
    if os.name == "nt":
        os.system("")
    print(tip)


def execute() -> None:
    """解析命令行参数并分发到对应的子命令。"""
    try:
        args = sys.argv
        if len(args) < 2:
            _print_commands()
            check_new_version()
            return

        command = args.pop(1)
        if command == "create":
            create_builder.main()
        elif command == "shell":
            shell.main()
        elif command == "zip":
            zip.main()
        elif command == "retry":
            retry.main()
        else:
            _print_commands()
    except KeyboardInterrupt:
        pass

    check_new_version()


if __name__ == "__main__":
    execute()
