"""feapder zip 命令：压缩文件夹。

Created on 2022/2/13 12:59 上午
@author: Boris
@email: boris_liu@foxmail.com
"""

from __future__ import annotations

import argparse
import os
import re
import zipfile


def is_ignore_file(ignore_files: list[str], filename: str) -> bool:
    """判断文件名是否匹配任一忽略规则。

    Args:
        ignore_files: 忽略规则，元素为正则表达式。
        filename: 文件名。

    Returns:
        匹配任一规则时为 True。
    """
    return any(re.search(ignore_file, filename) for ignore_file in ignore_files)


def zip(
    dir_path: str,
    zip_name: str,
    ignore_dirs: list[str] | None = None,
    ignore_files: list[str] | None = None,
) -> None:
    """将文件夹压缩为 zip 文件，压缩包内保留文件夹名作为顶层目录。

    会把工作目录切换到文件夹的父目录；压缩包自身总会被忽略，传入的 ignore_files
    不会被修改。

    Args:
        dir_path: 待压缩的文件夹路径。
        zip_name: 压缩包路径。
        ignore_dirs: 忽略的文件夹名，按名称精确匹配。
        ignore_files: 忽略的文件名规则，元素为正则表达式。
    """
    print(f"正在压缩 {dir_path} >> {zip_name}")
    ignore_files = [*(ignore_files or []), os.path.basename(zip_name)]
    with zipfile.ZipFile(zip_name, "w") as file:
        dir_name = os.path.basename(dir_path)
        parent_dir = os.path.dirname(dir_path)
        if parent_dir:
            os.chdir(parent_dir)
        for path, dirs, filenames in os.walk(dir_name):
            # 修改原dirs，方式遍历忽略文件夹里的文件
            if ignore_dirs:
                dirs[:] = [d for d in dirs if d not in ignore_dirs]
            for filename in filenames:
                if ignore_files and is_ignore_file(ignore_files, filename):
                    continue

                filepath = os.path.join(path, filename)
                print(f"  adding {filepath}")
                file.write(filepath)

    print(f"压缩成功 {dir_path} >> {zip_name}")


def parse_args() -> argparse.Namespace:
    """解析 feapder zip 的命令行参数。

    Returns:
        解析结果。
    """
    parser = argparse.ArgumentParser(
        description=(
            "压缩文件夹, 默认排除以下文件夹及文件 .git,__pycache__,.idea,venv,.DS_Store"
        ),
        usage="feapder zip dir_path [zip_name]",
    )
    parser.add_argument("dir_path", type=str, help="文件夹路径")
    parser.add_argument(
        "zip_name", type=str, nargs="?", help="压缩后的文件名，默认为文件夹名.zip"
    )
    parser.add_argument("-i", help="忽略文件，逗号分隔，支持正则", metavar="")
    parser.add_argument("-I", help="忽略文件夹，逗号分隔，支持正则 ", metavar="")
    parser.add_argument("-o", help="输出路径，默认为当前目录", metavar="")

    return parser.parse_args()


def main() -> None:
    """执行 feapder zip 命令，默认忽略常见的版本控制、缓存和虚拟环境目录。"""
    ignore_dirs = [".git", "__pycache__", ".idea", "venv", "env"]
    ignore_files = [".DS_Store"]
    args = parse_args()
    if args.i:
        ignore_files.extend(args.i.split(","))
    if args.I:
        ignore_dirs.extend(args.I.split(","))
    dir_path = args.dir_path
    zip_name = args.zip_name or os.path.basename(dir_path) + ".zip"
    if args.o:
        zip_name = os.path.join(args.o, os.path.basename(zip_name))

    zip(dir_path, zip_name, ignore_dirs=ignore_dirs, ignore_files=ignore_files)
