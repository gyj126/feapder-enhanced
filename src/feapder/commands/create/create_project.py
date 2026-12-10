"""创建项目。

Created on 2018-08-28 17:38:43
@author: Boris
@email:  boris_liu@foxmail.com
"""

from __future__ import annotations

import getpass
import os
import shutil

import feapder.utils.tools as tools


def deal_file_info(file: str) -> str:
    """替换模板中的 {DATE} 和 {USER} 占位符。

    用户名优先取环境变量 FEAPDER_USER，否则取当前登录用户。

    Args:
        file: 模板内容。

    Returns:
        替换后的内容。
    """
    file = file.replace("{DATE}", tools.get_current_date())
    return file.replace("{USER}", os.getenv("FEAPDER_USER") or getpass.getuser())


class CreateProject:
    """根据项目模板生成新项目。"""

    def copy_callback(
        self, src: str, dst: str, *, follow_symlinks: bool = True
    ) -> None:
        """复制模板文件，.py 文件会替换其中的 {DATE} 和 {USER} 占位符。

        Args:
            src: 源文件路径。
            dst: 目标文件路径。
            follow_symlinks: 复制非 .py 文件时是否跟随符号链接。
        """
        if src.endswith(".py"):
            with (
                open(src, encoding="utf-8") as src_file,
                open(dst, "w", encoding="utf8") as dst_file,
            ):
                content = src_file.read()
                content = deal_file_info(content)
                dst_file.write(content)

        else:
            shutil.copy2(src, dst, follow_symlinks=follow_symlinks)

    def create(self, project_name: str) -> None:
        """在当前目录生成项目，同名目录已存在时只打印提示。

        Args:
            project_name: 项目名，即生成的目录名。
        """
        if os.path.exists(project_name):
            print(f"{project_name} 项目已经存在")
        else:
            template_path = os.path.abspath(
                os.path.join(__file__, "../../../templates/project_template")
            )
            shutil.copytree(
                template_path, project_name, copy_function=self.copy_callback
            )

            print(f"\n{project_name} 项目生成成功")
