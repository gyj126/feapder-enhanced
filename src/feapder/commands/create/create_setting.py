"""生成配置文件。

Created on 2021/4/23 13:20
@author: mkdir700
@email:  mkdir700@gmail.com
"""

from __future__ import annotations

import os
import shutil


class CreateSetting:
    """在当前目录生成 setting.py。"""

    def create(self) -> None:
        """复制项目模板中的 setting.py 到当前目录，文件已存在时询问是否覆盖。"""
        if os.path.exists("setting.py"):
            confirm = input("配置文件已存在 是否覆盖 (y/n).  ")
            if confirm != "y":
                print("取消覆盖  退出")
                return

        template_file_path = os.path.abspath(
            os.path.join(__file__, "../../../templates/project_template/setting.py")
        )
        shutil.copy(template_file_path, "./", follow_symlinks=False)
        print("配置文件生成成功")
