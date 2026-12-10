"""创建 __init__.py。

Created on 2018-08-28 17:38:43
@author: Boris
@email:  boris_liu@foxmail.com
"""

from __future__ import annotations

from feapder.utils.tools import dumps_json


class CreateInit:
    """为当前目录生成导出全部模块的 __init__.py。"""

    def create(self) -> None:
        """在当前目录生成 __init__.py。

        ``__all__`` 包含当前目录下所有 .py 模块，已有的 __init__.py 会被覆盖。
        """
        __all__ = []

        import os

        path = os.getcwd()
        for file in os.listdir(path):
            if file.endswith(".py") and not file.startswith("__init__"):
                model = file.split(".")[0]
                __all__.append(model)

        del os

        with open("__init__.py", "w", encoding="utf-8") as file:
            text = f"__all__ = {dumps_json(__all__)}"
            file.write(text)
