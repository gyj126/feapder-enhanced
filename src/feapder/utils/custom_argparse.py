"""支持为参数绑定处理函数的 ArgumentParser。

Created on 2018-10-15 14:32:12
@author: Boris
@email:  boris_liu@foxmail.com
"""

from __future__ import annotations

import argparse
from typing import Any, Callable


class ArgumentParser(argparse.ArgumentParser):
    """为每个参数绑定处理函数，调用 start 时自动执行。"""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        """初始化解析器。

        Args:
            *args: 透传给 argparse.ArgumentParser。
            **kwargs: 透传给 argparse.ArgumentParser。
        """
        self.functions: dict[str, Callable[..., Any] | None] = {}

        super().__init__(*args, **kwargs)

    def add_argument(self, *args: Any, **kwargs: Any) -> argparse.Action:
        """添加参数，并记录通过 ``function`` 绑定的处理函数。

        Args:
            *args: 透传给 argparse.ArgumentParser.add_argument。
            **kwargs: 透传给 argparse.ArgumentParser.add_argument，
                额外支持 ``function``：参数被设置时调用的函数。

        Returns:
            argparse 创建的 Action。
        """
        function = kwargs.pop("function") if "function" in kwargs else None
        key = self._get_optional_kwargs(*args, **kwargs)["dest"]
        self.functions[key] = function

        return super().add_argument(*args, **kwargs)

    def start(
        self,
        args: list[str] | None = None,
        namespace: argparse.Namespace | None = None,
    ) -> None:
        """解析命令行参数，并调用已设置参数绑定的处理函数。

        值为 True 的开关参数调用无参函数；值为 None 或 False（未传参数或
        store_false 开关被传入）时不调用；``nargs=1`` 的参数会解包成单个值。
        0、1 等与布尔值相等的普通值按值传入。

        Args:
            args: 待解析的参数列表，默认为 ``sys.argv[1:]``。
            namespace: 存放解析结果的命名空间。
        """
        parsed = self.parse_args(args=args, namespace=namespace)
        for key, value in vars(parsed).items():
            function = self.functions[key]
            if value is None or value is False or not callable(function):
                continue
            if value is True:
                function()
                continue
            if isinstance(value, list) and len(value) == 1:
                value = value[0]
            function(value)

    def run(self, args: str, values: object = None) -> None:
        """按参数名直接调用绑定的处理函数。

        Args:
            args: 参数的 dest 名称。
            values: 传给处理函数的值，为空时调用无参函数。

        Raises:
            Exception: 没有该参数名。
            TypeError: 该参数没有绑定处理函数。
        """
        if args not in self.functions:
            raise Exception(f"无此方法: {args}")

        function = self.functions[args]
        if function is None:
            raise TypeError(f"参数 {args} 没有绑定处理函数")

        if values:
            function(values)
        else:
            function()
