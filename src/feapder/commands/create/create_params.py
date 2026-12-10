"""解析请求地址中的参数。

Created on 2021/4/25 10:22 上午
@author: Boris
@email: boris_liu@foxmail.com
"""

from __future__ import annotations

import sys

from feapder.utils.tools import dumps_json


class CreateParams:
    """将控制台输入的请求地址拆分为 url 和 params 并打印。"""

    def get_data(self) -> str:
        """从标准输入读取多行，直到空行为止。

        Returns:
            各行去除首尾空白后拼接的结果。
        """
        print("请输入请求地址")
        data = []
        while True:
            line = sys.stdin.readline().strip()
            if not line:
                break

            data.append(line)

        return "".join(data)

    def get_params(self, url: str) -> dict[str, str]:
        """解析地址中 ``?`` 之后的参数，参数值不解码。

        Args:
            url: 请求地址。

        Returns:
            参数字典。

        Raises:
            IndexError: 某个参数不含 ``=``。
        """
        params_json = {}
        params = url.split("?")[-1].split("&")
        for param in params:
            key_value = param.split("=", 1)
            params_json[key_value[0]] = key_value[1]

        return params_json

    def create(self) -> None:
        """读取请求地址并打印 url 和 params。"""
        data = self.get_data()

        params = self.get_params(data)
        url = data.split("?")[0]

        print(f'url = "{url}"')
        print(f"params = {dumps_json(params)}")
