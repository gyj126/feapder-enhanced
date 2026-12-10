"""将浏览器的 cookie 转为 request 的 cookie。

Created on 2021/4/25 10:22 上午
@author: Boris
@email: boris_liu@foxmail.com
"""

from __future__ import annotations

import json

import pyperclip

from feapder.utils.tools import get_cookies_from_str, print_pretty


class CreateCookies:
    """读取剪切板中的浏览器 cookie 并打印为字典。"""

    def get_data(self) -> str:
        """提示用户复制 cookie 后读取剪切板内容并回显。

        Returns:
            剪切板中的文本。
        """
        input("请复制浏览器cookie (列表或字符串格式), 复制后按任意键读取剪切板内容\n")

        text = pyperclip.paste()
        print(text + "\n")

        return text

    def create(self) -> None:
        """将剪切板中的 cookie 转为字典并打印。

        支持浏览器导出的 json 列表（元素含 name、value）和 ``a=1; b=2`` 格式的字符串。
        """
        data = self.get_data()
        try:
            data_json = json.loads(data)
        except json.JSONDecodeError:
            data_json = None

        if isinstance(data_json, list) and all(isinstance(i, dict) for i in data_json):
            cookies = {i.get("name"): i.get("value") for i in data_json}
        else:
            cookies = get_cookies_from_str(data)

        print_pretty(cookies)
