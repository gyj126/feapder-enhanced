"""将 ``key: value`` 格式的文本转为 json。

Created on 2018-08-28 17:38:43
@author: Boris
@email:  boris_liu@foxmail.com
"""

from __future__ import annotations

import pyperclip

import feapder.utils.tools as tools


class CreateJson:
    """将剪切板中 ``key: value`` 格式的多行文本转为 json 并打印。"""

    def get_data(self) -> list[str]:
        """提示用户复制内容后读取剪切板并回显。

        制表符替换为 4 个空格，遇到第一个空行即停止读取。

        Returns:
            去除首尾空白后的各行。
        """
        input(
            "请复制需要转换的内容（xxx:xxx格式，支持多行），复制后按任意键读取剪切板内容\n"
        )

        text = pyperclip.paste()
        print(text + "\n")

        data = []
        for line in text.split("\n"):
            line = line.strip().replace("\t", " " * 4)
            if not line:
                break

            data.append(line)

        return data

    def create(self, sort_keys: bool = False) -> None:
        """将剪切板内容转为 json 并打印。

        重复的 key 用 ``&`` 拼接其值，以 ``:`` 开头的行被跳过。

        Args:
            sort_keys: 是否按 key 排序输出。
        """
        contents = self.get_data()

        json = {}
        for content in contents:
            content = content.strip()
            if not content or content.startswith(":"):
                continue

            regex = r"([^:\s]*)[:|\s]*(.*)"

            result = tools.get_info(content, regex, fetch_one=True)
            if result[0] in json:
                json[result[0]] = json[result[0]] + "&" + result[1]
            else:
                json[result[0]] = result[1].strip()

        print(tools.dumps_json(json, sort_keys=sort_keys))
