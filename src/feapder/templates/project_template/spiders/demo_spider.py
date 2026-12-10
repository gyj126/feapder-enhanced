"""示例爬虫，可作为编写新爬虫的参考，不需要时直接删除。

Created on {DATE}
@author: {USER}
"""

from __future__ import annotations

from collections.abc import Iterator

import feapder
from feapder.network.response import Response


class DemoSpider(feapder.AirSpider):
    """抓取示例页面并打印标题的 AirSpider。"""

    def start_requests(self) -> Iterator[feapder.Request]:
        """产出起始请求。"""
        yield feapder.Request("https://www.example.com")

    def parse(self, request: feapder.Request, response: Response | None) -> None:
        """解析页面标题。"""
        # 请求设置 auto_request=False 时不会下载，response 为 None
        if response is None:
            return
        title = response.xpath("//title/text()").extract_first()
        print(title)


if __name__ == "__main__":
    DemoSpider().start()
