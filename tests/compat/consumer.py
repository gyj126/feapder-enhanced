"""检查下游使用公开接口时的静态类型。"""

from __future__ import annotations

from feapder import BaseParser, Request, Response


def transform(request: Request) -> Request:
    """验证普通函数中间件。"""
    return request


class Demo(BaseParser):
    """用绑定方法构造请求。"""

    def check(self, request: Request, response: Response) -> bool:
        """仅接受成功的响应。"""
        return response.ok

    def start_requests(self) -> list[Request]:
        """直接下载并使用请求级校验。"""
        return [
            Request(
                "http://localhost/",
                callback=self.parse,
                validate=self.check,
                download_midware=False,
            ),
            Request(callback="parse", validate="check", download_midware=transform),
        ]
