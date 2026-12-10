"""下载器，渲染下载器依赖的浏览器库为可选依赖，缺失时不导出。"""

import contextlib

from ._requests import RequestsDownloader, RequestsSessionDownloader

# 下面是非必要依赖
with contextlib.suppress(ModuleNotFoundError):
    from ._selenium import SeleniumDownloader
with contextlib.suppress(ModuleNotFoundError):
    from ._playwright import PlaywrightDownloader
