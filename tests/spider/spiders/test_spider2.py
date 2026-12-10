"""
Created on 2021-02-08 16:06:12
---------
@summary:
---------
@author: Boris
"""

from items import *

import feapder


class TestSpider2(feapder.Spider):
    def start_requests(self):
        for i in range(100):
            yield feapder.Request(f"https://www.baidu.com#{i}")

    def parse(self, request, response):
        title = response.xpath("//title/text()").extract_first()  # 取标题
        item = spider_data_item.SpiderDataItem()  # 声明一个item
        item.title = title  # 给item属性赋值
        yield item  # 返回item， item会自动批量入库
