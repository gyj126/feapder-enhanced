# FEAPDER ENHANCED

![](https://img.shields.io/badge/python-3.9+-brightgreen)
[![CI](https://github.com/gyj126/feapder-enhanced/actions/workflows/ci.yml/badge.svg)](https://github.com/gyj126/feapder-enhanced/actions/workflows/ci.yml)
[![PyPI](https://img.shields.io/pypi/v/feapder-enhanced)](https://pypi.org/project/feapder-enhanced/)

> feapder-enhanced 是基于 [Boris-code/feapder](https://github.com/Boris-code/feapder) 的增强发行版，版本号跟随上游（如 `1.9.3.1` 基于上游 `1.9.3`）。
> 导入名与命令行仍为 `feapder`，因此不能与官方 `feapder` 包同时安装，安装前请先 `pip uninstall feapder`。
> 原项目版权归原作者所有，遵循 [MIT 协议](./LICENSE)。

## 与官方 feapder 的差异

### 新增功能

- **FileSpider 文件下载爬虫**：一个任务批量下载多个文件，自动追踪进度，支持两步请求（先调接口换直链再下载）、本地落盘或上传云存储、Redis/MySQL 跨任务文件去重，详见 [FileSpider 文档](docs/usage/FileSpider.md)
- **Kafka 管道**：`KafkaItem` + `KafkaPipeline`，`pip install "feapder-enhanced[kafka]"`，详见 [pipeline 文档](docs/source_code/pipeline.md)
- **InfluxDB 2.x + Grafana 监控**：按 项目/爬虫/主机 维度打点，含 HTTP 状态码、请求耗时、心跳与内存，附带 [Grafana 看板](monitoring/grafana/README.md)
- **飞书卡片告警**：按告警级别着色，支持按 `user_id` @指定人
- **请求级 validate**：`Request(validate=...)` 为单个请求指定响应校验函数

### 不兼容变更

从官方 feapder 迁移时请注意：

| 变更 | 说明 |
| --- | --- |
| 监控配置 | 改用 InfluxDB 2.x：`INFLUXDB_URL` / `INFLUXDB_TOKEN` / `INFLUXDB_ORG` / `INFLUXDB_BUCKET`，移除 1.x 的 HOST/PORT/USER/PASSWORD/DATABASE 配置及 feaplat 相关内容；依赖由 `influxdb` 改为 `influxdb-client` |
| 告警等级 | 仅 `INFO / WARNING / ERROR` 三档，`WARNING_LEVEL` 为阈值（默认 `INFO`），旧配置 `DEBUG` 仍为全量发送 |
| 请求成功率告警 | 阈值由 0.5 调整为 `WARNING_SUCCESS_RATE = 0.8`，且样本数达到 `WARNING_SUCCESS_RATE_MIN_COUNT = 100` 才检查 |
| BatchSpider 任务重置 | 每批次开始时重置**全部**任务状态（含 -1），`-1` 表示本批次失败、下批次重抓 |
| validate 返回 False | 会回调 `failed_request`（Spider 写入 failed 表），不再静默丢弃 |
| 默认参数 | TaskSpider/BatchSpider 的 `min_task_count`、`task_limit` 由 10000 调整为 1000；BatchSpider `check_task_interval` 由 5 秒调整为 10 秒 |

### 问题修复

修复了上游 1.9.3 中的若干问题，包括：干净环境缺少 `six`/`packaging` 依赖导致无法导入、Python 3.12 非法转义告警、`Decimal` 写入 MySQL 报错、AirSpider 丢弃 `failed_request` 返回值、流式响应未释放连接、BatchSpider 批次超时误报与建表竞态、告警重复发送等，完整列表见 [提交历史](https://github.com/gyj126/feapder-enhanced/commits/master)。

## 简介

1. feapder是一款上手简单，功能强大的Python爬虫框架，内置AirSpider、Spider、TaskSpider、BatchSpider四种爬虫解决不同场景的需求。
2. 支持断点续爬、监控报警、浏览器渲染、海量数据去重等功能。
3. 内置基于 InfluxDB 2.x + Grafana 的可视化监控，配置数据源、导入看板即可使用

读音: `[ˈfiːpdə]`

![feapder](http://markdown-media.oss-cn-beijing.aliyuncs.com/2023/09/04/feapder.jpg)


## 文档地址

- 官方文档：https://feapder.com
- github：https://github.com/gyj126/feapder-enhanced
- 上游仓库：https://github.com/Boris-code/feapder
- 更新日志：https://github.com/Boris-code/feapder/releases


## 环境要求：

- Python 3.9.0+
- Works on Linux, Windows, macOS

## 安装

From PyPi:

精简版

```shell
pip install feapder-enhanced
```

浏览器渲染版：
```shell
pip install "feapder-enhanced[render]"
```

完整版：

```shell
pip install "feapder-enhanced[all]"
```

三个版本区别：

1. 精简版：不支持浏览器渲染、不支持基于内存去重、不支持入库mongo
2. 浏览器渲染版：不支持基于内存去重、不支持入库mongo
3. 完整版：支持所有功能

完整版可能会安装出错，若安装出错，请参考[安装问题](docs/question/安装问题.md)

## 小试一下

创建爬虫

```shell
feapder create -s first_spider
```

创建后的爬虫代码如下：

```python
import feapder


class FirstSpider(feapder.AirSpider):
    def start_requests(self):
        yield feapder.Request("https://www.baidu.com")

    def parse(self, request, response):
        print(response)


if __name__ == "__main__":
    FirstSpider().start()
        
```

直接运行，打印如下：

```shell
Thread-2|2021-02-09 14:55:11,373|request.py|get_response|line:283|DEBUG|
                -------------- FirstSpider.parse request for ----------------
                url  = https://www.baidu.com
                method = GET
                body = {'timeout': 22, 'stream': True, 'verify': False, 'headers': {'User-Agent': 'Mozilla/5.0 (Windows NT 6.1; WOW64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/27.0.1453.93 Safari/537.36'}}

<Response [200]>
Thread-2|2021-02-09 14:55:11,610|parser_control.py|run|line:415|DEBUG| parser 等待任务...
FirstSpider|2021-02-09 14:55:14,620|air_spider.py|run|line:80|INFO| 无任务，爬虫结束
```

代码解释如下：

1. start_requests： 生产任务
2. parse： 解析数据


## 参与贡献

贡献之前请先阅读 [贡献指南](./CONTRIBUTING.md)

感谢所有做过贡献的人!

<a href="https://github.com/Boris-code/feapder/graphs/contributors">
  <img src="https://contrib.rocks/image?repo=Boris-code/feapder" />
</a>

## 爬虫工具推荐

1. 爬虫在线工具库：http://www.spidertools.cn
2. 验证码识别库：https://github.com/sml2h3/ddddocr

## 微信赞赏

如果您觉得这个项目帮助到了您，您可以帮作者买一杯咖啡表示鼓励 🍹

也可和作者交个朋友，解决您在使用过程中遇到的问题


![赞赏码](http://markdown-media.oss-cn-beijing.aliyuncs.com/2021/03/16/zan-shang-ma.png)

## 学习交流

<table border="0"> 
    <tr> 
     <td> 知识星球：17321694 </td> 
     <td> 作者微信： boris_tm </td> 
     <td> QQ群号：521494615</td>
    </tr> 
    <tr> 
    <td> <img src="http://markdown-media.oss-cn-beijing.aliyuncs.com/2020/02/16/zhi-shi-xing-qiu.jpeg" width=250px>
 </td> 
     <td> <img src="http://markdown-media.oss-cn-beijing.aliyuncs.com/2021/07/12/er-wei-ma.jpeg?x-oss-process=style/markdown-media" width="250px" /> </td> 
     <td> <img src="http://markdown-media.oss-cn-beijing.aliyuncs.com/2024/04/28/17142933285892.jpg" width="250px" /> </td> 
    </tr> 
  </table> 



  加好友备注：feapder
