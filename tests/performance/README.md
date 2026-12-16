# feapder 本机性能实验

脚本默认加载三个正式发行包，按轮次交替执行。运行时不安装本仓库源码。要求 uv、可安装 Python 3.12 的环境、Docker Compose v2 以及仓库测试镜像，另需 influxdb:1.8。第一次准备需要访问发行包和镜像源，采集负载只访问回环地址。

## 使用

在仓库根目录运行。完整矩阵按小时计，适合接电且无其他 CPU 或磁盘密集型任务时执行。避免并行启动两组实验。快速模式仅验证流程。

~~~sh
uv run --no-project --python 3.12 python tests/performance/run.py --mode quick --out /tmp/feap-quick
uv run --no-project --python 3.12 python tests/performance/run.py --mode full --out /tmp/feap-full
uv run --no-project --python 3.12 python tests/performance/run.py --mode full --cases P02,P05,P08 --stages main,fixed --out /tmp/feap-core
uv run --no-project --python 3.12 python tests/performance/run.py --report-only /tmp/feap-full --out /tmp/feap-report
~~~

### 候选版本复测

用 `--candidate-wheel` 指定本地构建的可信 wheel，或用 `--candidate-version` 指定 PyPI 上的增强版版本号。P08 同轮运行三个发行基线和 candidate，其他场景比较 1.9.3.4 与 candidate。版本、依赖和本地 wheel 的 SHA-256 保存在 dependencies.json。工作目录会冻结候选包，续跑时省略候选参数。

~~~sh
uv build --wheel --out-dir /tmp/feap-wheel
uv run --no-project --python 3.12 python tests/performance/run.py --candidate-wheel /tmp/feap-wheel/*.whl --mode full --cases P08 --stages fixed,control,profile --out /tmp/feap-tasks
uv run --no-project --python 3.12 python tests/performance/run.py --candidate-wheel /tmp/feap-wheel/*.whl --mode full --cases P02,P05,P06,P09,P10,P13,P14,F01,F02,F03,F04,F05,F06,F07,F08 --stages main,fixed --out /tmp/feap-compare
~~~

P08 的 main 保持同一固定负载。control 阶段额外运行 http，使用 32 个解析线程分两批处理 400 个本地任务，页面 50 KiB、延迟 50 ms，校验 HTML 标题、任务状态和结果主键。时间包含线程池启动及批次排空，不等同于持续供给的 P05。

每次使用新的输出目录。同一配置可通过 --keep 运行并保留临时工作目录，命令会打印其路径。中断后使用 --resume 读取该目录中的 raw.jsonl，已完成轮次不会重跑。--resume 默认保留环境，复测后手工调用专属清理入口。没有指定 --keep 或 --resume 时，结束后自动删除专属容器、卷与临时目录。工作目录包含随机口令和原始服务日志，不应公开。不要将 --resume 或清理入口指向不可信目录。

~~~sh
uv run --no-project --python 3.12 python tests/performance/run.py --mode full --keep --out /tmp/feap-run
uv run --no-project --python 3.12 python tests/performance/run.py --mode full --resume "$LAB" --out /tmp/feap-run
uv run --no-project --python 3.12 python tests/performance/lab.py down "$LAB"
~~~

若发现驱动本身有问题，可在工作目录中提供 exclusions.json，将有证据表明驱动错误的 prefix 映射至原因，修正驱动后再续跑。被标记的原始轮次仍在导出文件中。业务对账失败、吞吐较低、偶发抖动均不属于驱动错误，不能据此移除数据。

## 实验边界

- lab.py 从 tests/docker-compose.yml 生成专属 Compose 项目与随机端口，使用独立 uv 进程和临时目录。仅传递运行所需的环境变量，不读取项目的本地爬虫配置。主要依赖显式锁定，完整解析结果在 dependencies.json。官方使用 redis-py 3.5.3 和 InfluxDB 1.8，两增强版使用 redis-py 8.2.0 和 InfluxDB 2.7。
- --stages 接受 main、fixed、control、errors、recovery、ports、limited、profile、long、screen 的逗号组合。--cases 接受 P01 至 P15 或 F01 至 F08。二者取交集。默认 quick 对固定工作量缩量，HTTP 预热 2 秒、采样 4 秒，每项一轮，跳过参数筛查。
- full 主场景 P03、P04、P05 运行真实 AirSpider 或 Spider，采用 32 线程、50 ms、50 KiB、领取 32、Session 复用、每页一条、批量上限 1000。预热 4 秒，稳态 30 秒，每版各 6 轮。数据源为独立 asyncio 服务，校验标题、ID、实际存储内容与队列。每 50 条抽样检查交付及 Redis 队列，按秒采样系统资源。P15 用 P05 负载，预热 10 秒后每版一次 1800 秒。爬虫进程和服务器进程分离，CPU 与 RSS 不含 HTTP 服务器。
- 变参筛查每个非基准配置先跑 1 轮，预热 2 秒、采样 5 秒。首次有效页面速率最大值相较最小值高出 5% 或有轮次失效则补到 3 轮。defaults 使用原包性能默认值 1 线程、关闭 Session，输出、日志和服务保持隔离。高并发会同时增加供给窗口，结果受客户端、服务容量及宿主共同限制。errors 阶段每 100 个 ID 固定让前 1、5 或 10 个首次返回 503，按主场景时长运行。recovery 对 5% 和 10% 重试负载关闭 Session 复用作独立对照。ports 使用四个本地 HTTP 端口轮流供给相同负载，检验更换目标端口能否缓解临时端口压力。limited 将同一无 Session 负载改为 16 线程。超时轮次保留在 incomplete.json 中，重复超时会继续其他配置。为诊断线程阻塞，超时记录仅保存脱敏后的函数栈。
- fixed 中 P01 每类 10 万次 Request 构造、to_dict、from_dict 和编号检查。P02 与 P06 使用真实 RequestBuffer、Collector、ParserControl 和 ItemBuffer 同步推进，关闭网络，真实 Redis 批量领取，内存 Pipeline 逐条检查内容，无后台轮询。P02 每轮 5 万条，按 200 条推进。P06 每轮 1000 请求，分别产生 1、10、100 条数据，控制每批最多 2000 个产物以防同步缓冲阻塞。
- P07 通过 MysqlPipeline 插入 1000 行或对预置主键执行批量更新，核查全部内容。P08 单模板 TaskSpider 从 MySQL 领取 400 个任务，走 Redis 派发、无网络解析、入库及状态更新，按主键联表核验。P09 初始化和切换包含 5000 行的过期批次，计时排除造数。P10 以 LiteFilter 指纹和实际 ItemBuffer 测 1 万条输入，0、30、90% 重复率，另存输入速率。P11 多进程同步起跑消费预置的 5 万条队列，计时不含入队及进程启动，含最后一次空领取。worker_cpu_s 为子进程 CPU 总秒数，其余进程采样只反映协调进程。
- P12 用 5000 条纯调度负载比较监控开关，启用时计入 flush 和关闭，并独立查询 measurement 是否有实际写入。两代监控后端不同。P13 每个槽位调用真实 FileSpider，单线程同步推进至收尾，按文件 SHA-256、统计不变量、真实写盘次数对账。P14 消息按 100 条缓冲，共 500 条，单分区，计至 flush 返回，之后核对高水位、消费数量、key、值与 topic。one 为单 topic，two 为 news/NEWS 加相同随机后缀，distinct 为 news/sports 加相同后缀。Kafka 使用 IPv4，本机容器只发布 IPv4 回环端口。
- control 另以 30 秒窗口复测 P05 的 64 线程配置，并复测 P02 的 32 和 1000 条批量、P06 的 5000 请求、P10 的 10 万 Item、P14 名称明确不同的双 topic。profile 单独运行 cProfile 和 tracemalloc，剖析轮次不进入吞吐统计。固定工作量预热使用独立前缀和较小输入，微基准关注 bench_s，wall_s 还包括准备、校验和释放资源。
- F01 在客户端确认命令处断开 Redis 连接，最长 250 ms，使用新消费实例验证超时重派。F02 在真实 commit 后注入回执丢失并使用 INSERT IGNORE 重试。F03 同请求跨批、首批返回失败。F04 子进程领取后异常退出。F05 原请求过期后再次领取，再让旧线程先完成。F06 真实 flush 成功后注入回执未知并按同键重发。F07 中断文件流，F08 模拟过期 run_id 延迟写入，均检查已有文件和正常重试。故障定点注入不等同于整个服务停机。
- 统计只比较同配置同序号的有效对。至少六对时使用配对 bootstrap 给出中位数比值的 95% 百分位区间。P95/P99 轮次速率仅作描述，单请求延迟来自逐轮样本。批次恰跨采样边界时并读 parsed_rps 与 rps。缺数据时保留失败证据，不给该轮排名。

## 输出

report.html 可直接离线打开，report.md 为同一份汇总。runs.json 保留全部原始统计及剖析，runs.csv 展平普通字段，summary.json 和 summary.csv 为分组及置信区间。samples.json 和 samples.csv 按 prefix 关联进程时序。containers.json 和 containers.csv 为容器时序，可按 epoch 与 process_s 对齐。测试工具的统计回归检查可用 uv run pytest tests/unit/test_performance_reporting.py 运行。
