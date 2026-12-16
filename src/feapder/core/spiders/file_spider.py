"""文件下载爬虫。

Created on 2026/4/7
"""

from __future__ import annotations

import hashlib
import os
import re
import tempfile
import warnings
from collections import namedtuple
from collections.abc import Generator, Iterable
from contextlib import contextmanager, suppress
from dataclasses import dataclass, field
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar, cast
from urllib.parse import unquote, urlparse

from redis.cluster import RedisCluster
from redis.exceptions import NoScriptError

import feapder.utils.tools as tools
from feapder import _scope
from feapder.buffer.delivery import current_delivery
from feapder.buffer.request_buffer import RequestBuffer
from feapder.core.parser_control import fetch, validate_response
from feapder.core.spiders.task_spider import (
    TaskSpider,
    _InvalidTaskBatchError,
    _RedisSeeds,
)
from feapder.dedup.file_dedup import FileDedup, MysqlFileDedup, RedisFileDedup
from feapder.network.item import Item, UpdateItem
from feapder.network.request import Request
from feapder.utils.log import log
from feapder.utils.perfect_dict import PerfectDict

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator
    from typing import Union

    from redis.typing import FieldT

    from feapder.core.base_parser import TaskParser
    from feapder.network.response import Response

    # 任务产出物；None 来自 Debug 模式下不更新任务时的 update_task_batch
    _TaskOutput = Union[Request, Item, Callable[[], object], None]

CONSOLE_PIPELINE_PATH = "feapder.pipelines.console_pipeline.ConsolePipeline"


FileTaskStats = namedtuple(
    "FileTaskStats",
    ["success", "fail", "skipped", "dup", "total"],
    defaults=(0, 0, 0, 0, 0),
)
"""文件下载任务统计

字段:
    success: 成功数（含跨任务去重缓存命中）
    fail:    失败数（重试耗尽 + process_file 显式返回 False）
    skipped: 跳过数（无效 URL、file_path 异常等）
    dup:     任务内重复 URL 数（不含首次出现）
    total:   总数

不变式: total == success + fail + skipped + dup

支持元组解包与命名访问:
    success, fail, skipped, dup, total = stats   # 解包
    stats.success, stats.fail, ...               # 命名访问
"""


@dataclass
class _SlotPlan:
    """派发单个任务时，各文件槽位的规划结果。"""

    run_id: str
    total: int
    cached_count: int = 0
    skipped_count: int = 0
    dup_count: int = 0
    # 槽位序号（字符串）-> 已确定的结果，缓存命中为文件路径，跳过为空串
    result_mapping: dict[str, str] = field(default_factory=dict)
    # 任务内重复槽位序号 -> 首次出现的槽位序号
    dup_to_source: dict[int, int] = field(default_factory=dict)
    seen_keys: dict[object, int] = field(default_factory=dict)
    pending_requests: list[Request] = field(default_factory=list)


class FileSpider(TaskSpider):
    """文件下载爬虫。

    基于 TaskSpider，专用于批量下载文件/图片的场景。
    - 一个任务包含多个待下载文件，由用户在 start_requests 中 yield 多个请求，
      每个请求占一个"文件槽位"，按 yield 顺序分配 index
    - 槽位支持两种模式：
      直链模式 - yield self.download_request(task, url)，拿到 url 直接下载
      接口模式 - yield feapder.Request(接口地址, callback=自己的方法)，
                 在回调中 yield 一个 download_request 完成下载。
                 适用于直链需先请求下载接口签发、且有效期只有几分钟的场景，
                 框架在同一线程内紧邻执行下载，任何失败都回退到重新调接口
    - 框架自动追踪每个任务的下载进度
    - 支持保存到本地磁盘或流式上传云存储
    - 任务成功/失败由用户在 on_task_all_done 中显式决定
    - 可选文件去重，同一去重键不重复下载
    """

    def __init__(
        self,
        redis_key: str,
        task_table: str,
        task_keys: list[str],
        save_dir: str | None = None,
        file_dedup: str | FileDedup | None = None,
        file_dedup_expire: int | None = None,
        task_table_type: str = "mysql",
        task_state: str = "state",
        min_task_count: int = 500,
        check_task_interval: float = 5,
        task_limit: int = 500,
        related_redis_key: str | None = None,
        related_batch_record: str | None = None,
        task_condition: str = "",
        task_order_by: str = "",
        thread_count: int | None = None,
        begin_callback: Callable[[], object] | None = None,
        end_callback: Callable[[], object] | None = None,
        delete_keys: tuple[str, ...] | list[str] | str | bool = (),
        keep_alive: bool | None = None,
        batch_interval: float = 0,
        use_mysql: bool = True,
        **kwargs: Any,
    ) -> None:
        """初始化文件下载爬虫。

        Args:
            redis_key: 任务等数据存放在 redis 中的 key 前缀。
            task_table: mysql 中的任务表。
            task_keys: 需要获取的任务字段列表。
            save_dir: 文件保存根目录；不传时从 setting.FILE_SAVE_DIR 读取
                （默认 "./downloads"），传入则覆盖配置。
            file_dedup: 文件去重策略。

                - None: 不去重（默认）
                - "redis": 使用 Redis Hash 去重
                - "mysql": 使用 MySQL 表去重
                - FileDedup 实例: 自定义去重实现
            file_dedup_expire: Redis 去重缓存过期时间（秒），仅 file_dedup="redis"
                时生效。
            task_table_type: 任务表类型，支持 redis、mysql。
            task_state: mysql 中任务表的任务状态字段。
            min_task_count: redis 中最少任务数，少于这个数量会从种子表中取任务。
            check_task_interval: 检查是否还有任务的时间间隔。
            task_limit: 每次从数据库中取任务的数量。
            related_redis_key: 有关联的其他爬虫任务表（redis）。
            related_batch_record: 有关联的其他爬虫批次表（mysql）。
            task_condition: 任务条件，用于筛选任务。
            task_order_by: 取任务时的排序条件。
            thread_count: 线程数。
            begin_callback: 爬虫开始回调函数。
            end_callback: 爬虫结束回调函数。
            delete_keys: 爬虫启动时删除的 key。
            keep_alive: 爬虫是否常驻。
            batch_interval: 抓取时间间隔（天）。
            use_mysql: 是否使用 mysql 数据库。
            **kwargs: 透传给 TaskSpider 的其他参数。

        Raises:
            ValueError: file_dedup 不是支持的取值。
        """
        super().__init__(
            redis_key=redis_key,
            task_table=task_table,
            task_table_type=task_table_type,
            task_keys=task_keys,
            task_state=task_state,
            min_task_count=min_task_count,
            check_task_interval=check_task_interval,
            task_limit=task_limit,
            related_redis_key=related_redis_key,
            related_batch_record=related_batch_record,
            task_condition=task_condition,
            task_order_by=task_order_by,
            thread_count=thread_count,
            begin_callback=begin_callback,
            end_callback=end_callback,
            delete_keys=delete_keys,
            keep_alive=keep_alive,
            batch_interval=batch_interval,
            use_mysql=use_mysql,
            **kwargs,
        )

        self._save_dir = (
            save_dir if save_dir is not None else _scope.current().FILE_SAVE_DIR
        )

        if file_dedup == "redis":
            dedup_table = _scope.current().TAB_FILE_DEDUP.format(
                redis_key=self._redis_key
            )
            self._file_dedup = RedisFileDedup(dedup_table, file_dedup_expire)
        elif file_dedup == "mysql":
            if file_dedup_expire is not None:
                log.warning("file_dedup_expire仅在file_dedup='redis'时生效")
            redis_namespace = re.sub(r"[^0-9a-zA-Z_]+", "_", self._redis_key).strip("_")
            dedup_table = (
                f"file_dedup_{redis_namespace}"
                if redis_namespace
                else "file_dedup_default"
            )
            self._file_dedup = MysqlFileDedup(table=dedup_table)
        elif isinstance(file_dedup, FileDedup):
            self._file_dedup = file_dedup
        elif file_dedup is not None:
            raise ValueError(
                f"file_dedup参数无效: {file_dedup!r}, "
                f"支持: None, 'redis', 'mysql', 或 FileDedup 实例"
            )
        else:
            self._file_dedup = None

        # 接口模式槽位的 url 是接口地址，用它做去重键会误命中，
        # 据此判断用户是否已提供了可用的去重键来源
        self._dedup_key_overridden = type(self).dedup_key is not FileSpider.dedup_key

        self._lua_record_and_check_sha = self._redisdb._redis.script_load(
            self._LUA_RECORD_AND_CHECK
        )

    # ===================== 用户需实现/可重写的方法 =====================

    def start_requests(self, task: PerfectDict) -> Iterable[_TaskOutput]:
        """产出该任务的所有文件请求，用户必须实现。

        此方法 yield 的每个 Request 都占一个"文件槽位"，按 yield 顺序分配 index，
        槽位总数即 stats.total，result 列表与之一一对应。两种槽位形态:

        直链模式 - yield self.download_request(task, url, ...)
            url 就是文件直链，框架直接下载。

        接口模式 - yield feapder.Request(接口地址, callback=self.你的方法, ...)
            用于直链需先调接口签发、且有效期很短的场景。框架下载接口响应后交给
            你的 callback，你在其中 yield 恰好一个 self.download_request(...) 即可，
            框架会在同一线程内紧邻执行下载。

        允许在同一方法内混合 yield Item / update_task_batch 等非请求产物，
        它们不占槽位。

        约束:
        - 一个任务的全部槽位必须直接从此方法 yield，进度统计需在派发前获得 total
        - 此方法中不能 yield 与文件无关的普通 Request，它会被当成一个文件槽位

        Args:
            task: 任务对象，包含 task_keys 指定的字段。

        Returns:
            文件槽位请求，以及不占槽位的 Item、无参回调等产出。

        Raises:
            NotImplementedError: 子类未实现本方法。
        """
        raise NotImplementedError("必须实现 start_requests 方法")

    def download_request(
        self,
        task: PerfectDict,
        url: str,
        dedup_key: str | None = None,
        **kwargs: Any,
    ) -> Request:
        """构造下载请求的辅助方法。

        直链模式下从 start_requests 直接 yield；接口模式下在槽位回调中 yield，
        且必须恰好 yield 一个。

        文件保存路径/存储标识统一由 file_path(request) 决定，
        如需自定义命名规则或上传到云存储，请重写 file_path。

        Args:
            task: 任务对象（必须传入，框架据此追踪进度）。
            url: 文件直链。
            dedup_key: 显式去重键，优先级最高。
                URL 带时效签名（OSS/S3/COS 等）时，传入稳定标识可避免去重失效。
                不传则走 dedup_key(request) 钩子，其默认实现返回 request.url。
                接口模式下去重键须声明在槽位请求上，此处不可再传。
            **kwargs: 透传到 Request 的其他参数（headers/method/data/proxies/
                render/timeout/validate/download_midware 等）。

        Returns:
            标记为下载请求的 Request 对象。
        """
        if "callback" in kwargs and kwargs["callback"] is not self.save_file:
            log.warning(
                "download_request 的 callback 将被强制设为 save_file，"
                "用户传入的回调被忽略"
            )
        kwargs["callback"] = self.save_file
        kwargs["stream"] = True
        request = Request(
            url,
            task=task,
            is_file_download=True,
            **kwargs,
        )
        if dedup_key is not None:
            request.dedup_key = dedup_key
        return request

    def dedup_key(self, request: Request) -> str:
        """返回用于跨任务/任务内去重的稳定键，用户可重写。

        默认返回 request.url。

        典型场景：URL 带时效签名（如阿里云 OSS、AWS S3、腾讯云 COS）时，
        签名/时间戳每次都不同，会导致去重失效与缓存膨胀。重写本方法剥离签名相关
        query 参数即可恢复去重命中率，可配合 feapder.utils.tools.normalize_url 使用。

        优先级（由 _resolve_dedup_key 决定）：
            request.dedup_key（显式参数） > self.dedup_key(request)（本钩子）

        本钩子抛异常或返回空值时框架直接抛出，不会回落 request.url：回落会让上述剥离
        签名的规则静默失效，退化成按加签 URL 去重，缓存永不命中且条目无限膨胀。

        注意默认返回值只对直链模式有意义。接口模式下 request.url 是接口地址、各文件
        往往完全相同，框架不会用它兜底：未提供去重键时该槽位不参与任何去重，启用
        file_dedup 时则直接抛异常。

        Args:
            request: 当前槽位请求；可访问 request.url / request.task /
                request.index 等。

        Returns:
            去重键。
        """
        return request.url

    def file_path(self, request: Request) -> str:
        """返回文件最终存储位置/标识，用户可重写。

        本地场景: 返回本地文件路径
        云存储场景: 返回存储标识/key

        该返回值是文件下载链路上的"权威路径"，会被同步用于：
        - 写入 result 列表（on_task_all_done 收到的 result 元素）
        - 写入 file_dedup 缓存（跨任务去重命中时直接复用）
        - 写回 request.file_path，供 process_file/on_file_downloaded 使用

        该钩子在派发期调用，此时接口模式还没有请求下载接口，因此路径只能由任务表字段
        和 start_requests 中挂在请求上的业务字段推导，拿不到接口响应里的文件名。
        接口模式下 request.url 是接口地址，默认实现解析出的文件名没有意义，
        需重写本钩子。

        Args:
            request: 当前槽位请求；可访问 request.task / request.url /
                request.index / request.task_id，以及用户在请求上挂的任何业务字段。
                注意: 该钩子调用时 request.file_path 还不存在（它就是本钩子的
                返回值）。

        Returns:
            文件路径或存储标识。
        """
        url = request.url
        parsed = urlparse(url)
        raw_name = os.path.basename(unquote(parsed.path)) or "unknown"
        _, ext = os.path.splitext(raw_name)
        name_hash = hashlib.md5(raw_name.encode()).hexdigest()
        filename = f"{request.index}_{name_hash}{ext}"
        return os.path.join(self._save_dir, str(request.task.id), filename)

    def file_chunks(
        self, response: Response, chunk_size: int = 1024 * 1024
    ) -> Iterator[bytes]:
        """返回文件内容的字节流迭代器，用户可重写以插入自定义校验。

        整个流读完仍为零字节时抛异常触发重试：文件下载场景下的空响应几乎总是异常
        （鉴权失败返回空体、直链已过期、上游截断），静默落地空文件会污染存储。
        需要接受零字节文件时重写本方法去掉该校验。

        分块大小不做配置项，需要调整时重写本方法即可。

        Args:
            response: 下载响应。
            chunk_size: 分块大小，默认 1MB。

        Yields:
            非空的文件内容分块。

        Raises:
            Exception: 整个响应读完仍为零字节。
        """
        has_content = False
        for chunk in response.iter_content(chunk_size=chunk_size):
            if chunk:
                has_content = True
                yield chunk
        if not has_content:
            raise Exception(f"文件内容为空 url={response.url}")

    def process_file(self, request: Request, response: Response) -> bool | None:
        """将下载内容落地到 request.file_path 指定位置，用户按需重写。

        默认实现: 流式保存到本地磁盘
        云存储场景: 重写此方法流式上传到 COS/OSS/S3 等

        消费 self.file_chunks(response) 即可获得全程流式的字节流，
        默认实现使用同目录临时文件，响应由框架负责关闭。

        注意:
        - 此方法在下载失败重试时可能被多次调用，实现需保证幂等性
        - 不返回路径，路径以 file_path() 的返回值为准（即 request.file_path）
        - 抛异常会触发框架重试

        Args:
            request: 当前下载请求；可访问 request.url / request.file_path /
                request.task / request.task_id / request.index 等。
            response: 下载响应。

        Returns:
            True 或 None 表示处理成功；False 表示显式失败（计入 fail，不再重试）。
        """
        target = Path(request.file_path)
        target.parent.mkdir(exist_ok=True, parents=True)
        run_id = getattr(request, "run_id", None)
        prefix = f".slot-{getattr(request, 'index', 0)}-"
        with tempfile.NamedTemporaryFile(
            dir=target.parent, prefix=prefix, delete=False
        ) as staged:
            try:
                for chunk in self.file_chunks(response):
                    staged.write(chunk)
                headers = getattr(response, "headers", {})
                size = headers.get("Content-Length")
                if (
                    size
                    and not headers.get("Content-Encoding")
                    and staged.tell() != int(size)
                ):
                    raise OSError("文件长度与响应声明不符")
                staged.flush()
                os.fsync(staged.fileno())
                staged.close()
                if not run_id:
                    os.replace(staged.name, target)
                elif hasattr(self, "_redisdb"):
                    self._publish_file(request, staged.name, target)
            finally:
                with suppress(FileNotFoundError):
                    os.unlink(staged.name)
        return None

    def _publish_file(self, request: Request, staged: str, target: Path) -> None:
        progress = _scope.current().TAB_FILE_PROGRESS.format(
            redis_key=self._redis_key, task_id=request.task_id
        )
        client = self._redisdb.get_redis_obj()
        with client.lock(
            progress + ":publish", timeout=60, blocking_timeout=15
        ) as lock:
            if isinstance(client, RedisCluster):
                # 旧 key 可能不在同一槽，保留原有检查方式。
                if not lock.owned():
                    raise RuntimeError("文件发布锁已过期")
                run_id = client.hget(progress, "run_id")
            else:
                # 同一时刻检查发布令牌与派发轮次，锁失效时禁止替换。
                script = """
                if redis.call('get', KEYS[1]) ~= ARGV[1] then return -1 end
                return redis.call('hget', KEYS[2], 'run_id')
                """
                run_id = client.eval(script, 2, lock.name, progress, lock.local.token)
                if run_id == -1:
                    raise RuntimeError("文件发布锁已过期")
            if run_id == request.run_id:
                os.replace(staged, target)

    def validate(self, request: Request, response: Response | None) -> bool | None:
        """默认校验响应，用户可重写。

        404 直接判失败不重试，其余 4xx/5xx 仍抛异常触发重试。

        本钩子是所有请求的兜底校验。接口模式下接口响应与文件响应性质不同（JSON 业务
        错误码 vs 二进制流），不必在此做分支判断，在各自的请求上传 validate=你的方法
        即可让两套校验逻辑分离。

        注意判空必须用 is not None：requests.Response.__bool__ 返回的是 self.ok，
        4xx/5xx 响应本身为假值，写成 if response 会让整段校验失效。

        Args:
            request: 当前请求。
            response: 响应，未获取到响应时为 None。

        Returns:
            404 时返回 False（丢弃请求），否则返回 None。

        Raises:
            Exception: 状态码为 404 以外的 4xx/5xx，触发重试。
        """
        if response is None:
            return None

        if response.status_code == 404:
            log.warning("资源404，丢弃当前请求 url=%s", request.url)
            return False

        if response.status_code >= 400:
            raise Exception(f"文件下载HTTP {response.status_code} url={request.url}")
        return None

    def on_file_downloaded(self, request: Request) -> None:
        """单个文件下载成功的回调，用户可重写。

        Args:
            request: 当前下载请求；可访问 request.url / request.file_path /
                request.task / request.task_id / request.index 等。
        """

    def on_file_failed(self, request: Request, error: Exception) -> None:
        """单个文件失败的回调，用户可重写。

        Args:
            request: 失败的请求。接口模式下若失败发生在接口阶段（重试耗尽或
                validate 返回 False），这里是槽位请求，其 url 为接口地址；
                失败发生在下载阶段则是下载请求，url 为直链。
            error: 异常对象。
        """

    def on_task_all_done(
        self, task: PerfectDict, result: list[str | None], stats: FileTaskStats
    ) -> Iterable[_TaskOutput] | None:
        """任务所有文件处理完毕的回调。

        用户应在此方法中 yield Item 写入结果表、yield self.update_task_batch()
        更新任务状态。

        Args:
            task: 任务对象，包含 task_keys 指定的字段。
            result: 每个文件的处理结果，顺序与 start_requests 中 yield 的下载请求
                一致。成功为 file_path() 的返回值，失败为 None。
                任务内重复URL的结果继承首次出现的结果。
            stats: 任务计数器。

                - stats.success: 成功数（含跨任务去重缓存命中）
                - stats.fail:    失败数（重试耗尽 + process_file 显式返回 False）
                - stats.skipped: 跳过数（无效 URL、file_path 异常等）
                - stats.dup:     任务内重复 URL 数（不含首次出现）
                - stats.total:   总数
                - 不变式: total == success + fail + skipped + dup
                - 支持元组解包: success, fail, skipped, dup, total = stats

        Returns:
            需要入库的 Item、无参回调等产出，可为 None。
        """

    # ===================== 框架内部方法 =====================

    def _resolve_dedup_key(self, request: Request) -> str:
        """解析下载请求的去重键并回写到 request.dedup_key，避免重复计算。

        优先级：request.dedup_key（显式参数） > self.dedup_key(request)
        （钩子，默认返回 request.url）

        钩子异常直接向上抛、返回空值抛 ValueError，均不回落 request.url：
        - 直链模式下回落会让钩子里的 normalize_url 之类规则静默失效，退化成按加签 URL
          去重，表现为缓存永不命中且条目无限膨胀，属难以察觉的慢性故障
        - 接口模式下 url 是接口地址、各文件往往相同，回落会把不同文件误折叠为同一个

        去重键错误会影响文件之间的折叠关系，因此失败范围是终止整个任务的派发，
        与只影响单个文件的 file_path 钩子异常（跳过该文件）有意不同。

        Args:
            request: 当前槽位请求。

        Returns:
            去重键。

        Raises:
            ValueError: dedup_key 钩子返回空值。
        """
        existing = getattr(request, "dedup_key", None)
        if existing:
            return existing
        key = self.dedup_key(request)
        if not key:
            raise ValueError(f"dedup_key钩子未返回有效去重键 url={request.url}")
        request.dedup_key = key
        return key

    # Lua 脚本: 原子操作 - 轮次校验 + 幂等写入结果 + 递增计数 + 设置TTL + 检查完成
    # KEYS[1]=progress_key  KEYS[2]=result_key
    # ARGV[1]=field("success"/"fail")  ARGV[2]=file_index  ARGV[3]=result_value
    # ARGV[4]=run_id
    # 返回值: {status, total, success, fail, skipped, dup}
    #   status: -1=key不存在或run_id不匹配(过期回调), 0=未完成, 1=首次完成
    _LUA_RECORD_AND_CHECK = """
if redis.call('exists', KEYS[1]) == 0 then
    return {-1, 0, 0, 0, 0, 0}
end
if redis.call('hget', KEYS[1], 'run_id') ~= ARGV[4] then
    return {-1, 0, 0, 0, 0, 0}
end
local is_new = redis.call('hsetnx', KEYS[2], ARGV[2], ARGV[3])
if is_new == 1 then
    redis.call('hincrby', KEYS[1], ARGV[1], 1)
end
redis.call('expire', KEYS[2], 86400)
redis.call('expire', KEYS[1], 86400)
local total = tonumber(redis.call('hget', KEYS[1], 'total')) or 0
local success = tonumber(redis.call('hget', KEYS[1], 'success')) or 0
local fail = tonumber(redis.call('hget', KEYS[1], 'fail')) or 0
local skipped = tonumber(redis.call('hget', KEYS[1], 'skipped')) or 0
local dup = tonumber(redis.call('hget', KEYS[1], 'dup')) or 0
if success + fail + skipped + dup >= total and total > 0 then
    local done = redis.call('hsetnx', KEYS[1], 'done', ARGV[2])
    if done == 1 then
        return {1, total, success, fail, skipped, dup}
    end
end
return {0, total, success, fail, skipped, dup}
"""

    def record_and_check_done(
        self,
        progress_key: str,
        result_key: str,
        field: str,
        file_index: str,
        result_value: str,
        run_id: str,
    ) -> tuple[int, int, int, int, int, int]:
        """原子执行轮次校验、幂等写入结果、递增计数与完成检查。

        run_id 不匹配时视为过期回调直接丢弃，防止跨轮次数据污染。
        同一 file_index 仅首次写入时递增计数器。

        Args:
            progress_key: 任务进度 Hash 的 key。
            result_key: 任务结果 Hash 的 key。
            field: 要递增的计数字段，"success" 或 "fail"。
            file_index: 文件槽位序号。
            result_value: 写入结果 Hash 的值，成功为文件路径，失败为空串。
            run_id: 派发轮次标识。

        Returns:
            (status, total, success, fail, skipped, dup)。status 为 -1 表示 key
            不存在或 run_id 不匹配（过期回调），0 表示未完成，1 表示首次完成。
        """
        client = self._redisdb._redis
        try:
            result = client.evalsha(
                self._lua_record_and_check_sha,
                2,
                progress_key,
                result_key,
                field,
                file_index,
                result_value,
                run_id,
            )
        except NoScriptError:
            self._lua_record_and_check_sha = client.script_load(
                self._LUA_RECORD_AND_CHECK
            )
            result = client.evalsha(
                self._lua_record_and_check_sha,
                2,
                progress_key,
                result_key,
                field,
                file_index,
                result_value,
                run_id,
            )
        return result[0], result[1], result[2], result[3], result[4], result[5]

    def distribute_task(self, tasks: Iterable[tuple | dict]) -> None:
        """派发任务，重写父类分发逻辑。

        - 调用用户 start_requests 拿到全部产出
        - 每个 Request 视为一个文件槽位，按序补齐 task_id/index/file_path/run_id
        - 任务内去重键去重 + 跨任务 file_dedup 缓存命中处理
        - 写入 Redis 进度状态后再下发请求
        - 非请求产出（Item/callable）按父类规则原样转交

        Args:
            tasks: 从任务表取出的任务，元组（按 task_keys 顺序）或字典。

        Raises:
            ValueError: 监控派发时一整批都因输入或配置错误而无法派发。
        """
        dispatched = False
        last_error = None
        try:
            for index, row in enumerate(tasks):
                task = self._wrap_task(row)
                try:
                    self._dispatch_file_task(row, task)
                    dispatched = True
                except (
                    ValueError,
                    TypeError,
                    KeyError,
                    AttributeError,
                    RuntimeError,
                ) as error:
                    if current_delivery() is None:
                        raise
                    if isinstance(tasks, _RedisSeeds):
                        del tasks.pending[index]
                    if not isinstance(last_error, RuntimeError):
                        last_error = error
                    log.exception("文件任务 %s 无法派发，保留原任务", task.get("id"))
        finally:
            self._request_buffer.flush()
            self._item_buffer.flush()
        if dispatched or last_error is None:
            return
        if isinstance(last_error, RuntimeError):
            # 运行时故障可能是暂时的，交回监控循环按检查间隔重试。
            raise last_error
        raise _InvalidTaskBatchError(
            "本批文件任务均无法派发，请检查输入和配置"
        ) from last_error

    def _dispatch_file_task(self, row: tuple | dict, task: PerfectDict) -> None:
        if self._is_more_parsers:
            parser = self._match_parser(row)
            if parser is None:
                raise ValueError("未匹配到文件任务的解析器")
            self._dispatch_one_task(parser, task)
            return
        for parser in self._parsers:
            self._dispatch_one_task(parser, task)

    def _wrap_task(self, task: tuple | dict) -> PerfectDict:
        """将 tuple/dict 任务统一包装为 PerfectDict。"""
        if isinstance(task, dict):
            return PerfectDict(_dict=task)
        return PerfectDict(
            _dict=dict(zip(self._task_key_names(), task)),
            _values=list(task),
        )

    def _match_parser(self, task: tuple | dict) -> TaskParser | None:
        """多模板模式下根据 task 中的 parser_name 匹配对应的 parser。"""
        for parser in self._parsers:
            if parser.name in task or (
                isinstance(task, dict) and task.get("parser_name") == parser.name
            ):
                return parser
        return None

    def _dispatch_one_task(self, parser: TaskParser, task: PerfectDict) -> None:
        """处理单个任务：物化 start_requests 产出 → 富化槽位请求 → 写 Redis → 下发。

        Raises:
            TypeError: start_requests 返回值不可迭代。
            ValueError: 去重键解析失败，或启用 file_dedup 时接口模式槽位未提供去重键。
        """
        slot_requests, non_slot_items = self._collect_start_requests(parser, task)
        if not slot_requests:
            log.warning("任务%s start_requests未产出任何文件请求", task.id)
            self._fire_empty_task_done(task, non_slot_items)
            return

        plan = _SlotPlan(run_id=os.urandom(8).hex(), total=len(slot_requests))
        for index, request in enumerate(slot_requests):
            self._plan_slot(parser, task, plan, index, request)

        self._write_initial_state(task.id, plan)
        if plan.dup_count > 0:
            log.info("任务%s 任务内去重%s个", task.id, plan.dup_count)
        if plan.cached_count > 0:
            log.info(
                "任务%s 去重缓存命中%s/%s个文件", task.id, plan.cached_count, plan.total
            )

        # 先派发用户在 start_requests 中产出的非请求项（如 Item / update_task_batch /
        # lambda）
        for non_slot in non_slot_items:
            self._dispatch_non_download(non_slot)

        # 全部命中缓存/跳过/去重，直接触发 on_task_all_done
        if plan.cached_count + plan.skipped_count + plan.dup_count >= plan.total:
            self._finish_without_download(task, plan)
            return

        for request in plan.pending_requests:
            self._request_buffer.put_request(request)

    @staticmethod
    def _collect_start_requests(
        parser: TaskParser, task: PerfectDict
    ) -> tuple[list[Request], list[_TaskOutput]]:
        """调用 start_requests，把产出拆分为文件请求与其他产出。

        Returns:
            (文件请求, 其他产出)。调用与迭代时的异常都交给派发方处理。

        Raises:
            TypeError: start_requests 返回值不可迭代。
        """
        produced = parser.start_requests(task)
        if produced is not None and not isinstance(produced, Iterable):
            raise TypeError(f"{parser.name}.start_requests 返回值必须可迭代")

        slot_requests = []
        non_slot_items = []
        for produced_item in produced or []:
            if isinstance(produced_item, Request):
                slot_requests.append(produced_item)
            else:
                non_slot_items.append(produced_item)
        return slot_requests, non_slot_items

    def _plan_slot(
        self,
        parser: TaskParser,
        task: PerfectDict,
        plan: _SlotPlan,
        index: int,
        request: Request,
    ) -> None:
        """规划单个文件槽位：跳过无效 URL、去重、命中缓存，或准备下载请求。"""
        url = request.url
        if not url or not isinstance(url, str) or not url.strip():
            plan.result_mapping[str(index)] = ""
            plan.skipped_count += 1
            log.warning("任务%s 跳过无效URL index=%s", task.id, index)
            return

        url = url.strip()
        request.url = url
        # 提前注入文件维度上下文，供 file_path / dedup_key 钩子及缓存命中回调使用
        request.task = task
        request.task_id = task.id
        request.index = index
        request.run_id = plan.run_id
        request.filter_repeat = False

        is_download = getattr(request, "is_file_download", False)
        dedup_key = self._slot_dedup_key(request, is_download=is_download)
        if dedup_key is not None:
            if dedup_key in plan.seen_keys:
                plan.dup_to_source[index] = plan.seen_keys[dedup_key]
                plan.dup_count += 1
                log.debug(
                    "任务%s 任务内去重 index=%s -> %s key=%s",
                    task.id,
                    index,
                    plan.seen_keys[dedup_key],
                    dedup_key,
                )
                return
            plan.seen_keys[dedup_key] = index

        if (
            self._file_dedup
            and dedup_key is not None
            and self._hit_file_dedup_cache(request, plan, index, dedup_key)
        ):
            return

        try:
            request.file_path = self.file_path(request)
        except Exception as e:
            plan.result_mapping[str(index)] = ""
            plan.skipped_count += 1
            log.error("任务%s file_path异常 url=%s error=%s", task.id, url, e)
            return

        if is_download:
            # Request.callback 的 Protocol 要求接受任意参数，绑定方法无法满足
            request.callback = cast(Any, self.save_file)
        else:
            # 接口模式：把用户回调收进 slot_callback，由框架分派器接管，
            # 以便在回调产出下载请求后立刻在同一线程完成下载
            request.slot_callback = request.callback_name or "parse"
            request.callback = cast(Any, self._on_slot_response)
        request.parser_name = request.parser_name or parser.name
        plan.pending_requests.append(request)

    def _slot_dedup_key(self, request: Request, *, is_download: bool) -> str | None:
        """返回槽位的去重键，不参与去重时返回 None。

        直链模式下 url 就是文件身份，可作为默认去重键；接口模式下 url 是接口地址，
        各文件往往完全相同，必须由用户提供去重键，否则该槽位不参与任何去重。

        Raises:
            ValueError: 启用 file_dedup 时接口模式槽位未提供去重键。
        """
        if (
            is_download
            or getattr(request, "dedup_key", None)
            or self._dedup_key_overridden
        ):
            return self._resolve_dedup_key(request)
        if self._file_dedup:
            raise ValueError(
                f"任务{request.task_id} 接口模式槽位未提供去重键 index={request.index} "
                f"url={request.url}。"
                f"接口地址在各文件间往往相同，用它作去重键会造成大面积误命中，"
                f"请在 Request 中传 dedup_key 或重写 dedup_key 钩子"
            )
        # 显式置空，保证派发出去的槽位请求上 dedup_key 属性一定存在
        request.dedup_key = None
        return None

    def _hit_file_dedup_cache(
        self, request: Request, plan: _SlotPlan, index: int, dedup_key: str
    ) -> bool:
        """查询跨任务去重缓存，命中时记录结果并触发 on_file_downloaded。

        Returns:
            是否命中缓存；查询异常视为未命中。
        """
        file_dedup = self._file_dedup
        if file_dedup is None:
            return False
        try:
            cached_result = file_dedup.get(dedup_key)
        except Exception as e:
            log.error(
                "任务%s 去重缓存查询异常 key=%s error=%s", request.task_id, dedup_key, e
            )
            return False
        if cached_result is None:
            return False

        plan.result_mapping[str(index)] = cached_result
        plan.cached_count += 1
        request.file_path = cached_result
        log.debug("任务%s 文件去重命中 key=%s", request.task_id, dedup_key)
        try:
            self.on_file_downloaded(request)
        except Exception as e:
            log.error(
                "任务%s on_file_downloaded回调异常 url=%s error=%s",
                request.task_id,
                request.url,
                e,
            )
        return True

    def _write_initial_state(self, task_id: object, plan: _SlotPlan) -> None:
        """清理旧 key，并通过 pipeline 原子写入任务的初始进度、结果与去重映射。"""
        progress_key = _scope.current().TAB_FILE_PROGRESS.format(
            redis_key=self._redis_key, task_id=task_id
        )
        result_key = _scope.current().TAB_FILE_RESULT.format(
            redis_key=self._redis_key, task_id=task_id
        )
        dup_key = _scope.current().TAB_FILE_DUP.format(
            redis_key=self._redis_key, task_id=task_id
        )

        client = self._redisdb._redis
        pipe = client.pipeline()
        pipe.delete(progress_key)
        pipe.delete(result_key)
        pipe.delete(dup_key)
        progress_fields: dict[FieldT, str | int] = {
            "total": plan.total,
            "success": plan.cached_count,
            "fail": 0,
            "skipped": plan.skipped_count,
            "dup": plan.dup_count,
            "run_id": plan.run_id,
        }
        pipe.hset(progress_key, mapping=progress_fields)
        pipe.expire(progress_key, 86400)
        if plan.result_mapping:
            pipe.hset(result_key, mapping={**plan.result_mapping})
        pipe.expire(result_key, 86400)
        if plan.dup_to_source:
            pipe.hset(
                dup_key, mapping={str(k): str(v) for k, v in plan.dup_to_source.items()}
            )
            pipe.expire(dup_key, 86400)
        with client.lock(progress_key + ":publish", timeout=60, blocking_timeout=15):
            pipe.execute()

    def _finish_without_download(self, task: PerfectDict, plan: _SlotPlan) -> None:
        """所有槽位都已命中缓存、跳过或去重时，投递可重试的收尾请求。"""
        if isinstance(self._request_buffer, RequestBuffer):
            self._request_buffer.put_request(
                Request(
                    auto_request=False,
                    filter_repeat=False,
                    parser_name=self.name,
                    callback="_finalize_files",
                    task=task,
                    task_id=task.id,
                    run_id=plan.run_id,
                )
            )
            return
        for item in self._fire_task_all_done(
            task,
            task.id,
            plan.total,
            plan.cached_count,
            0,
            plan.skipped_count,
            plan.dup_count,
            plan.run_id,
        ):
            self._dispatch_non_download(item)

    @contextmanager
    def _finalization_scope(
        self, progress: str, run_id: str
    ) -> Generator[bool, None, None]:
        client = self._redisdb._redis
        with client.lock(progress + ":publish", timeout=60, blocking_timeout=15):
            yield client.hget(progress, "run_id") == run_id

    def _finalize_files(
        self, request: Request, response: Response | None
    ) -> Iterator[_TaskOutput]:
        progress = _scope.current().TAB_FILE_PROGRESS.format(
            redis_key=self._redis_key, task_id=request.task_id
        )
        owner = current_delivery()
        if owner:
            owner.commit_scope = partial(
                self._finalization_scope, progress, request.run_id
            )
        fields = self._redisdb._redis.hgetall(progress)
        if fields.get("run_id") != request.run_id:
            return
        counts = [
            int(fields[key]) for key in ("total", "success", "fail", "skipped", "dup")
        ]
        if counts[0] != sum(counts[1:]):
            raise RuntimeError("任务尚有未完成槽位")
        yield from self._fire_task_all_done(
            request.task,
            request.task_id,
            counts[0],
            counts[1],
            counts[2],
            counts[3],
            counts[4],
            request.run_id,
        )

    def _finish_slot(
        self, request: Request, counts: tuple[int, int, int, int, int, int]
    ) -> Iterator[_TaskOutput]:
        status, total, success, fail, skipped, dup = counts
        if current_delivery():
            if status == 0 and success + fail + skipped + dup < total:
                return
            # 记录最后一个槽位与提交收尾请求之间崩溃，原槽位重放仍可继续。
            progress = _scope.current().TAB_FILE_PROGRESS.format(
                redis_key=self._redis_key, task_id=request.task_id
            )
            if status == 1 or self._redisdb._redis.hget(progress, "done") == str(
                request.index
            ):
                yield Request(
                    auto_request=False,
                    filter_repeat=False,
                    parser_name=self.name,
                    callback="_finalize_files",
                    task=request.task,
                    task_id=request.task_id,
                    run_id=request.run_id,
                )
        elif status == 1:
            yield from self._fire_task_all_done(
                request.task,
                request.task_id,
                total,
                success,
                fail,
                skipped,
                dup,
                request.run_id,
            )

    def _fire_empty_task_done(
        self, task: PerfectDict, non_slot_items: list[_TaskOutput]
    ) -> None:
        """start_requests 未产出任何文件请求时，仍尝试触发用户的收尾逻辑。"""
        for non_slot in non_slot_items:
            self._dispatch_non_download(non_slot)

        if isinstance(self._request_buffer, RequestBuffer):
            plan = _SlotPlan(run_id=os.urandom(8).hex(), total=0)
            self._write_initial_state(task.id, plan)
            self._finish_without_download(task, plan)
            return
        for item in self.on_task_all_done(task, [], FileTaskStats()) or []:
            self._dispatch_non_download(item)

    def _dispatch_non_download(self, produced: object) -> None:
        """将非下载产出按其类型推入对应的 buffer，规则与父类 distribute_task 一致。

        Raises:
            TypeError: 产出既不是 Request、Item，也不可调用。
        """
        if isinstance(produced, Request):
            self._request_buffer.put_request(produced)
        elif isinstance(produced, Item) or callable(produced):
            self._item_buffer.put_item(produced)
            if (
                self._item_buffer.get_items_count()
                >= _scope.current().ITEM_MAX_CACHED_COUNT
            ):
                self._item_buffer.flush()
        else:
            raise TypeError(
                "start_requests yield result type error, expect Request、Item、"
                f"callback func, got: {type(produced)}"
            )

    def _on_slot_response(
        self, request: Request, response: Response
    ) -> Iterator[_TaskOutput]:
        """框架内部回调，接口模式槽位的响应分派器。用户不应重写此方法。

        调用用户在槽位请求上声明的 callback，取出其唯一的下载请求，在当前线程内
        紧邻执行下载，使加签直链从签发到使用的间隔最小。下载链路上的任何异常都
        向上抛给 ParserControl，由槽位请求整体重试，即回到"重新调下载接口"的起点，
        已过期的旧直链不会被重复使用。

        Args:
            request: 接口模式槽位请求。
            response: 下载接口的响应。

        Yields:
            任务收尾时 on_task_all_done 的产出与 Redis 清理回调。

        Raises:
            TypeError: 槽位回调产出了 download_request 以外的对象。
            ValueError: 启用 file_dedup 时 download_request 又传了 dedup_key。
            Exception: 槽位回调返回值不可迭代或产出的下载请求不是恰好 1 个。
        """
        task_id = request.task_id
        slot_callback = tools.get_method(self, request.slot_callback)
        produced = slot_callback(request, response)

        if produced and not isinstance(produced, Iterable):
            raise Exception(f"{request.slot_callback} 返回值必须可迭代")

        download_requests = []
        for produced_item in produced or []:
            if not isinstance(produced_item, Request) or not getattr(
                produced_item, "is_file_download", False
            ):
                raise TypeError(
                    f"任务{task_id} {request.slot_callback} 只支持 yield "
                    f"self.download_request(task, url)，实际类型={type(produced_item)}"
                )
            download_requests.append(produced_item)

        if len(download_requests) != 1:
            raise Exception(
                f"任务{task_id} {request.slot_callback} "
                "需 yield 恰好1个 download_request，"
                f"实际{len(download_requests)}个 "
                f"index={request.index} url={request.url}"
            )

        download_request = download_requests[0]
        if self._file_dedup and getattr(download_request, "dedup_key", None):
            raise ValueError(
                f"任务{task_id} 接口模式下 download_request 不可再传 dedup_key "
                f"index={request.index}。"
                f"去重键在派发期就要用于查缓存，须声明在 start_requests 的槽位请求上，"
                f"否则缓存的写入键与查询键不一致，永远无法命中"
            )

        # 槽位与下载请求共用同一份文件维度上下文，进度计数才能落到同一个 index 上
        for attr in ("task", "task_id", "index", "run_id", "file_path", "dedup_key"):
            setattr(download_request, attr, getattr(request, attr))

        # 回调只产出唯一下载请求，下载结果可直接交回 ParserControl
        yield from self._download_sync(download_request)

    def _download_sync(self, request: Request) -> Iterator[_TaskOutput]:
        """在当前线程执行下载请求并交给 save_file 处理。

        复用 ParserControl 的 fetch / validate_response，使 download_midware 与
        per-request validate 在接口模式下与直链模式行为一致。

        下载响应是本方法的局部变量，外层 ParserControl 的 finally 只看得到接口响应，
        必须在此自行释放，否则 validate 抛异常时会持续泄漏连接池与浏览器实例。

        Args:
            request: 下载请求。

        Yields:
            任务收尾时 on_task_all_done 的产出与 Redis 清理回调。

        Raises:
            Exception: 未获取到响应（连接超时）。
        """
        # 与 ParserControl 一致：中间件即使返回新请求，后续链路仍用原下载请求，
        # 避免替换后丢失 task_id/index/run_id/file_path/dedup_key 与请求级 validate
        _, response = fetch(request, self)

        if response is None:
            raise Exception(f"连接超时 url={request.url}")

        try:
            if tools.is_false_like(validate_response(request, self, response)):
                log.warning(
                    "任务%s 文件校验未通过，丢弃当前请求 url=%s",
                    request.task_id,
                    request.url,
                )
                error = Exception(f"validate返回False, 丢弃文件下载 url={request.url}")
                yield from self._record_file_failure(request, error, "文件校验失败")
                return

            yield from self.save_file(request, response)
        finally:
            # 浏览器归还与连接关闭分别保护，任一清理异常都不能阻止另一项或覆盖真实错误
            try:
                browser = getattr(response, "browser", None)
                downloader = request.render_downloader
                if browser is not None and downloader is not None:
                    # 渲染下载才需要 WebDriver，顶层导入会把 playwright 带进精简安装
                    from feapder.utils.webdriver.webdirver import WebDriver

                    downloader.put_back(cast(WebDriver, browser))
            except Exception as e:
                log.debug("归还下载浏览器异常 url=%s error=%s", request.url, e)
            try:
                response.close()
            except Exception as e:
                log.debug("关闭下载响应异常 url=%s error=%s", request.url, e)

    def save_file(self, request: Request, response: Response) -> Iterator[_TaskOutput]:
        """框架内部回调，处理文件保存和进度追踪。用户不应重写此方法。

        process_file 返回值语义：
        - True / None: 成功，写入 result_key（值为 file_path）和 file_dedup 缓存
        - False: 显式失败，计入 fail，调 on_file_failed，不再重试
        - 抛异常: 触发框架重试

        Args:
            request: 下载请求。
            response: 下载响应。

        Yields:
            任务收尾时 on_task_all_done 的产出与 Redis 清理回调。
        """
        task_id = request.task_id
        file_index = request.index
        url = request.url
        file_path = request.file_path
        run_id = getattr(request, "run_id", "")

        progress_key = _scope.current().TAB_FILE_PROGRESS.format(
            redis_key=self._redis_key, task_id=task_id
        )
        result_key = _scope.current().TAB_FILE_RESULT.format(
            redis_key=self._redis_key, task_id=task_id
        )

        try:
            ok = self.process_file(request, response)
        except Exception as e:
            log.error("任务%s process_file异常 url=%s error=%s", task_id, url, e)
            raise

        if ok is False:
            yield from self._record_file_failure(
                request, Exception("process_file返回False"), "文件处理显式失败"
            )
            return

        status, total, success, fail, skipped, dup = self.record_and_check_done(
            progress_key,
            result_key,
            "success",
            str(file_index),
            file_path,
            run_id,
        )

        if status == -1:
            log.debug("任务%s 过期回调已丢弃 url=%s", task_id, url)
            return

        # 仅在 run_id 校验通过、结果被正式接受时写入跨任务去重缓存，
        # 避免过期回调（旧轮次请求晚到）污染 dedup
        if self._file_dedup:
            # 启用去重时派发期必然已解析出 dedup_key（否则接口模式已抛异常），
            # 这里不做 url 兜底，避免写入与查询键不一致
            dedup_key = request.dedup_key
            try:
                self._file_dedup.set(dedup_key, file_path)
            except Exception as e:
                log.error(
                    "任务%s 去重缓存写入异常 key=%s error=%s", task_id, dedup_key, e
                )

        log.info(
            "任务%s 文件下载成功 [%s/%s] url=%s",
            task_id,
            success + fail + skipped + dup,
            total,
            url,
        )

        try:
            self.on_file_downloaded(request)
        except Exception as e:
            log.error(
                "任务%s on_file_downloaded回调异常 url=%s error=%s", task_id, url, e
            )

        yield from self._finish_slot(
            request, (status, total, success, fail, skipped, dup)
        )

    def _record_file_failure(
        self, request: Request, error: Exception, reason: str
    ) -> Iterator[_TaskOutput]:
        """记录单个文件失败。

        递增 fail 计数、调 on_file_failed，并在任务收尾时触发 on_task_all_done。

        Args:
            request: 失败的请求（槽位请求或下载请求）。
            error: 异常对象，透传给 on_file_failed。
            reason: 失败原因，用于日志区分下载失败/校验失败/处理显式失败。

        Yields:
            on_task_all_done 的产出与 Redis 清理回调。
        """
        task_id = request.task_id
        run_id = getattr(request, "run_id", "")

        progress_key = _scope.current().TAB_FILE_PROGRESS.format(
            redis_key=self._redis_key, task_id=task_id
        )
        result_key = _scope.current().TAB_FILE_RESULT.format(
            redis_key=self._redis_key, task_id=task_id
        )
        status, total, success, fail, skipped, dup = self.record_and_check_done(
            progress_key,
            result_key,
            "fail",
            str(request.index),
            "",
            run_id,
        )

        if status == -1:
            log.debug("任务%s 过期回调已丢弃 url=%s", task_id, request.url)
            return

        log.error(
            "任务%s %s [%s/%s] url=%s",
            task_id,
            reason,
            success + fail + skipped + dup,
            total,
            request.url,
        )

        try:
            self.on_file_failed(request, error)
        except Exception as e_cb:
            log.error(
                "任务%s on_file_failed回调异常 url=%s error=%s",
                task_id,
                request.url,
                e_cb,
            )

        yield from self._finish_slot(
            request, (status, total, success, fail, skipped, dup)
        )

    def _fire_task_all_done(
        self,
        task: PerfectDict,
        task_id: int | str,
        total: int,
        success: int,
        fail: int,
        skipped: int,
        dup: int,
        run_id: str,
    ) -> Iterator[_TaskOutput]:
        """触发用户的任务收尾回调并清理任务的 Redis 状态。

        Yields:
            on_task_all_done 的产出，最后是 Redis 清理回调。
        """
        result = self._assemble_results(task_id, total)
        stats = FileTaskStats(
            success=success, fail=fail, skipped=skipped, dup=dup, total=total
        )
        yield from self.on_task_all_done(task, result, stats) or []
        yield lambda: self._cleanup_task_redis(task_id, run_id)

    def failed_request(
        self, request: Request, response: Response | None, e: Exception
    ) -> Iterator[_TaskOutput]:
        """请求失败（重试耗尽或 validate 返回 False）的处理。

        接口模式下槽位请求在此计入 fail，此时该文件从未拿到直链，
        on_file_failed 收到的是 url 为接口地址的槽位请求。

        Args:
            request: 失败的请求。
            response: 最后一次的响应，可能为 None。
            e: 导致失败的异常。

        Yields:
            任务收尾时 on_task_all_done 的产出与 Redis 清理回调，最后是原请求
            （入失败表）。
        """
        task_id = getattr(request, "task_id", None)
        file_index = getattr(request, "index", None)

        if task_id is None or file_index is None:
            yield request
            return

        yield from self._record_file_failure(request, e, "文件下载失败")
        yield request

    def _assemble_results(self, task_id: int | str, total: int) -> list[str | None]:
        """从 Redis 中拉取文件处理结果和任务内重复映射并组装为有序列表。

        按 0~total-1 顺序组装，重复索引继承首次出现的结果。
        使用 hscan_iter 分批读取，避免超大任务时 hgetall 的内存峰值。
        """
        result_key = _scope.current().TAB_FILE_RESULT.format(
            redis_key=self._redis_key, task_id=task_id
        )
        all_data = {}
        for k, v in self._redisdb._redis.hscan_iter(result_key, count=1000):
            key = k.decode() if isinstance(k, bytes) else k
            val = v.decode() if isinstance(v, bytes) else v
            all_data[key] = val
        result = [all_data.get(str(i)) or None for i in range(total)]

        dup_key = _scope.current().TAB_FILE_DUP.format(
            redis_key=self._redis_key, task_id=task_id
        )
        for dup_idx_raw, src_idx_raw in self._redisdb._redis.hscan_iter(
            dup_key, count=1000
        ):
            dup_idx = int(
                dup_idx_raw.decode() if isinstance(dup_idx_raw, bytes) else dup_idx_raw
            )
            src_idx = int(
                src_idx_raw.decode() if isinstance(src_idx_raw, bytes) else src_idx_raw
            )
            result[dup_idx] = result[src_idx]

        return result

    def _cleanup_task_redis(self, task_id: int | str, run_id: str) -> None:
        """清理任务相关的 Redis 进度、结果和重复映射 key。"""
        progress_key = _scope.current().TAB_FILE_PROGRESS.format(
            redis_key=self._redis_key, task_id=task_id
        )
        result_key = _scope.current().TAB_FILE_RESULT.format(
            redis_key=self._redis_key, task_id=task_id
        )
        dup_key = _scope.current().TAB_FILE_DUP.format(
            redis_key=self._redis_key, task_id=task_id
        )
        script = """
        if redis.call('hget',KEYS[1],'run_id') == ARGV[1] then
            return redis.call('del',KEYS[1],KEYS[2],KEYS[3])
        end
        return 0
        """
        self._redisdb._redis.eval(script, 3, progress_key, result_key, dup_key, run_id)

    def close(self) -> None:
        """释放文件去重缓存资源。"""
        if self._file_dedup:
            try:
                self._file_dedup.close()
            except Exception as e:
                log.error("文件去重缓存关闭异常 error=%s", e)

    @classmethod
    def to_DebugFileSpider(cls, *args: Any, **kwargs: Any) -> DebugFileSpider:
        """创建以当前类为父类的 DebugFileSpider。

        Args:
            *args: 透传给 DebugFileSpider 的位置参数。
            **kwargs: 透传给 DebugFileSpider 的关键字参数。

        Returns:
            DebugFileSpider 实例。
        """
        DebugFileSpider.__bases__ = (cls,)
        DebugFileSpider.__name__ = cls.__name__
        return DebugFileSpider(*args, **kwargs)


class DebugFileSpider(FileSpider):
    """Debug 文件下载爬虫。"""

    __debug_custom_setting__: ClassVar[dict[str, Any]] = {
        "COLLECTOR_TASK_COUNT": 1,
        "SPIDER_THREAD_COUNT": 1,
        "SPIDER_SLEEP_TIME": 0,
        "SPIDER_MAX_RETRY_TIMES": 10,
        "REQUEST_LOST_TIMEOUT": 600,
        "PROXY_ENABLE": False,
        "RETRY_FAILED_REQUESTS": False,
        "SAVE_FAILED_REQUEST": False,
        "ITEM_FILTER_ENABLE": False,
        "REQUEST_FILTER_ENABLE": False,
        "OSS_UPLOAD_TABLES": (),
        "DELETE_KEYS": True,
    }

    @_scope.isolated
    def __init__(
        self,
        task_id: int | str | None = None,
        task: tuple | dict | None = None,
        save_to_db: bool = False,
        update_task: bool = False,
        *args: Any,
        **kwargs: Any,
    ) -> None:
        """初始化 Debug 文件下载爬虫。

        Args:
            task_id: 任务 id。
            task: 任务，task 与 task_id 二者选一即可，如 task = {"url":""}。
            save_to_db: 数据是否入库，默认否。
            update_task: 是否更新任务，默认否。
            *args: 透传给 FileSpider 的位置参数。
            **kwargs: 透传给 FileSpider 的关键字参数，可传入 redis_key。

        Raises:
            Exception: task 与 task_id 同时为空。
        """
        warnings.warn(
            "您正处于debug模式下，该模式下不会更新任务状态及数据入库，仅用于调试。"
            "正式发布前请更改为正常模式",
            category=Warning,
            stacklevel=2,
        )

        if not task and not task_id:
            raise Exception("task_id 与 task 不能同时为空")

        kwargs["redis_key"] = _scope.debug_key(
            kwargs.get("redis_key") or self.__custom_setting__.get("REDIS_KEY")
        )
        self._save_to_db = save_to_db

        super().__init__(*args, **kwargs)

        self._task_id = task_id
        self._task = task
        self._update_task = update_task

    def _custom_setting(self) -> dict[str, Any]:
        """在爬虫自身的自定义配置上叠加调试配置，不入库时改用控制台 pipeline。"""
        custom_setting = {
            **super()._custom_setting(),
            **self.__debug_custom_setting__,
        }
        if not self._save_to_db:
            custom_setting["ITEM_PIPELINES"] = [CONSOLE_PIPELINE_PATH]
        return custom_setting

    @_scope.isolated
    def start_monitor_task(self) -> None:
        """派发指定的单个任务。

        Raises:
            Exception: 按 task_id 未查到任务。
        """
        if not self._parsers:
            self._is_more_parsers = False
            self._parsers.append(self)
        elif len(self._parsers) <= 1:
            self._is_more_parsers = False

        if self._task:
            self.distribute_task([self._task])
        else:
            tasks = self.get_todo_task_from_mysql()
            if not tasks:
                raise Exception(
                    f"未获取到任务 请检查 task_id: {self._task_id} 是否存在"
                )
            self.distribute_task(tasks)

        log.debug("下发任务完毕")

    def get_todo_task_from_mysql(self) -> list[tuple]:
        """按 task_id 查询任务。

        Returns:
            查询到的任务行，未查到时为空列表。
        """
        task_keys = ", ".join([f"`{key}`" for key in self._task_key_names()])
        sql = f"select {task_keys} from {self._task_table} where id={self._task_id}"
        return self._mysql().find(sql)

    def save_cached(self, request: Request, response: Response, table: str) -> None:
        """Debug 模式不缓存响应。"""

    def update_task_state(
        self, task_id: int | str, state: int = 1, *args: Any, **kwargs: Any
    ) -> None:
        """仅在 update_task 为真时更新任务状态。

        Args:
            task_id: 任务 id。
            state: 任务状态。
            *args: 兼容参数，不使用。
            **kwargs: 需要一并更新的其他字段。
        """
        if self._update_task:
            super().update_task_state(task_id, state, **kwargs)

    def update_task_batch(
        self, task_id: int | str, state: int = 1, *args: Any, **kwargs: Any
    ) -> UpdateItem | None:
        """仅在 update_task 为真时生成批量更新任务状态的 Item。

        Args:
            task_id: 任务 id。
            state: 任务状态。
            *args: 兼容参数，不使用。
            **kwargs: 需要一并更新的其他字段。

        Returns:
            更新任务的 UpdateItem；不更新任务时为 None。
        """
        if self._update_task:
            kwargs["id"] = task_id
            kwargs[self._task_state] = state

            update_item = UpdateItem(**kwargs)
            update_item.table_name = self._task_table
            update_item.name_underline = self._task_table + "_item"

            return update_item
        return None

    @_scope.isolated
    def run(self) -> None:
        """派发任务并等待全部线程结束后清理 Redis。"""
        self.start_monitor_task()

        if not self._parsers:
            self._parsers.append(self)

        self._start()

        while True:
            try:
                if self.all_thread_is_done():
                    self._stop_all_thread()
                    break
            except Exception as e:
                log.exception(e)

            tools.delay_time(1)

        self.delete_tables([self._redis_key + "*"])
