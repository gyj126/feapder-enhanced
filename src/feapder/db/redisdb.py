"""操作 redis 数据库。

Created on 2016-11-16 16:25
@author: Boris
"""

from __future__ import annotations

import time
from typing import TYPE_CHECKING, Any, overload

import redis
from redis.cluster import ClusterNode, RedisCluster
from redis.connection import Encoder as _Encoder
from redis.exceptions import (
    AuthenticationError,
    AuthorizationError,
    ConnectionError,
    DataError,
    TimeoutError,
)
from redis.sentinel import Sentinel

from feapder import _scope
from feapder.utils.log import log

# redis-py 中它们是 ConnectionError 的子类，但属于配置错误，重连无法恢复
_UNRECOVERABLE_CONNECTION_ERRORS = (AuthenticationError, AuthorizationError)

if TYPE_CHECKING:
    from redis.typing import EncodableT, ZScoreBoundT

    # Encoder 额外支持把 list、dict、tuple 转成字符串存储
    RedisValue = EncodableT | list | dict | tuple


class Encoder(_Encoder):
    """redis 编码器，额外支持把 list、dict、tuple 转成字符串存储。"""

    def encode(self, value: object) -> bytes | memoryview:
        """把值编码为 bytes 或类 bytes 对象。

        Args:
            value: 待编码的值，支持 bytes、memoryview、str、int、float、list、dict、
                tuple。

        Returns:
            编码后的值。

        Raises:
            DataError: 值的类型不受支持。
        """
        if isinstance(value, (bytes, memoryview)):
            return value
        # elif isinstance(value, bool):
        #     # special case bool since it is a subclass of int
        #     raise DataError(
        #         "Invalid input of type: 'bool'. Convert to a "
        #         "bytes, string, int or float first."
        #     )
        if isinstance(value, float):
            value = repr(value).encode()
        elif isinstance(value, int):
            # python 2 repr() on longs is '123L', so use str() instead
            value = str(value).encode()
        elif isinstance(value, (list, dict, tuple)):
            value = str(value)
        elif not isinstance(value, str):
            # a value we don't know how to deal with. throw an error
            typename = type(value).__name__
            raise DataError(
                f"Invalid input of type: '{typename}'. Convert to a "
                "bytes, string, int or float first."
            )
        if isinstance(value, str):
            value = value.encode(self.encoding, self.encoding_errors)
        return value


# 替换 redis 的编码器，让 list/dict/tuple 按 str() 写入
redis.connection.Encoder = Encoder  # ty: ignore[invalid-assignment] 有意的猴子补丁


class RedisDB:
    """redis 的封装，支持单机、集群、哨兵模式，断线自动重连。"""

    __redis: redis.Redis | RedisCluster

    def __init__(
        self,
        ip_ports: str | list[str] | None = None,
        db: int | None = None,
        user_pass: str | None = None,
        url: str | None = None,
        decode_responses: bool = True,
        service_name: str | None = None,
        max_connections: int = 1000,
        **kwargs: Any,
    ) -> None:
        """初始化并连接 redis。

        未传入的连接参数从 setting 中读取。

        Args:
            ip_ports: ip:port，多个可写为列表或者逗号隔开，如 ip1:port1,ip2:port2 或
                ["ip1:port1", "ip2:port2"]。多个地址时为集群模式，配合 service_name
                为哨兵模式。
            db: 数据库编号。
            user_pass: 密码。
            url: redis 连接地址，传入时忽略 ip_ports。
            decode_responses: 是否把返回值解码为 str。
            service_name: 哨兵模式的服务名，适用于 redis 哨兵模式。
            max_connections: 同一个 redis 对象使用的并发数（连接池的最大连接数），
                超过这个数量会抛出 redis.ConnectionError。
            **kwargs: 透传给 redis 客户端的其他参数。

        Raises:
            ConnectionError: 未设置 redis 连接信息。
        """
        # 可能会改setting中的值，所以此处不能直接赋值为默认值，需要后加载赋值
        if ip_ports is None:
            ip_ports = _scope.current().REDISDB_IP_PORTS
        if db is None:
            db = _scope.current().REDISDB_DB
        if user_pass is None:
            user_pass = _scope.current().REDISDB_USER_PASS
        if service_name is None:
            service_name = _scope.current().REDISDB_SERVICE_NAME
        if kwargs is None:
            kwargs = _scope.current().REDISDB_KWARGS

        self._is_redis_cluster = False

        self._url = url
        self._ip_ports = ip_ports
        self._db = db
        self._user_pass = user_pass
        self._decode_responses = decode_responses
        self._service_name = service_name
        self._max_connections = max_connections
        self._kwargs = kwargs
        self.get_connect()

    def __repr__(self) -> str:
        """返回包含连接信息的描述。

        Returns:
            连接信息描述。
        """
        if self._url:
            if any(char in self._url for char in ("@", "?", "#")):
                return "<Redisdb url:***>"
            return f"<Redisdb url:{self._url}>"

        return (
            f"<Redisdb ip_ports: {self._ip_ports} db:{self._db} user_pass:"
            f"{'***' if self._user_pass else None}>"
        )

    @property
    def _redis(self) -> redis.Redis | RedisCluster:
        """返回可用的 redis 客户端，连接断开或超时时先重连。

        Raises:
            AuthenticationError: 认证失败，重试无法恢复。
            AuthorizationError: 无权限，重试无法恢复。
        """
        try:
            if not self.__redis.ping():
                raise ConnectionError("unable to connect to redis")
        except _UNRECOVERABLE_CONNECTION_ERRORS:
            raise
        except (ConnectionError, TimeoutError):
            self._reconnect()

        return self.__redis

    @_redis.setter
    def _redis(self, val: redis.Redis | RedisCluster) -> None:
        self.__redis = val

    def get_connect(self) -> bool:
        """根据连接信息创建 redis 客户端。

        Returns:
            连接是否可用（ping 的结果）。

        Raises:
            ConnectionError: 未设置 redis 连接信息。
        """
        # 获取数据库连接
        try:
            if not self._url:
                if not self._ip_ports:
                    raise ConnectionError("未设置 redis 连接信息")

                ip_ports = (
                    self._ip_ports
                    if isinstance(self._ip_ports, list)
                    else self._ip_ports.split(",")
                )
                if len(ip_ports) > 1:
                    startup_nodes = []
                    for ip_port in ip_ports:
                        ip, port = ip_port.split(":")
                        startup_nodes.append(ClusterNode(ip, int(port)))

                    if self._service_name:
                        # log.debug("使用redis哨兵模式")
                        hosts = [(node.host, node.port) for node in startup_nodes]
                        sentinel = Sentinel(hosts, socket_timeout=3, **self._kwargs)
                        self._redis = sentinel.master_for(
                            self._service_name,
                            password=self._user_pass,
                            db=self._db,
                            redis_class=redis.Redis,
                            decode_responses=self._decode_responses,
                            max_connections=self._max_connections,
                            **self._kwargs,
                        )
                        self._is_redis_cluster = False

                    else:
                        # log.debug("使用redis集群模式")
                        self._redis = RedisCluster(
                            startup_nodes=startup_nodes,
                            decode_responses=self._decode_responses,
                            password=self._user_pass,
                            max_connections=self._max_connections,
                            **self._kwargs,
                        )
                        self._is_redis_cluster = True
                else:
                    ip, port = ip_ports[0].split(":")
                    self._redis = redis.Redis(
                        host=ip,
                        port=int(port),
                        db=self._db,
                        password=self._user_pass,
                        decode_responses=self._decode_responses,
                        max_connections=self._max_connections,
                        **self._kwargs,
                    )
                    self._is_redis_cluster = False
            else:
                self._redis = redis.Redis.from_url(
                    self._url, decode_responses=self._decode_responses, **self._kwargs
                )
                self._is_redis_cluster = False

        except ValueError as error:
            error.args = ("无效的 Redis 连接参数",)
            raise

        # 不要写成self._redis.ping() 否则循环调用了
        return self.__redis.ping()

    @classmethod
    def from_url(cls, url: str) -> RedisDB:
        """通过 url 创建实例。

        Args:
            url: redis://[[username]:[password]]@[host]:[port]/[db]

        Returns:
            RedisDB 实例。
        """
        return cls(url=url)

    def sadd(self, table: str, values: RedisValue | list[Any]) -> int | None:
        """使用无序 set 集合存储数据，去重。

        Args:
            table: 键名。
            values: 值，支持 list 或单个值。

        Returns:
            单个值时，若库中存在返回 0，否则入库返回 1；批量添加返回 None。
        """
        if isinstance(values, list):
            pipe = self._redis.pipeline()

            if not self._is_redis_cluster:
                pipe.multi()
            for value in values:
                pipe.sadd(table, value)
            pipe.execute()

        else:
            return self._redis.sadd(table, values)  # ty: ignore[no-matching-overload]  Encoder 支持 list、dict、tuple
        return None

    def sget(self, table: str, count: int = 1, is_pop: bool = True) -> Any:  # noqa: ANN401 实际恒为列表，但 redis-py 对 spop/srandmember 的标注无法据此收窄
        """从无序 set 集合中获取数据。

        Args:
            table: 键名。
            count: 获取的数量。
            is_pop: 获取后是否从集合中删除。

        Returns:
            数据列表，如 ['1']；无数据时返回 []。
        """
        datas = []
        if is_pop:
            count = count if count <= self.sget_count(table) else self.sget_count(table)
            if count:
                if count > 1:
                    pipe = self._redis.pipeline()

                    if not self._is_redis_cluster:
                        pipe.multi()
                    while count:
                        pipe.spop(table)
                        count -= 1
                    datas = pipe.execute()

                else:
                    datas.append(self._redis.spop(table))

        else:
            datas = self._redis.srandmember(table, count)

        return datas

    def srem(self, table: str, values: EncodableT | list[EncodableT]) -> None:
        """移除集合中的指定元素。

        Args:
            table: 键名。
            values: 一个值或者列表。
        """
        if isinstance(values, list):
            pipe = self._redis.pipeline()

            if not self._is_redis_cluster:
                pipe.multi()
            for value in values:
                pipe.srem(table, value)
            pipe.execute()
        else:
            self._redis.srem(table, values)

    def sget_count(self, table: str) -> int:
        """获取无序 set 集合的元素数量。

        Args:
            table: 键名。

        Returns:
            元素数量。
        """
        return self._redis.scard(table)

    def sdelete(self, table: str) -> None:
        """删除 set 集合的大键（数据量大的表）。

        使用 sscan 命令每次扫描集合中 500 个元素，再用 srem 命令逐个删除。
        若直接用 delete 命令，会导致 Redis 阻塞，出现故障切换和应用程序崩溃的故障。

        Args:
            table: 键名。
        """
        # 当 SCAN 命令的游标参数被设置为 0 时， 服务器将开始一次新的迭代，
        # 而当服务器向用户返回值为 0 的游标时， 表示迭代已结束
        cursor = "0"
        while cursor != 0:
            cursor, data = self._redis.sscan(table, cursor=cursor, count=500)  # ty: ignore[no-matching-overload]  首轮游标为字符串 "0"，redis 实际可接受
            for item in data:
                # pipe.srem(table, item)
                self._redis.srem(table, item)

            # pipe.execute()

    def sismember(self, table: str, key: str) -> int:
        """判断 key 是否为集合 table 的成员。

        Args:
            table: 键名。
            key: 成员。

        Returns:
            是成员返回 1，否则返回 0。
        """
        return self._redis.sismember(table, key)

    @overload
    def zadd(self, table: str, values: RedisValue, prioritys: float = 0) -> int: ...

    @overload
    def zadd(
        self, table: str, values: list[Any], prioritys: float | list[float] = 0
    ) -> list[int]: ...

    def zadd(
        self,
        table: str,
        values: RedisValue | list[Any],
        prioritys: float | list[float] = 0,
    ) -> int | list[int]:
        """使用有序 set 集合存储数据，去重（值存在则更新）。

        Args:
            table: 键名。
            values: 值，支持 list 或单个值。
            prioritys: 优先级，double 类型，支持 list 或单个值。根据此字段的值来排序，
                值越小越优先。可不传值，默认 value 的优先级为 0。

        Returns:
            单个值时，若库中存在返回 0，否则入库返回 1；批量添加返回 [0, 1 ...]。

        Raises:
            AssertionError: values 与 prioritys 均为列表且长度不一致。
        """
        if isinstance(values, list):
            if not isinstance(prioritys, list):
                prioritys = [prioritys] * len(values)
            else:
                assert len(values) == len(prioritys), "values值要与prioritys值一一对应"

            pipe = self._redis.pipeline()

            if not self._is_redis_cluster:
                pipe.multi()
            for value, priority in zip(values, prioritys):
                pipe.execute_command(
                    "ZADD", table, priority, value
                )  # 为了兼容2.x与3.x版本的redis
            return pipe.execute()

        return self._redis.execute_command(
            "ZADD", table, prioritys, values
        )  # 为了兼容2.x与3.x版本的redis

    def zget(self, table: str, count: int = 1, is_pop: bool = True) -> list[Any]:
        """从有序 set 集合中获取数据，优先返回分数小的（优先级高的）。

        Args:
            table: 键名。
            count: 数量，-1 返回全部数据。
            is_pop: 获取数据后，是否在原 set 集合中删除，默认是。

        Returns:
            数据列表。
        """
        start_pos = 0  # 包含
        end_pos = count - 1 if count > 0 else count

        pipe = self._redis.pipeline()

        if not self._is_redis_cluster:
            # 标记事务的开始 参考 http://www.runoob.com/redis/redis-transactions.html
            pipe.multi()
        pipe.zrange(table, start_pos, end_pos)  # 取值
        if is_pop:
            pipe.zremrangebyrank(table, start_pos, end_pos)  # 删除
        results, *_ = pipe.execute()
        return results

    def zremrangebyscore(
        self, table: str, priority_min: ZScoreBoundT, priority_max: ZScoreBoundT
    ) -> int:
        """根据分数移除成员，闭区间。

        Args:
            table: 键名。
            priority_min: 最小分数。
            priority_max: 最大分数。

        Returns:
            被移除的成员个数。
        """
        return self._redis.zremrangebyscore(table, priority_min, priority_max)

    def zrangebyscore(
        self,
        table: str,
        priority_min: ZScoreBoundT,
        priority_max: ZScoreBoundT,
        count: int | None = None,
        is_pop: bool = True,
    ) -> list[Any]:
        """返回指定分数区间的数据，闭区间。

        Args:
            table: 键名。
            priority_min: 最小分数，优先级越小越优先。
            priority_max: 最大分数。
            count: 获取的数量，为空则表示分数区间内的全部数据。
            is_pop: 是否删除。

        Returns:
            数据列表。
        """
        # 使用lua脚本， 保证操作的原子性
        lua = """
            -- local key = KEYS[1]
            local min_score = ARGV[2]
            local max_score = ARGV[3]
            local is_pop = ARGV[4]
            local count = ARGV[5]

            -- 取值
            local datas = nil
            if count then
                datas = redis.call(
                    'zrangebyscore', KEYS[1], min_score, max_score, 'limit', 0, count
                )
            else
                datas = redis.call('zrangebyscore', KEYS[1], min_score, max_score)
            end

            -- 删除redis中刚取到的值
            if (is_pop=='True' or is_pop=='1') then
                for i=1, #datas do
                    redis.call('zrem', KEYS[1], datas[i])
                end
            end


            return datas

        """
        cmd = self._redis.register_script(lua)
        if count:
            res = cmd(
                keys=[table], args=[table, priority_min, priority_max, is_pop, count]
            )
        else:
            res = cmd(keys=[table], args=[table, priority_min, priority_max, is_pop])

        return res

    def zrangebyscore_increase_score(
        self,
        table: str,
        priority_min: ZScoreBoundT,
        priority_max: ZScoreBoundT,
        increase_score: float,
        count: int | None = None,
    ) -> list[Any]:
        """返回指定分数区间的数据，闭区间，同时增减其分数。

        Args:
            table: 键名。
            priority_min: 最小分数。
            priority_max: 最大分数。
            increase_score: 分数值增量，正数则在原有的分数上叠加，负数则相减。
            count: 获取的数量，为空则表示分数区间内的全部数据。

        Returns:
            数据列表。
        """
        # 使用lua脚本， 保证操作的原子性
        lua = """
            -- local key = KEYS[1]
            local min_score = ARGV[1]
            local max_score = ARGV[2]
            local increase_score = ARGV[3]
            local count = ARGV[4]

            -- 取值
            local datas = nil
            if count then
                datas = redis.call(
                    'zrangebyscore', KEYS[1], min_score, max_score, 'limit', 0, count
                )
            else
                datas = redis.call('zrangebyscore', KEYS[1], min_score, max_score)
            end

            --修改优先级
            for i=1, #datas do
                redis.call('zincrby', KEYS[1], increase_score, datas[i])
            end

            return datas

        """
        cmd = self._redis.register_script(lua)
        if count:
            res = cmd(
                keys=[table], args=[priority_min, priority_max, increase_score, count]
            )
        else:
            res = cmd(keys=[table], args=[priority_min, priority_max, increase_score])

        return res

    def zrangebyscore_set_score(
        self,
        table: str,
        priority_min: ZScoreBoundT,
        priority_max: ZScoreBoundT,
        score: float,
        count: int | None = None,
    ) -> list[Any]:
        """返回指定分数区间的数据，闭区间，同时把其分数设为指定值。

        Args:
            table: 键名。
            priority_min: 最小分数。
            priority_max: 最大分数。
            score: 新的分数值。
            count: 获取的数量，为空则表示分数区间内的全部数据。

        Returns:
            数据列表。
        """
        # 使用lua脚本， 保证操作的原子性
        lua = """
            -- local key = KEYS[1]
            local min_score = ARGV[1]
            local max_score = ARGV[2]
            local set_score = ARGV[3]
            local count = ARGV[4]

            local data
            if count then
                data=redis.call('zrangebyscore',KEYS[1],min_score,max_score,
                    'limit',0,count)
            else
                data=redis.call('zrangebyscore',KEYS[1],min_score,max_score)
            end
            -- 分段展开，避免大量任务超过 Lua 参数栈大小。
            for start=1,#data,500 do
                local pairs={}
                for i=start,math.min(start+499,#data) do
                    pairs[#pairs+1]=set_score
                    pairs[#pairs+1]=data[i]
                end
                redis.call('zadd',KEYS[1],unpack(pairs))
            end
            return data
        """
        cmd = self._redis.register_script(lua)
        if count:
            res = cmd(keys=[table], args=[priority_min, priority_max, score, count])
        else:
            res = cmd(keys=[table], args=[priority_min, priority_max, score])

        return res

    def zincrby(self, table: str, amount: float, value: EncodableT) -> float | None:
        """增减有序集合中成员的分数。

        Args:
            table: 键名。
            amount: 分数增量。
            value: 成员。

        Returns:
            成员的新分数。
        """
        return self._redis.zincrby(table, amount, value)

    def zget_count(
        self,
        table: str,
        priority_min: ZScoreBoundT | None = None,
        priority_max: ZScoreBoundT | None = None,
    ) -> int:
        """获取有序集合的数据数量。

        Args:
            table: 键名。
            priority_min: 优先级范围最小值（包含）。
            priority_max: 优先级范围最大值（包含）。

        Returns:
            两个范围都传入时返回区间内的数量，否则返回总数量。
        """
        if priority_min is not None and priority_max is not None:
            return self._redis.zcount(table, priority_min, priority_max)
        return self._redis.zcard(table)

    def zrem(self, table: str, values: EncodableT | list[Any]) -> None:
        """移除有序集合中的指定元素。

        Args:
            table: 键名。
            values: 一个值或者列表。
        """
        if isinstance(values, list):
            self._redis.zrem(table, *values)
        else:
            self._redis.zrem(table, values)

    @overload
    def zexists(self, table: str, values: EncodableT) -> int: ...

    @overload
    def zexists(self, table: str, values: list[Any]) -> list[int]: ...

    def zexists(self, table: str, values: EncodableT | list[Any]) -> int | list[int]:
        """利用 zscore 判断元素是否存在。

        Args:
            table: 键名。
            values: 一个值或者列表。

        Returns:
            单个值时存在返回 1，否则返回 0；列表时返回对应的 [1, 0 ...]。
        """
        is_exists = []

        if isinstance(values, list):
            pipe = self._redis.pipeline()
            if not self._is_redis_cluster:
                pipe.multi()
            for value in values:
                pipe.zscore(table, value)
            is_exists_temp = pipe.execute()
            for is_exist in is_exists_temp:
                if is_exist is not None:
                    is_exists.append(1)
                else:
                    is_exists.append(0)

        else:
            is_exists = self._redis.zscore(table, values)
            is_exists = 1 if is_exists is not None else 0

        return is_exists

    def lpush(self, table: str, values: EncodableT | list[EncodableT]) -> int | None:
        """从列表头部插入数据。

        Args:
            table: 键名。
            values: 一个值或者列表。

        Returns:
            单个值时返回插入后列表的长度；批量插入返回 None。
        """
        if isinstance(values, list):
            pipe = self._redis.pipeline()

            if not self._is_redis_cluster:
                pipe.multi()
            for value in values:
                pipe.lpush(table, value)
            pipe.execute()

        else:
            return self._redis.lpush(table, values)
        return None

    def lpop(self, table: str, count: int = 1) -> Any:  # noqa: ANN401 返回 None、单个值或列表，值的类型由 decode_responses 决定
        """从列表头部弹出数据。

        Args:
            table: 键名。
            count: 弹出的数量，超过列表长度时按列表长度弹出。

        Returns:
            列表为空返回 None；实际弹出数量大于 1 时返回列表，否则返回单个值。
        """
        datas = None
        lcount = self.lget_count(table)
        count = count if count <= lcount else lcount

        if count:
            if count > 1:
                pipe = self._redis.pipeline()

                if not self._is_redis_cluster:
                    pipe.multi()
                while count:
                    pipe.lpop(table)
                    count -= 1
                datas = pipe.execute()

            else:
                datas = self._redis.lpop(table)

        return datas

    def rpoplpush(self, from_table: str, to_table: str | None = None) -> Any:  # noqa: ANN401 值的类型由 decode_responses 决定
        """弹出列表 from_table 的尾元素，并插入到列表 to_table 的头部。

        如果 from_table 和 to_table 相同，则列表中的表尾元素被移动到表头，
        可以把这种特殊情况视作列表的旋转（rotation）操作。

        Args:
            from_table: 源列表。
            to_table: 目标列表，为空时与 from_table 相同。

        Returns:
            被弹出的元素；源列表为空时返回 None。
        """
        if not to_table:
            to_table = from_table

        return self._redis.rpoplpush(from_table, to_table)

    def lget_count(self, table: str) -> int:
        """获取列表的长度。

        Args:
            table: 键名。

        Returns:
            列表长度。
        """
        return self._redis.llen(table)

    def lrem(self, table: str, value: str, num: int = 0) -> int:
        """删除列表中的 value。

        Args:
            table: 键名。
            value: 要删除的值。
            num: 删除的数量，0 表示删除全部；正数从表头开始，负数从表尾开始。

        Returns:
            删除的条数。
        """
        return self._redis.lrem(table, num, value)

    def lrange(self, table: str, start: int = 0, end: int = -1) -> list[Any]:
        """获取列表指定区间内的元素，闭区间。

        Args:
            table: 键名。
            start: 开始位置。
            end: 结束位置，-1 表示最后一个元素。

        Returns:
            元素列表。
        """
        return self._redis.lrange(table, start, end)

    def hset(self, table: str, key: EncodableT, value: RedisValue) -> int:
        """设置哈希表中字段的值。

        如果 table 不存在，一个新的哈希表被创建并进行 HSET 操作。
        如果字段已经存在于哈希表中，旧值将被覆盖。

        Args:
            table: 键名。
            key: 字段。
            value: 值。

        Returns:
            1 表示新插入；0 表示覆盖。
        """
        return self._redis.hset(table, key, value)  # ty: ignore[no-matching-overload]  Encoder 支持 list、dict、tuple

    def hset_batch(
        self,
        table: str,
        datas: list[list[EncodableT]] | list[tuple[EncodableT, EncodableT]],
    ) -> list[int]:
        """批量设置哈希表中字段的值。

        Args:
            table: 键名。
            datas: 字段与值的列表，如 [[key, value]]。

        Returns:
            每个字段的设置结果，1 表示新插入，0 表示覆盖。
        """
        pipe = self._redis.pipeline()

        if not self._is_redis_cluster:
            pipe.multi()
        for key, value in datas:
            pipe.hset(table, key, value)
        return pipe.execute()

    def hincrby(self, table: str, key: EncodableT, increment: int) -> int:
        """增减哈希表中字段的整数值。

        Args:
            table: 键名。
            key: 字段。
            increment: 增量。

        Returns:
            字段的新值。
        """
        return self._redis.hincrby(table, key, increment)

    def hget(self, table: str, key: EncodableT, is_pop: bool = False) -> Any:  # noqa: ANN401 值的类型由 decode_responses 决定
        """获取哈希表中字段的值。

        Args:
            table: 键名。
            key: 字段。
            is_pop: 获取后是否删除该字段，为 True 时使用 lua 脚本保证原子性。

        Returns:
            字段的值；不存在时返回 None。
        """
        if not is_pop:
            return self._redis.hget(table, key)
        lua = """
                -- local key = KEYS[1]
                local field = ARGV[1]

                -- 取值
                local datas = redis.call('hget', KEYS[1], field)
                -- 删除值
                redis.call('hdel', KEYS[1], field)

                return datas

                    """
        cmd = self._redis.register_script(lua)
        return cmd(keys=[table], args=[key])

    def hgetall(self, table: str) -> dict[Any, Any]:
        """获取哈希表中的所有字段和值。

        Args:
            table: 键名。

        Returns:
            字段到值的字典。
        """
        return self._redis.hgetall(table)

    def hexists(self, table: str, key: EncodableT) -> bool:
        """判断哈希表中字段是否存在。

        Args:
            table: 键名。
            key: 字段。

        Returns:
            字段是否存在。
        """
        return self._redis.hexists(table, key)

    def hdel(self, table: str, *keys: EncodableT) -> None:
        """删除哈希表中的字段，可传多个。

        Args:
            table: 键名。
            *keys: 要删除的字段。
        """
        self._redis.hdel(table, *keys)

    def hget_count(self, table: str) -> int:
        """获取哈希表中字段的数量。

        Args:
            table: 键名。

        Returns:
            字段数量。
        """
        return self._redis.hlen(table)

    def hkeys(self, table: str) -> list[Any]:
        """获取哈希表中的所有字段。

        Args:
            table: 键名。

        Returns:
            字段列表。
        """
        return self._redis.hkeys(table)

    def hvals(self, key: str) -> list[Any]:
        """获取哈希表中的所有值。

        Args:
            key: 键名。

        Returns:
            值列表。
        """
        return self._redis.hvals(key)

    @overload
    def setbit(self, table: str, offsets: int, values: int) -> int: ...

    @overload
    def setbit(
        self, table: str, offsets: list[int], values: int | list[int]
    ) -> list[int]: ...

    def setbit(
        self, table: str, offsets: int | list[int], values: int | list[int]
    ) -> int | list[int]:
        """设置字符串数组某一位的值，返回之前的值。

        Args:
            table: Redis key。
            offsets: 位偏移，支持列表或单个值。
            values: 位的值，支持列表或单个值；offsets 为列表时，单个值表示所有位都设为
                该值。

        Returns:
            offsets 为列表时返回之前值的列表，否则返回之前的单个值。

        Raises:
            AssertionError: offsets 与 values 均为列表且长度不一致。
        """
        if isinstance(offsets, list):
            if isinstance(values, int):
                # 使用lua脚本，数据是一起传给redis的，降低了网络开销，但redis会阻塞
                script = """
                            local value = table.remove(ARGV, 1)
                            local offsets = ARGV
                            local results = {}
                            for i, offset in ipairs(offsets) do
                                results[i] = redis.call(
                                    'SETBIT', KEYS[1], offset, value
                                )
                            end
                            return results
                        """
                return self._redis.eval(script, 1, table, values, *offsets)
            assert len(offsets) == len(values), "offsets值要与values值一一对应"
            pipe = self._redis.pipeline()
            if not self._is_redis_cluster:
                pipe.multi()

            for offset, value in zip(offsets, values):
                pipe.setbit(table, offset, value)

            return pipe.execute()

        return self._redis.setbit(table, offsets, values)  # ty: ignore[no-matching-overload]  offsets 为单个值时 values 也必须是单个值

    @overload
    def getbit(self, table: str, offsets: int) -> int: ...

    @overload
    def getbit(self, table: str, offsets: list[int]) -> list[int]: ...

    def getbit(self, table: str, offsets: int | list[int]) -> int | list[int]:
        """取字符串数组某一位的值。

        Args:
            table: Redis key。
            offsets: 位偏移，支持列表或单个值。

        Returns:
            offsets 为列表时返回值的列表，否则返回单个值。
        """
        if isinstance(offsets, list):
            pipe = self._redis.pipeline()
            if not self._is_redis_cluster:
                pipe.multi()
            for offset in offsets:
                pipe.getbit(table, offset)

            return pipe.execute()

        return self._redis.getbit(table, offsets)

    def bitcount(self, table: str) -> int:
        """统计字符串中值为 1 的位的数量。

        Args:
            table: Redis key。

        Returns:
            值为 1 的位的数量。
        """
        return self._redis.bitcount(table)

    def strset(
        self, table: str, value: RedisValue, **kwargs: Any
    ) -> bool | str | bytes | None:
        """设置字符串键的值。

        Args:
            table: 键名。
            value: 值。
            **kwargs: 透传给 redis set 命令的参数：
                ex: 设置键的过期时间为 second 秒；
                px: 设置键的过期时间为 millisecond 毫秒；
                nx: 只有键不存在时，才对键进行设置操作；
                xx: 只有键已经存在时，才对键进行设置操作；
                keepttl: 保留键的过期时间。

        Returns:
            设置成功返回 True；因 nx、xx 条件未设置时返回 None；传入 get=True 时
            返回旧值。
        """
        return self._redis.set(table, value, **kwargs)  # ty: ignore[no-matching-overload]  Encoder 支持 list、dict、tuple

    def str_incrby(self, table: str, value: int) -> int:
        """增减字符串键的整数值。

        Args:
            table: 键名。
            value: 增量。

        Returns:
            增减后的值。
        """
        return self._redis.incrby(table, value)

    def strget(self, table: str) -> Any:  # noqa: ANN401 值的类型由 decode_responses 决定
        """获取字符串键的值。

        Args:
            table: 键名。

        Returns:
            键的值；不存在时返回 None。
        """
        return self._redis.get(table)

    def strlen(self, table: str) -> int:
        """获取字符串键的值的长度。

        Args:
            table: 键名。

        Returns:
            值的长度。
        """
        return self._redis.strlen(table)

    def getkeys(self, regex: str) -> list[Any]:
        """获取匹配模式的所有键。

        Args:
            regex: 匹配模式，如 key:*。

        Returns:
            键列表。
        """
        return self._redis.keys(regex)

    def exists_key(self, key: str) -> int:
        """判断键是否存在。

        Args:
            key: 键名。

        Returns:
            存在返回 1，否则返回 0。
        """
        return self._redis.exists(key)

    def set_expire(self, key: str, seconds: int) -> None:
        """设置过期时间。

        Args:
            key: 键名。
            seconds: 过期时间，单位秒。
        """
        self._redis.expire(key, seconds)

    def get_expire(self, key: str) -> int:
        """查询剩余的过期时间。

        Args:
            key: 键名。

        Returns:
            剩余秒数；未设置过期时间返回 -1，键不存在返回 -2。
        """
        return self._redis.ttl(key)

    def clear(self, table: str) -> None:
        """删除键，出错时只记录日志。

        Args:
            table: 键名。
        """
        try:
            self._redis.delete(table)
        except Exception as e:
            log.error(e)

    def get_redis_obj(self) -> redis.Redis | RedisCluster:
        """获取底层的 redis 客户端。

        Returns:
            redis 客户端。
        """
        return self._redis

    def _reconnect(self) -> bool:
        """数据库重启或设置 timeout 导致断开连接时，每 2 秒重连一次直到成功。

        Returns:
            恒为 True。

        Raises:
            AuthenticationError: 认证失败，重试无法恢复。
            AuthorizationError: 无权限，重试无法恢复。
        """
        retry_count = 0
        while True:
            try:
                retry_count += 1
                log.error("redis 连接断开, 重新连接 %s", retry_count)
                if self.get_connect():
                    log.info("redis 连接成功")
                    return True
            except _UNRECOVERABLE_CONNECTION_ERRORS:
                raise
            except (ConnectionError, TimeoutError) as e:
                log.error("连接失败 %s", type(e).__name__)

            time.sleep(2)

    def __getattr__(self, name: str) -> Any:  # noqa: ANN401 透传底层 redis 客户端的任意属性
        """把未定义的属性透传给底层的 redis 客户端。

        Args:
            name: 属性名。

        Returns:
            redis 客户端的同名属性。
        """
        return getattr(self._redis, name)

    def current_status(
        self, show_key: bool = True, filter_key_by_used_memory: int = 10 * 1024 * 1024
    ) -> str:
        """统计 redis 当前使用情况。

        Args:
            show_key: 是否统计每个 key 的内存。
            filter_key_by_used_memory: 根据内存的使用量过滤 key，只显示使用量大于指定
                内存的 key，单位字节。

        Returns:
            统计信息文本。

        Raises:
            TypeError: 存在尚不支持统计的 key 类型。
        """
        # 诊断工具的可选依赖，不随 feapder 安装，调用前需自行安装
        from prettytable import PrettyTable
        from tqdm import tqdm

        status_msg = ""

        print("正在查询最大连接数...")
        clients_count = self._redis.execute_command("info clients")
        max_clients_count = self._redis.execute_command("config get maxclients")
        status_msg += ": ".join(max_clients_count) + "\n"
        status_msg += clients_count + "\n"

        print("正在查询整体内存使用情况...")
        total_status = self._redis.execute_command("info memory")
        status_msg += total_status + "\n"

        if show_key:
            print("正在查询每个key占用内存情况等信息...")
            table = PrettyTable(
                field_names=[
                    "type",
                    "key",
                    "value_count",
                    "used_memory_human",
                    "used_memory",
                ],
                sortby="used_memory",
                reversesort=True,
                header_style="title",
            )

            keys = self._redis.execute_command("keys *")
            for key in tqdm(keys):
                key_type = self._redis.execute_command(f"type {key}")
                if key_type == "set":
                    value_count = self._redis.scard(key)
                elif key_type == "zset":
                    value_count = self._redis.zcard(key)
                elif key_type == "list":
                    value_count = self._redis.llen(key)
                elif key_type == "hash":
                    value_count = self._redis.hlen(key)
                elif key_type == "string":
                    value_count = self._redis.strlen(key)
                elif key_type == "none":
                    continue
                else:
                    raise TypeError(f"尚不支持 {key_type} 类型的key")

                used_memory = self._redis.execute_command(f"memory usage {key}")
                if used_memory >= filter_key_by_used_memory:
                    used_memory_human = (
                        "%0.2fMB" % (used_memory / 1024 / 1024) if used_memory else 0
                    )

                    table.add_row(
                        [key_type, key, value_count, used_memory_human, used_memory]
                    )

            status_msg += str(table)

        return status_msg
