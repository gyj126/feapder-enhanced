"""操作 mysql 数据库。

Created on 2016-11-16 16:25
@author: Boris
@email: boris_liu@foxmail.com
"""

from __future__ import annotations

import datetime
import functools
import json
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Any
from urllib import parse

import pymysql
from dbutils.pooled_db import PooledDB
from pymysql import cursors, err

import feapder.setting as setting
from feapder.utils.log import log
from feapder.utils.tools import make_batch_sql, make_insert_sql, make_update_sql

if TYPE_CHECKING:
    from typing import TypeVar

    from dbutils.pooled_db import PooledDedicatedDBConnection
    from typing_extensions import ParamSpec

    P = ParamSpec("P")
    R = TypeVar("R")


def auto_retry(func: Callable[P, R]) -> Callable[P, R]:
    """装饰器：遇到 mysql 连接类异常时重试，最多执行 3 次。

    Args:
        func: 被装饰的方法，sql 需作为第一个位置参数或 sql 关键字参数传入。

    Returns:
        包装后的方法，第 3 次仍失败时抛出原异常。
    """

    @functools.wraps(func)
    def wapper(*args: P.args, **kwargs: P.kwargs) -> R:
        # 连接类错误先重试两次，第三次失败时把异常抛给调用方
        for _ in range(2):
            try:
                return func(*args, **kwargs)
            except (err.InterfaceError, err.OperationalError) as e:
                log.error(
                    """
                    error:%s
                    sql:  %s
                    """,
                    e,
                    kwargs.get("sql") or args[1],
                )
        return func(*args, **kwargs)

    return wapper


class MysqlDB:
    """mysql 的封装，基于连接池。"""

    def __init__(
        self,
        ip: str | None = None,
        port: int | None = None,
        db: str | None = None,
        user_name: str | None = None,
        user_pass: str | None = None,
        charset: str = "utf8mb4",
        set_session: list[str] | None = None,
        **kwargs: Any,
    ) -> None:
        """初始化连接池。

        未传入的连接参数从 setting 中读取。数据库连接失败（pymysql.MySQLError）时
        只记录日志，不抛出异常；其他异常（如参数错误）照常抛出。

        Args:
            ip: 数据库地址。
            port: 端口。
            db: 数据库名。
            user_name: 用户名。
            user_pass: 密码。
            charset: 字符集。
            set_session: 每个连接建立后执行的 sql 列表。
            **kwargs: 透传给 PooledDB 的其他参数。
        """
        # 可能会改setting中的值，所以此处不能直接赋值为默认值，需要后加载赋值
        if not ip:
            ip = setting.MYSQL_IP
        if not port:
            port = setting.MYSQL_PORT
        if not db:
            db = setting.MYSQL_DB
        if not user_name:
            user_name = setting.MYSQL_USER_NAME
        if not user_pass:
            user_pass = setting.MYSQL_USER_PASS

        try:
            self.connect_pool = PooledDB(
                creator=pymysql,
                mincached=1,
                maxcached=100,
                maxconnections=100,
                blocking=True,
                ping=7,
                host=ip,
                port=port,
                user=user_name,
                passwd=user_pass,
                db=db,
                charset=charset,
                setsession=set_session,
                cursorclass=cursors.SSCursor,
                **kwargs,
            )  # cursorclass 使用服务的游标，默认的在多线程下大批量插入数据会使内存递增

        except pymysql.MySQLError as e:
            log.error(
                """
            连接失败：
            ip: %s
            port: %s
            db: %s
            user_name: %s
            user_pass: %s
            exception: %s
            """,
                ip,
                port,
                db,
                user_name,
                user_pass,
                e,
            )
        else:
            log.debug("连接到mysql数据库 %s : %s", ip, db)

    @classmethod
    def from_url(cls, url: str, **kwargs: Any) -> MysqlDB:
        """通过 url 创建实例。

        Args:
            url: mysql://username:password@ip:port/db?charset=utf8mb4
            **kwargs: 其他连接参数，会覆盖 url 中的同名参数。

        Returns:
            MysqlDB 实例。

        Raises:
            Exception: url 的协议不是 mysql。
        """
        url_parsed = parse.urlparse(url)

        db_type = url_parsed.scheme.strip()
        if db_type != "mysql":
            raise Exception(
                "url error, expect mysql://username:ip:port/db?charset=utf8mb4, "
                f"but get {url}"
            )

        # url 缺少 host、用户名或密码时这里会抛 AttributeError（存量行为，暂不处理）
        connect_params: dict[str, Any] = {
            "ip": url_parsed.hostname.strip(),  # ty: ignore[missing-union-attribute]
            "port": url_parsed.port,
            "user_name": url_parsed.username.strip(),  # ty: ignore[missing-union-attribute]
            "user_pass": url_parsed.password.strip(),  # ty: ignore[missing-union-attribute]
            "db": url_parsed.path.strip("/").strip(),
        }
        # 解析 query 字符串参数，比如 ?charset=utf8
        query_params = dict(parse.parse_qsl(url_parsed.query))
        connect_params.update(query_params)
        connect_params.update(kwargs)

        return cls(**connect_params)

    @staticmethod
    def unescape_string(value: object) -> object:
        """还原 mysql 转义过的字符串。

        Args:
            value: 待还原的值，非字符串原样返回。

        Returns:
            还原后的字符串，或原值。
        """
        if not isinstance(value, str):
            return value

        value = value.replace("\\0", "\0")
        value = value.replace("\\\\", "\\")
        value = value.replace("\\n", "\n")
        value = value.replace("\\r", "\r")
        value = value.replace("\\Z", "\032")
        value = value.replace('\\"', '"')
        return value.replace("\\'", "'")

    def get_connection(self) -> tuple[PooledDedicatedDBConnection, cursors.SSCursor]:
        """从连接池中获取连接和游标。

        Returns:
            连接和游标。
        """
        conn = self.connect_pool.connection(shareable=False)
        # cursor = conn.cursor(cursors.SSCursor)
        cursor = conn.cursor()

        return conn, cursor

    def close_connection(
        self,
        conn: PooledDedicatedDBConnection | None,
        cursor: cursors.SSCursor | None,
    ) -> None:
        """关闭连接和游标，连接归还给连接池。

        Args:
            conn: 连接，为 None 时跳过。
            cursor: 游标，为 None 时跳过。
        """
        if conn:
            conn.close()
        if cursor:
            cursor.close()

    def size_of_connections(self) -> int:
        """当前活跃的连接数。

        Returns:
            活跃的连接数。
        """
        return self.connect_pool._connections

    def size_of_connect_pool(self) -> int:
        """池子里一共有多少空闲连接。

        Returns:
            空闲连接数。
        """
        return len(self.connect_pool._idle_cache)

    @staticmethod
    def _convert_mysql_col(col: object) -> object:
        """将 date/time 转字符串，尝试把 JSON 文本解析为对象。"""
        if isinstance(col, (datetime.date, datetime.time)):
            return str(col)
        if isinstance(col, str) and col.startswith(("{", "[")):
            try:
                return json.loads(col)
            except json.JSONDecodeError:
                return col
        return col

    def _rows_to_json(
        self,
        result: Any,  # noqa: ANN401 行形态随 limit 变化
        columns: list[str],
        *,
        limit: int,
        conver_col: bool,
    ) -> Any:  # noqa: ANN401
        """把查询行转为字典；limit==1 时为单行 dict。"""
        convert = self._convert_mysql_col
        if limit == 1:
            if conver_col:
                result = [convert(col) for col in result]
            return dict(zip(columns, result))
        if conver_col:
            result = [[convert(col) for col in row] for row in result]
        return [dict(zip(columns, r)) for r in result]

    @auto_retry
    def find(
        self,
        sql: str,
        limit: int = 0,
        to_json: bool = False,
        conver_col: bool = True,
        params: Sequence[object] | dict[str, object] | None = None,
    ) -> Any:  # noqa: ANN401 结果形态随 limit、to_json 变化，见 Returns
        """查询数据。

        Args:
            sql: 查询语句。
            limit: 返回的条数，0 表示全部。
            to_json: 是否将查询结果转为字典。
            conver_col: 是否处理查询结果，如 date 类型转字符串，json 字符串转成 json。
                仅当 to_json=True 时生效。
            params: 参数化查询的参数，None 表示不传参；传入时由 pymysql 进行转义，
                避免 SQL 注入。

        Returns:
            无数据时 limit == 1 返回 None，否则返回空列表；
            有数据时 limit == 1 返回 (data1, data2)，否则返回 [(data1, data2), ...]；
            to_json=True 时行数据为 {列名: 值} 的字典。
        """
        conn, cursor = self.get_connection()

        cursor.execute(sql, params)

        if limit == 1:
            result = cursor.fetchone()  # 全部查出来，截取 不推荐使用
        elif limit > 1:
            result = cursor.fetchmany(limit)  # 全部查出来，截取 不推荐使用
        else:
            result = cursor.fetchall()

        if to_json and result:
            # 执行查询后 description 不为 None
            columns = [i[0] for i in cursor.description]  # ty: ignore[not-iterable]
            result = self._rows_to_json(
                result, columns, limit=limit, conver_col=conver_col
            )

        self.close_connection(conn, cursor)

        return result

    def add(
        self, sql: str, exception_callfunc: Callable[[Exception], object] | None = None
    ) -> int | None:
        """执行插入语句。

        Args:
            sql: 插入语句。
            exception_callfunc: 异常回调，参数为捕获的异常。

        Returns:
            添加行数；执行异常时返回 None。
        """
        affect_count = None
        conn, cursor = None, None

        try:
            conn, cursor = self.get_connection()
            affect_count = cursor.execute(sql)
            conn.commit()

        except Exception as e:
            log.error(
                """
                error:%s
                sql:  %s
            """,
                e,
                sql,
            )
            if exception_callfunc:
                exception_callfunc(e)
        finally:
            self.close_connection(conn, cursor)

        return affect_count

    def add_smart(self, table: str, data: dict[str, Any], **kwargs: Any) -> int | None:
        """添加数据，直接传递字典格式的数据，不用拼 sql。

        Args:
            table: 表名。
            data: 字典 {"xxx": "xxx"}。
            **kwargs: 透传给 make_insert_sql，如 auto_update、update_columns、
                insert_ignore。

        Returns:
            添加行数；执行异常时返回 None。
        """
        sql = make_insert_sql(table, data, **kwargs)
        return self.add(sql)

    def add_batch(self, sql: str, datas: list[list[Any]]) -> int | None:
        """批量添加数据。

        Args:
            sql: 如 insert ignore into (xxx,xxx,xxx) values (%s, %s, %s)。
            datas: 列表 [[v1,v2,v3], [v1,v2,v3]]，列表里的值要和插入的 key 的
                顺序对应上。

        Returns:
            添加行数；执行异常时返回 None。
        """
        affect_count = None
        conn, cursor = None, None

        try:
            conn, cursor = self.get_connection()
            affect_count = cursor.executemany(sql, datas)
            conn.commit()

        except Exception as e:
            log.error(
                """
                error:%s
                sql:  %s
                """,
                e,
                sql,
            )
        finally:
            self.close_connection(conn, cursor)

        return affect_count

    def add_batch_smart(
        self, table: str, datas: list[dict[str, Any]], **kwargs: Any
    ) -> int | None:
        """批量添加数据，直接传递字典列表，不用拼 sql。

        Args:
            table: 表名。
            datas: 列表 [{}, {}, {}]。
            **kwargs: 透传给 make_batch_sql，如 auto_update、update_columns、
                update_columns_value。

        Returns:
            添加行数，datas 为空时返回 0；执行异常时返回 None。
        """
        if not datas:
            return 0
        sql, values = make_batch_sql(table, datas, **kwargs)
        return self.add_batch(sql, values)

    def update(self, sql: str) -> int | None:
        """执行更新语句。

        Args:
            sql: 更新语句。

        Returns:
            影响行数；执行异常时返回 None。
        """
        affect_count = None
        conn, cursor = None, None

        try:
            conn, cursor = self.get_connection()
            affect_count = cursor.execute(sql)
            conn.commit()
        except Exception as e:
            log.exception(
                """
                error:%s
                sql:  %s
            """,
                e,
                sql,
            )
        finally:
            self.close_connection(conn, cursor)

        return affect_count

    def update_smart(
        self, table: str, data: dict[str, Any], condition: str
    ) -> int | None:
        """更新数据，不用拼 sql。

        Args:
            table: 表名。
            data: 数据 {"xxx": "xxx"}。
            condition: 更新条件，where 后面的条件，如 condition='status=1'。

        Returns:
            影响行数；执行异常时返回 None。
        """
        sql = make_update_sql(table, data, condition)
        return self.update(sql)

    def delete(self, sql: str) -> int | None:
        """执行删除语句。

        Args:
            sql: 删除语句。

        Returns:
            影响行数；执行异常时返回 None。
        """
        affect_count = None
        conn, cursor = None, None
        try:
            conn, cursor = self.get_connection()
            affect_count = cursor.execute(sql)
            conn.commit()
        except Exception as e:
            log.error(
                """
                error:%s
                sql:  %s
            """,
                e,
                sql,
            )
        finally:
            self.close_connection(conn, cursor)

        return affect_count

    def execute(
        self, sql: str, params: Sequence[object] | dict[str, object] | None = None
    ) -> int | None:
        """执行任意 sql 并提交。

        Args:
            sql: sql 语句。
            params: 参数化查询的参数，None 表示不传参；传入时由 pymysql 进行转义，
                避免 SQL 注入。

        Returns:
            影响行数；执行异常时返回 None。
        """
        affect_count = None
        conn, cursor = None, None
        try:
            conn, cursor = self.get_connection()
            affect_count = cursor.execute(sql, params)
            conn.commit()
        except Exception as e:
            log.error(
                """
                error:%s
                sql:  %s
            """,
                e,
                sql,
            )
        finally:
            self.close_connection(conn, cursor)

        return affect_count
