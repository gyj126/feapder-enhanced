"""操作 mongo 数据库。

Created on 2021-04-18 14:12:21
@author: Mkdir700
@email:  mkdir700@gmail.com
"""

from __future__ import annotations

import re
from collections.abc import MutableMapping, Sequence
from typing import Any
from urllib import parse

import pymongo
from pymongo import MongoClient, UpdateMany
from pymongo.collection import Collection
from pymongo.database import Database
from pymongo.errors import BulkWriteError, DuplicateKeyError

from feapder import _scope
from feapder.utils.log import log


def _duplicate_errmsg(error: DuplicateKeyError) -> str:
    """返回索引冲突异常中的报错信息。

    Raises:
        DuplicateKeyError: 异常中没有报错信息，无法定位冲突的索引。
    """
    errmsg = (error.details or {}).get("errmsg")
    if not isinstance(errmsg, str):
        raise error
    return errmsg


class MongoDB:
    """mongo 的封装。"""

    def __init__(
        self,
        ip: str | None = None,
        port: int | None = None,
        db: str | None = None,
        user_name: str | None = None,
        user_pass: str | None = None,
        url: str | None = None,
        **kwargs: Any,
    ) -> None:
        """初始化并连接 mongo。

        未传入的连接参数从 setting 中读取；url 存在时优先使用 url 连接。

        Args:
            ip: 数据库地址。
            port: 端口。
            db: 数据库名。
            user_name: 用户名。
            user_pass: 密码。
            url: mongo 连接地址。
            **kwargs: 透传给 MongoClient 的其他参数。
        """
        if not ip:
            ip = _scope.current().MONGO_IP
        if not port:
            port = _scope.current().MONGO_PORT
        if not db:
            db = _scope.current().MONGO_DB
        if not user_name:
            user_name = _scope.current().MONGO_USER_NAME
        if not user_pass:
            user_pass = _scope.current().MONGO_USER_PASS
        if not url:
            url = _scope.current().MONGO_URL

        if url:
            self.client = MongoClient(url, **kwargs)
        else:
            self.client = MongoClient(
                host=ip, port=port, username=user_name, password=user_pass, **kwargs
            )

        self.db = self.get_database(db)

        # 缓存索引信息
        self.__index__cached: dict[str, list[str]] = {}

    @classmethod
    def from_url(cls, url: str, **kwargs: Any) -> MongoDB:
        """通过 url 创建实例。

        Args:
            url: mongodb://[username:password@]host1[:port1][,host2[:port2],...
                [,hostN[:portN]]][/[database][?options]]，参考：
                http://mongodb.github.io/mongo-java-driver/3.4/javadoc/com/mongodb/MongoClientURI.html
            **kwargs: 其他连接参数，如 db。

        Returns:
            MongoDB 实例。

        Raises:
            Exception: url 的协议不是 mongodb。
        """
        url_parsed = parse.urlparse(url)

        db_type = url_parsed.scheme.strip()
        if db_type != "mongodb":
            raise ValueError("url error, expect mongodb://")

        return cls(url=url, **kwargs)

    def get_database(self, database: str | None, **kwargs: Any) -> Database:
        """获取数据库对象。

        Args:
            database: 数据库名，为 None 时使用连接地址中的默认数据库。
            **kwargs: 透传给 MongoClient.get_database 的参数。

        Returns:
            数据库对象。
        """
        return self.client.get_database(database, **kwargs)

    def get_collection(self, coll_name: str, **kwargs: Any) -> Collection:
        """根据集合名获取集合对象。

        Args:
            coll_name: 集合名。
            **kwargs: 透传给 Database.get_collection 的参数。

        Returns:
            集合对象。
        """
        return self.db.get_collection(coll_name, **kwargs)

    def find(
        self,
        coll_name: str,
        condition: dict[str, Any] | None = None,
        limit: int = 0,
        **kwargs: Any,
    ) -> list[dict[str, Any]]:
        """查询数据。

        Args:
            coll_name: 集合名（表名）。
            condition: 查询条件。
            limit: 结果数量，0 表示不限制。
            **kwargs: 更多参数，见
                https://docs.mongodb.com/manual/reference/command/find/#command-fields

        Returns:
            无数据时返回 []；有数据时返回 [{'_id': 'xx', ...}, ...]。
        """
        condition = {} if condition is None else condition
        command = {"find": coll_name, "filter": condition, "limit": limit}
        command.update(kwargs)
        result = self.run_command(command)
        cursor = result["cursor"]
        cursor_id = cursor["id"]
        dataset = cursor["firstBatch"]
        while True:
            if cursor_id == 0:
                break
            result = self.run_command(
                {
                    "getMore": cursor_id,
                    "collection": coll_name,
                    "batchSize": kwargs.get("batchSize", 100),
                }
            )
            cursor = result["cursor"]
            cursor_id = cursor["id"]
            dataset.extend(cursor["nextBatch"])
        return dataset

    def add(
        self,
        coll_name: str,
        data: dict[str, Any],
        replace: bool = False,
        update_columns: str | list[str] | tuple[str, ...] = (),
        update_columns_value: Sequence[object] = (),
        insert_ignore: bool = False,
    ) -> int:
        """添加单条数据。

        Args:
            coll_name: 集合名。
            data: 单条数据。
            replace: 唯一索引冲突时直接覆盖旧数据，默认为 False。
            update_columns: 唯一索引冲突时更新指定的列，如
                update_columns = ["name", "title"]。
            update_columns_value: 指定更新的字段对应的值，不指定则用数据本身的值更新。
            insert_ignore: 索引冲突是否忽略，默认 False。

        Returns:
            插入成功的行数，恒为 1。

        Raises:
            DuplicateKeyError: 唯一索引冲突，且未指定 update_columns、replace、
                insert_ignore。
        """
        affect_count = 1
        collection = self.get_collection(coll_name)
        try:
            collection.insert_one(data)
        except DuplicateKeyError as e:
            # 存在则更新
            if update_columns:
                if not isinstance(update_columns, (tuple, list)):
                    update_columns = [update_columns]

                condition = self.__get_update_condition(
                    coll_name, data, _duplicate_errmsg(e)
                )

                # 更新指定的列
                if update_columns_value:
                    # 使用指定的值更新
                    doc = dict(zip(update_columns, update_columns_value))
                else:
                    # 使用数据本身的值更新
                    doc = {key: data[key] for key in update_columns}

                collection.update_one(condition, {"$set": doc})

            # 覆盖更新
            elif replace:
                condition = self.__get_update_condition(
                    coll_name, data, _duplicate_errmsg(e)
                )
                # 替换已存在的数据
                collection.replace_one(condition, data)

            elif not insert_ignore:
                raise e

        return affect_count

    def add_batch(
        self,
        coll_name: str,
        datas: list[dict[str, Any]],
        replace: bool = False,
        update_columns: str | list[str] | tuple[str, ...] = (),
        update_columns_value: Sequence[object] = (),
        condition_fields: Sequence[str] | None = None,
    ) -> int:
        """批量添加数据。

        Args:
            coll_name: 集合名。
            datas: 数据 [{'_id': 'xx'}, ... ]。
            replace: 唯一索引冲突时直接覆盖旧数据，默认为 False。
            update_columns: 数据的唯一索引存在时更新指定的列，如
                update_columns = ["name", "title"]。
            update_columns_value: 指定更新的字段对应的值，不指定则用数据本身的值更新。
            condition_fields: 用于条件查找的字段，不指定则用索引冲突中的字段查找。

        Returns:
            添加行数，不包含更新。

        Raises:
            BulkWriteError: 含非重复键错误或无法确认写入结果。
        """
        add_count = 0

        if not datas:
            return add_count

        collection = self.get_collection(coll_name)
        if not isinstance(update_columns, (tuple, list)):
            update_columns = [update_columns]

        try:
            add_count = len(datas)
            collection.insert_many(datas, ordered=False)
        except BulkWriteError as e:
            details = e.details or {}
            write_errors = details.get("writeErrors") or []
            # 先核对整批错误，避免混合失败时先执行部分冲突更新。
            if (
                not write_errors
                or details.get("writeConcernErrors")
                or any(error.get("code") != 11000 for error in write_errors)
            ):
                raise
            for error in write_errors:
                # 数据重复，不计入添加行数
                add_count -= 1
                if not (update_columns or replace):
                    continue

                data = error.get("op")
                if condition_fields:
                    condition = {
                        condition_field: data[condition_field]
                        for condition_field in condition_fields
                    }
                else:
                    # 根据重复的值获取更新条件
                    condition = self.__get_update_condition(
                        coll_name, data, error.get("errmsg")
                    )

                if not update_columns:
                    # 覆盖更新
                    collection.replace_one(condition, data)
                    continue

                if update_columns_value:
                    # 使用指定的值更新
                    doc = dict(zip(update_columns, update_columns_value))
                else:
                    # 使用数据本身的值更新
                    doc = {key: data.get(key) for key in update_columns}
                collection.update_one(condition, {"$set": doc})

        return add_count

    def count(
        self,
        coll_name: str,
        condition: dict[str, Any] | None,
        limit: int = 0,
        **kwargs: Any,
    ) -> int:
        """计数。

        对应的指令格式见
        https://docs.mongodb.com/manual/reference/command/count/#mongodb-dbcommand-dbcmd.count::

            command = {
              count: <collection or view>,
              query: <document>,
              limit: <integer>,
              skip: <integer>,
              hint: <hint>,
              readConcern: <document>,
              collation: <document>,
              comment: <any>
            }

        Args:
            coll_name: 集合名。
            condition: 查询条件。
            limit: 限制数量。
            **kwargs: 指令的其他字段，如 skip、hint。

        Returns:
            数据数量。
        """
        command = {"count": coll_name, "query": condition, "limit": limit, **kwargs}
        result = self.run_command(command)
        return result["n"]

    def update(
        self,
        coll_name: str,
        data: dict[str, Any],
        condition: dict[str, Any],
        upsert: bool = False,
    ) -> bool:
        """更新匹配条件的第一条数据。

        Args:
            coll_name: 集合名。
            data: 单条数据 {"xxx":"xxx"}。
            condition: 更新条件 {"_id": "xxxx"}。
            upsert: 数据不存在则插入，默认为 False。

        Returns:
            是否更新成功，出错时记录日志并返回 False。
        """
        try:
            collection = self.get_collection(coll_name)
            collection.update_one(condition, {"$set": data}, upsert=upsert)
        except Exception as e:
            log.error(
                """
                error:%s
                condition: %s
            """,
                e,
                condition,
            )
            return False
        else:
            return True

    def update_many(
        self,
        coll_name: str,
        data: dict[str, Any],
        condition: dict[str, Any],
        upsert: bool = False,
    ) -> bool:
        """批量更新匹配条件的所有数据。

        Args:
            coll_name: 集合名。
            data: 单条数据 {"xxx":"xxx"}。
            condition: 更新条件 {"_id": "xxxx"}。
            upsert: 数据不存在则插入，默认为 False。

        Returns:
            是否更新成功，出错时记录日志并返回 False。
        """
        try:
            collection = self.get_collection(coll_name)
            collection.update_many(condition, {"$set": data}, upsert=upsert)
        except Exception as e:
            log.error(
                """
                error:%s
                condition: %s
            """,
                e,
                condition,
            )
            return False
        else:
            return True

    def update_batch(
        self,
        coll_name: str,
        update_data_list: list[dict[str, Any]],
        condition_field: str,
        upsert: bool = False,
    ) -> int:
        """批量更新数据，每条数据按 condition_field 的值匹配。

        Args:
            coll_name: 集合名。
            update_data_list: 更新数据列表。
            condition_field: 更新条件字段。
            upsert: 数据不存在则插入，默认为 False。

        Returns:
            更新行数（含 upsert 插入的行数）；批量写入出错时返回 0。
        """
        if not update_data_list:
            return 0

        collection = self.get_collection(coll_name)
        bulk_operations = []

        for update_data in update_data_list:
            condition = {condition_field: update_data.get(condition_field)}
            update_operation = UpdateMany(
                condition, {"$set": update_data}, upsert=upsert
            )
            bulk_operations.append(update_operation)
        try:
            result = collection.bulk_write(bulk_operations, ordered=False)
            return result.modified_count + result.upserted_count
        except BulkWriteError as e:
            log.error("Bulk write error: %s", e.details)
            return 0

    def delete(self, coll_name: str, condition: dict[str, Any]) -> bool:
        """删除匹配条件的第一条数据。

        Args:
            coll_name: 集合名。
            condition: 查找条件。

        Returns:
            是否删除成功，出错时记录日志并返回 False。
        """
        try:
            collection = self.get_collection(coll_name)
            collection.delete_one(condition)
        except Exception as e:
            log.error(
                """
                error:%s
                condition: %s
            """,
                e,
                condition,
            )
            return False
        else:
            return True

    def run_command(self, command: dict[str, Any]) -> MutableMapping[str, Any]:
        """运行指令。

        参考文档
        https://www.geek-book.com/src/docs/mongodb/mongodb/docs.mongodb.com/manual/reference/command/index.html

        Args:
            command: 指令。

        Returns:
            指令的执行结果。
        """
        return self.db.command(command)

    def create_index(
        self, coll_name: str, keys: Sequence[str], unique: bool = True
    ) -> None:
        """创建升序的复合索引。

        Args:
            coll_name: 集合名。
            keys: 参与索引的字段。
            unique: 是否为唯一索引。
        """
        collection = self.get_collection(coll_name)
        _keys = [(key, pymongo.ASCENDING) for key in keys]
        collection.create_index(_keys, unique=unique)

    def get_index(self, coll_name: str) -> MutableMapping[str, Any]:
        """获取集合的索引信息。

        Args:
            coll_name: 集合名。

        Returns:
            索引名到索引详情的字典。
        """
        return self.get_collection(coll_name).index_information()

    def drop_collection(self, coll_name: str) -> MutableMapping[str, Any]:
        """删除集合。

        Args:
            coll_name: 集合名。

        Returns:
            指令的执行结果。
        """
        return self.db.drop_collection(coll_name)

    def get_index_key(self, coll_name: str, index_name: str) -> list[str]:
        """获取参与索引的 key，结果会被缓存。

        Args:
            coll_name: 集合名。
            index_name: 索引名。

        Returns:
            参与索引的字段列表。

        Raises:
            Exception: 集合中不存在该索引。
        """
        cache_key = f"{coll_name}:{index_name}"

        if cache_key in self.__index__cached:
            return self.__index__cached[cache_key]

        index = self.get_index(coll_name)
        index_detail = index.get(index_name)
        if not index_detail:
            errmsg = f"not found index {index_name} in collection {coll_name}"
            raise Exception(errmsg)

        index_keys = [val[0] for val in index_detail.get("key")]
        self.__index__cached[cache_key] = index_keys
        return index_keys

    def __get_update_condition(
        self, coll_name: str, data: dict[str, Any], duplicate_errmsg: str
    ) -> dict[str, Any]:
        """根据索引冲突的报错信息获取更新条件。

        Args:
            coll_name: 集合名。
            data: 数据，如 {"a": 1, "b": "你好", "c": "嘻嘻"}。
            duplicate_errmsg: 索引冲突的报错信息，如 E11000 duplicate key error
                collection: feapder.test index: a_1_b_1 dup key: { : 1, : "你好" }

        Returns:
            由索引字段组成的条件，如 {"a": 1, "b": "你好"}。
        """
        match = re.search(r"index: (\w+)", duplicate_errmsg)
        if match is None:
            raise ValueError(f"无法从索引冲突信息中解析索引名: {duplicate_errmsg}")
        index_name = match.group(1)
        index_keys = self.get_index_key(coll_name, index_name)

        return {key: data.get(key) for key in index_keys}

    def __getattr__(self, name: str) -> Any:  # noqa: ANN401 透传数据库对象的任意属性
        """把未定义的属性透传给数据库对象。

        Args:
            name: 属性名。

        Returns:
            数据库对象的同名属性。
        """
        return getattr(self.db, name)


if __name__ == "__main__":
    update_data_list = [{"_id": "1", "status": 1}, {"_id": "2", "status": 1}]
    mongo = MongoDB()
    updated_count = mongo.update_batch("your_table_name", update_data_list, "_id")
    print(f"Updated {updated_count} documents.")

    id_list = ["1", "2"]
    result = mongo.update_many(
        "your_table_name", {"status": 1}, {"_id": {"$in": id_list}}
    )
