"""解析框架写入 Redis 的字典文本，内部二进制字段仍要求来源可信。"""

from __future__ import annotations

import ast
from typing import Any


def parse_record(raw: str) -> dict[str, Any]:
    """仅接受字典字面量，保留历史 bytes、元组等字段类型。"""
    try:
        record = ast.literal_eval(raw)
    except (ValueError, SyntaxError, TypeError, RecursionError) as error:
        raise ValueError("无效的队列记录") from error
    if not isinstance(record, dict):
        raise ValueError("队列记录必须是字典")
    return record
