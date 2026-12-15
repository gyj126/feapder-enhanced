"""让调试爬虫及其工作线程使用独立的设置副本。"""

from __future__ import annotations

from contextvars import ContextVar
from functools import wraps
from types import ModuleType
from typing import Callable, TypeVar

from typing_extensions import Concatenate, ParamSpec

from feapder import setting

_context: ContextVar[ModuleType] = ContextVar("feapder_settings", default=setting)
current = _context.get
_P = ParamSpec("_P")
_T = TypeVar("_T")


def isolated(
    method: Callable[Concatenate[_T, _P], None],
) -> Callable[Concatenate[_T, _P], None]:
    """初始化调试实例时创建副本，工作线程进入时恢复所属实例的配置。"""

    @wraps(method)
    def scoped(instance: _T, /, *args: _P.args, **kwargs: _P.kwargs) -> None:
        config = getattr(instance, "_runtime_settings", None)
        if config is None and hasattr(instance, "__debug_custom_setting__"):
            config = ModuleType("debug_settings")
            vars(config).update(vars(setting))
            vars(instance)["_runtime_settings"] = config
        token = _context.set(config or current())
        try:
            method(instance, *args, **kwargs)
        finally:
            _context.reset(token)

    return scoped


def debug_key(key: str | None) -> str:
    """显式前缀和配置中的前缀均须追加调试后缀，缺失时禁止清理。"""
    prefix = key or current().REDIS_KEY
    if not prefix:
        raise ValueError("调试爬虫需要指定 redis_key 或 setting.REDIS_KEY")
    return f"{prefix}_debug"
