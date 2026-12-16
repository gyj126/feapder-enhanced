"""跨解析线程和两个写入线程跟踪同一请求的未完成产物。"""

from __future__ import annotations

from collections.abc import Callable, Generator
from contextlib import AbstractContextManager, contextmanager, nullcontext
from contextvars import ContextVar
from threading import Lock


def _default_scope() -> AbstractContextManager[bool]:
    return nullcontext(True)


class Delivery:
    """每次领取独享一个计数器，解析结束和所有异步写入都完成后才能确认。"""

    def __init__(self, finish: Callable[[Delivery], None]) -> None:
        """解析本身占一个名额，防止第一批先于生成器结束。"""
        self._lock = Lock()
        self._pending = 1
        self._finish = finish
        self.failed = False
        self.commit_scope: Callable[[], AbstractContextManager[bool]] = _default_scope
        self.commits: list[Callable[[], bool]] = []
        self.after_commit: list[Callable[[], object]] = []
        self.callbacks: list[Callable[[], object]] = []

    def register(self) -> None:
        """产物入队前增加计数。"""
        with self._lock:
            self._pending += 1

    def complete(self, *, success: bool = True) -> None:
        """记录写入结果，最后一个完成者在锁外安排确认。"""
        if self._arrive(success=success):
            token = _current.set(None)
            try:
                self._finish(self)
            finally:
                _current.reset(token)

    def _arrive(self, *, success: bool) -> bool:
        with self._lock:
            self.failed |= not success
            self._pending -= 1
            return self._pending == 0

    @property
    def _single_write(self) -> Callable[[], bool] | None:
        if (
            self.failed
            or self.commit_scope is not _default_scope
            or self.callbacks
            or self.after_commit
            or len(self.commits) != 1
        ):
            return None
        return self.commits[0]

    def commit(self) -> None:
        """先提交依赖数据的任务状态，再执行清理。失去所属轮次时跳过副作用。"""
        if self.failed or not (self.commits or self.callbacks or self.after_commit):
            return
        with self.commit_scope() as active:
            if not active:
                return
            for write in self.commits:
                if not write():
                    self.failed = True
                    return
            for callback in self.callbacks:
                callback()
            for acknowledge in self.after_commit:
                acknowledge()

    @contextmanager
    def producing(self) -> Generator[None, None, None]:
        """同步子请求继承外层计数器，生成器意外退出则保留原任务。"""
        token = _current.set(self)
        try:
            yield
        finally:
            _current.reset(token)
        self.complete()


_current: ContextVar[Delivery | None] = ContextVar("feapder_delivery", default=None)
current_delivery = _current.get
