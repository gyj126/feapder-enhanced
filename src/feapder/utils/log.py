"""日志配置：按 setting 创建 logger，并提供全局的 log 对象。

Created on 2018-12-08 16:50
@author: Boris
@email: boris_liu@foxmail.com
"""

from __future__ import annotations

import logging
import os
import sys
from collections.abc import Callable
from logging.handlers import BaseRotatingHandler
from types import TracebackType
from typing import Any

import loguru
from better_exceptions import format_exception

import feapder.setting as setting


class InterceptHandler(logging.Handler):
    """把标准库 logging 的记录转交给 loguru 输出，以获得彩色日志。"""

    def emit(self, record: logging.LogRecord) -> None:
        """把日志记录交给 loguru 输出。"""
        # Retrieve context where the logging call occurred, this happens to be in the
        # 6th frame upward
        logger_opt = loguru.logger.opt(depth=6, exception=record.exc_info)
        logger_opt.log(record.levelname, record.getMessage())


# 重写 RotatingFileHandler 自定义log的文件名
# 原来 xxx.log xxx.log.1 xxx.log.2 xxx.log.3 文件由近及远
# 现在 xxx.log xxx1.log xxx2.log 文件由近及远，
# backup_count 是 2 位数时编号为 01 02 03，3 位数时为 001 002 ...
class RotatingFileHandler(BaseRotatingHandler):
    """按大小轮转的日志文件处理器，备份文件编号插在扩展名之前。"""

    def __init__(
        self,
        filename: str,
        mode: str = "a",
        max_bytes: int = 0,
        backup_count: int = 0,
        encoding: str | None = None,
        delay: bool = False,
    ) -> None:
        """初始化处理器。

        Args:
            filename: 日志文件路径。
            mode: 文件打开模式。
            max_bytes: 单个日志文件的最大字节数，为 0 时不轮转。
            backup_count: 保留的备份文件数量。
            encoding: 文件编码。
            delay: 是否推迟到第一次写入时才打开文件。
        """
        BaseRotatingHandler.__init__(self, filename, mode, encoding, delay)
        self.max_bytes = max_bytes
        self.backup_count = backup_count
        self.placeholder = str(len(str(backup_count)))

    def doRollover(self) -> None:
        """关闭当前文件，依次后移备份编号，并打开新的日志文件。"""
        if self.stream:
            self.stream.close()
            self.stream = None
        if self.backup_count > 0:
            for i in range(self.backup_count - 1, 0, -1):
                sfn = ("%0" + self.placeholder + "d.") % i  # '%2d.'%i -> 02
                sfn = sfn.join(self.baseFilename.split("."))
                # sfn = "%d_%s" % (i, self.baseFilename)
                # dfn = "%d_%s" % (i + 1, self.baseFilename)
                dfn = ("%0" + self.placeholder + "d.") % (i + 1)
                dfn = dfn.join(self.baseFilename.split("."))
                if os.path.exists(sfn):
                    # print "%s -> %s" % (sfn, dfn)
                    if os.path.exists(dfn):
                        os.remove(dfn)
                    os.rename(sfn, dfn)
            dfn = (("%0" + self.placeholder + "d.") % 1).join(
                self.baseFilename.split(".")
            )
            if os.path.exists(dfn):
                os.remove(dfn)
            # Issue 18940: A file may not have been created if delay is True.
            if os.path.exists(self.baseFilename):
                os.rename(self.baseFilename, dfn)
        if not self.delay:
            self.stream = self._open()

    def shouldRollover(self, record: logging.LogRecord) -> int:
        """写入该记录后超过 max_bytes 时返回 1，否则返回 0。"""
        if self.stream is None:  # delay was set...
            self.stream = self._open()
        if self.max_bytes > 0:  # are we rolling over?
            msg = f"{self.format(record)}\n"
            self.stream.seek(0, 2)  # due to non-posix-compliant Windows feature
            if self.stream.tell() + len(msg) >= self.max_bytes:
                return 1
        return 0


def get_logger(
    name: str | None = None,
    path: str | None = None,
    log_level: str | int | None = None,
    is_write_to_console: bool | None = None,
    is_write_to_file: bool | None = None,
    color: bool | None = None,
    mode: str | None = None,
    max_bytes: int | None = None,
    backup_count: int | None = None,
    encoding: str | None = None,
) -> logging.Logger:
    """按参数创建 logger，未传的参数使用 setting 中的最新值。

    Args:
        name: logger 名称，传入路径时取文件名。
        path: 日志文件路径，如 ``D://xxx.log``。
        log_level: 日志级别，CRITICAL / ERROR / WARNING / INFO / DEBUG。
        is_write_to_console: 是否输出到控制台。
        is_write_to_file: 是否写入文件。
        color: 控制台输出是否带颜色。
        mode: 写文件模式。
        max_bytes: 单个日志文件的最大字节数。
        backup_count: 日志文件保留数量。
        encoding: 日志文件编码。

    Returns:
        配置好处理器的 logger，同类处理器不会重复添加。
    """
    # 加载setting里最新的值
    name = name or setting.LOG_NAME
    path = path or setting.LOG_PATH
    log_level = log_level or setting.LOG_LEVEL
    is_write_to_console = (
        is_write_to_console
        if is_write_to_console is not None
        else setting.LOG_IS_WRITE_TO_CONSOLE
    )
    is_write_to_file = (
        is_write_to_file
        if is_write_to_file is not None
        else setting.LOG_IS_WRITE_TO_FILE
    )
    color = color if color is not None else setting.LOG_COLOR
    mode = mode or setting.LOG_MODE
    max_bytes = max_bytes or setting.LOG_MAX_BYTES
    backup_count = backup_count or setting.LOG_BACKUP_COUNT
    encoding = encoding or setting.LOG_ENCODING

    # logger 配置
    name = name.split(os.sep)[-1].split(".")[0]  # 取文件名

    logger = logging.getLogger(name)
    logger.setLevel(log_level)

    formatter = logging.Formatter(setting.LOG_FORMAT)
    if setting.PRINT_EXCEPTION_DETAILS:

        def _format_exception(
            exc_info: tuple[type[BaseException], BaseException, TracebackType | None]
            | tuple[None, None, None],
        ) -> str:
            return str(format_exception(*exc_info))

        # 参数名与 Formatter.formatException 的 ei 不同，ty 因此认为不可赋值
        formatter.formatException = _format_exception  # ty: ignore[invalid-assignment]

    # 定义一个RotatingFileHandler，最多备份5个日志文件，每个日志文件最大10M
    if is_write_to_file:
        if path and not os.path.exists(os.path.dirname(path)):
            os.makedirs(os.path.dirname(path))

        rf_handler = RotatingFileHandler(
            path,
            mode=mode,
            max_bytes=max_bytes,
            backup_count=backup_count,
            encoding=encoding,
        )
        rf_handler.setFormatter(formatter)
        logger.addHandler(rf_handler)
    if color and is_write_to_console:
        loguru_handler = InterceptHandler()
        loguru_handler.setFormatter(formatter)
        # logging.basicConfig(handlers=[loguru_handler], level=0)
        logger.addHandler(loguru_handler)
    elif is_write_to_console:
        stream_handler = logging.StreamHandler()
        stream_handler.stream = sys.stdout
        stream_handler.setFormatter(formatter)
        logger.addHandler(stream_handler)

    _handler_list = []
    _handler_name_list = []
    # 检查是否存在重复handler
    for _handler in logger.handlers:
        if str(_handler) not in _handler_name_list:
            _handler_name_list.append(str(_handler))
            _handler_list.append(_handler)
    logger.handlers = _handler_list
    return logger


# logging.disable(logging.DEBUG) # 关闭所有log

# 不让打印log的配置
STOP_LOGS = [
    # ES
    "urllib3.response",
    "urllib3.connection",
    "elasticsearch.trace",
    "requests.packages.urllib3.util",
    "requests.packages.urllib3.util.retry",
    "urllib3.util",
    "requests.packages.urllib3.response",
    "requests.packages.urllib3.contrib.pyopenssl",
    "requests.packages",
    "urllib3.util.retry",
    "requests.packages.urllib3.contrib",
    "requests.packages.urllib3.connectionpool",
    "requests.packages.urllib3.poolmanager",
    "urllib3.connectionpool",
    "requests.packages.urllib3.connection",
    "elasticsearch",
    "log_request_fail",
    # requests
    "requests",
    "selenium.webdriver.remote.remote_connection",
    "selenium.webdriver.remote",
    "selenium.webdriver",
    "selenium",
    # markdown
    "MARKDOWN",
    "build_extension",
    # newspaper
    "calculate_area",
    "largest_image_url",
    "newspaper.images",
    "newspaper",
    "Importing",
    "PIL",
]

# 关闭日志打印
OTHERS_LOG_LEVAL = eval("logging." + setting.OTHERS_LOG_LEVAL)
for STOP_LOG in STOP_LOGS:
    logging.getLogger(STOP_LOG).setLevel(OTHERS_LOG_LEVAL)

# print(logging.Logger.manager.loggerDict) # 取使用debug模块的name

# 日志级别大小关系为：CRITICAL > ERROR > WARNING > INFO > DEBUG


class Log:
    """全局日志对象，第一次使用时才按 setting 创建 logger。

    下面各级别属性在 logger 未创建时会因访问 None 的属性而抛出 AttributeError，
    Python 随即回退到 ``__getattr__`` 完成创建，从而读取到用户 setting 的最新值。
    """

    log: logging.Logger | None = None

    def func(self, log_level: int) -> Callable[..., None]:
        """返回按指定级别输出日志的函数。

        Args:
            log_level: 日志级别数值。

        Returns:
            签名与 ``logger.info`` 相同的日志函数。
        """

        def wrapper(msg: object, *args: Any, **kwargs: Any) -> None:
            if self.isEnabledFor(log_level):
                self._log(log_level, msg, args, **kwargs)

        return wrapper

    def __getattr__(self, name: str) -> Any:  # noqa: ANN401 动态代理到 logger
        """创建 logger（如尚未创建），并返回其同名属性。"""
        if self.__class__.log is None:
            self.__class__.log = get_logger()
        return getattr(self.__class__.log, name)

    def _level(self, name: str) -> Callable[..., None]:
        """返回指定级别的日志函数；logger 未创建时走 __getattr__ 完成初始化。"""
        logger = self.__class__.log
        if logger is None:
            return self.__getattr__(name)
        return getattr(logger, name)

    @property
    def debug(self) -> Callable[..., None]:
        """DEBUG 级别的日志函数。"""
        return self._level("debug")

    @property
    def info(self) -> Callable[..., None]:
        """INFO 级别的日志函数。"""
        return self._level("info")

    @property
    def success(self) -> Callable[..., None]:
        """SUCCESS 级别（INFO + 1）的日志函数。"""
        log_level = logging.INFO + 1
        logging.addLevelName(log_level, "success".upper())
        return self.func(log_level)

    @property
    def warning(self) -> Callable[..., None]:
        """WARNING 级别的日志函数。"""
        return self._level("warning")

    @property
    def exception(self) -> Callable[..., None]:
        """EXCEPTION 级别的日志函数。"""
        return self._level("exception")

    @property
    def error(self) -> Callable[..., None]:
        """ERROR 级别的日志函数。"""
        return self._level("error")

    @property
    def critical(self) -> Callable[..., None]:
        """CRITICAL 级别的日志函数。"""
        return self._level("critical")


log = Log()
