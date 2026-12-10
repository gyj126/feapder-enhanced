import logging

import pytest

import feapder.setting as setting
from feapder.utils import log as log_module
from feapder.utils.log import Log, RotatingFileHandler, get_logger


def make_record(msg="x" * 20):
    return logging.LogRecord("t", logging.INFO, __file__, 1, msg, None, None)


def test_rotating_file_handler_numbers_backups_by_width(tmp_path):
    path = tmp_path / "spider.log"
    handler = RotatingFileHandler(str(path), max_bytes=30, backup_count=10)
    handler.setFormatter(logging.Formatter("%(message)s"))
    try:
        for _ in range(4):
            handler.emit(make_record())
    finally:
        handler.close()

    names = sorted(p.name for p in tmp_path.iterdir())
    assert names == ["spider.log", "spider01.log", "spider02.log", "spider03.log"]


def test_should_rollover_only_when_exceeding_max_bytes(tmp_path):
    handler = RotatingFileHandler(str(tmp_path / "a.log"), max_bytes=1000)
    try:
        assert not handler.shouldRollover(make_record())
        handler.max_bytes = 5
        assert handler.shouldRollover(make_record())
    finally:
        handler.close()


def test_get_logger_writes_to_file(tmp_path, monkeypatch):
    monkeypatch.setattr(setting, "PRINT_EXCEPTION_DETAILS", False)
    path = tmp_path / "logs" / "demo.log"

    logger = get_logger(
        name="demo_file_logger",
        path=str(path),
        log_level="INFO",
        is_write_to_console=False,
        is_write_to_file=True,
    )
    try:
        logger.info("hello")
        for handler in logger.handlers:
            handler.flush()
        assert "hello" in path.read_text()
    finally:
        for handler in logger.handlers:
            handler.close()
        logger.handlers = []


def test_get_logger_deduplicates_handlers():
    kwargs = {"name": "demo_dedup_logger", "is_write_to_console": True, "color": False}
    logger = get_logger(**kwargs)
    count = len(logger.handlers)

    assert len(get_logger(**kwargs).handlers) == count


@pytest.fixture
def fresh_log(monkeypatch):
    monkeypatch.setattr(Log, "log", None)
    return Log()


def test_log_initializes_lazily_on_first_use(fresh_log, monkeypatch):
    created = logging.getLogger("lazy_log_test")
    monkeypatch.setattr(log_module, "get_logger", lambda: created)

    assert fresh_log.info == created.info
    assert Log.log is created


def test_success_level_is_registered(fresh_log, monkeypatch):
    created = logging.getLogger("lazy_success_test")
    monkeypatch.setattr(log_module, "get_logger", lambda: created)
    messages = []
    monkeypatch.setattr(
        created,
        "_log",
        lambda level, msg, args, **kw: messages.append((level, msg % args)),
    )
    created.setLevel(logging.DEBUG)

    _ = fresh_log.debug  # 触发懒加载
    fresh_log.success("done %s", 1)

    assert messages == [(logging.INFO + 1, "done 1")]
    assert logging.getLevelName(logging.INFO + 1) == "SUCCESS"
