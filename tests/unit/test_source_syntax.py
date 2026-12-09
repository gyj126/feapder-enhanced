import pathlib
import warnings

import pytest

import feapder

SOURCE_FILES = sorted(pathlib.Path(feapder.__file__).parent.rglob("*.py"))


@pytest.mark.parametrize("path", SOURCE_FILES, ids=str)
def test_source_has_no_invalid_escape_sequence(path):
    with warnings.catch_warnings():
        # 非法转义在 Python 3.12+ 报 SyntaxWarning，之前的版本报 DeprecationWarning
        warnings.simplefilter("error", SyntaxWarning)
        warnings.simplefilter("error", DeprecationWarning)
        compile(path.read_text(encoding="utf8"), str(path), "exec")
