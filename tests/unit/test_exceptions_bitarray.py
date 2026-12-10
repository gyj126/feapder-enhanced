import builtins
import sys

import pytest

from feapder.dedup.bitarray import MemoryBitArray


def test_missing_bitarray_chains_import_error(monkeypatch):
    monkeypatch.setitem(sys.modules, "bitarray", None)

    with pytest.raises(Exception, match="feapder完整版") as exc_info:
        MemoryBitArray(8)

    assert isinstance(exc_info.value.__cause__, ImportError)


def test_unexpected_import_error_propagates(monkeypatch):
    real_import = builtins.__import__

    def fake_import(name, *args, **kwargs):
        if name == "bitarray":
            raise RuntimeError("broken install")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", fake_import)

    with pytest.raises(RuntimeError, match="broken install"):
        MemoryBitArray(8)
