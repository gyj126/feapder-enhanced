import sys
import zipfile

import pytest

from feapder.commands import zip as zip_command


@pytest.fixture
def project(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    root = tmp_path / "proj"
    for relative in (
        "main.py",
        "setting.py",
        ".DS_Store",
        "spiders/a.py",
        "spiders/a.log",
        "__pycache__/main.pyc",
        ".git/HEAD",
        "data/x.csv",
    ):
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("x", encoding="utf-8")
    return root


def names(zip_path):
    with zipfile.ZipFile(zip_path) as file:
        return sorted(file.namelist())


@pytest.mark.parametrize(
    ("ignore_files", "filename", "expected"),
    [
        ([r"\.log$"], "a.log", True),
        ([r"\.log$"], "a.py", False),
        ([], "a.py", False),
        (["setting", "main"], "main.py", True),
    ],
)
def test_is_ignore_file(ignore_files, filename, expected):
    assert zip_command.is_ignore_file(ignore_files, filename) is expected


def test_zip_with_ignore_rules(project, tmp_path, capsys):
    zip_name = str(tmp_path / "out.zip")
    ignore_files = [".DS_Store", r"\.log$"]

    zip_command.zip(
        str(project),
        zip_name,
        ignore_dirs=["__pycache__", ".git"],
        ignore_files=ignore_files,
    )

    assert names(zip_name) == [
        "proj/data/x.csv",
        "proj/main.py",
        "proj/setting.py",
        "proj/spiders/a.py",
    ]
    assert ignore_files == [".DS_Store", r"\.log$"]
    out = capsys.readouterr().out
    assert out.startswith(f"正在压缩 {project} >> {zip_name}\n")
    assert out.endswith(f"压缩成功 {project} >> {zip_name}\n")


def test_main_default_ignores(project, tmp_path, monkeypatch):
    monkeypatch.setattr(
        sys, "argv", ["feapder zip", "proj", "-i", "setting", "-I", "data"]
    )

    zip_command.main()

    assert names(tmp_path / "proj.zip") == [
        "proj/main.py",
        "proj/spiders/a.log",
        "proj/spiders/a.py",
    ]


def test_main_output_dir(project, tmp_path, monkeypatch):
    out_dir = tmp_path / "dist"
    out_dir.mkdir()
    monkeypatch.setattr(
        sys, "argv", ["feapder zip", "proj", "sub/custom.zip", "-o", str(out_dir)]
    )

    zip_command.main()

    assert "proj/main.py" in names(out_dir / "custom.zip")
