import zipfile

from feapder.commands.zip import zip as zip_dir


def make_project(tmp_path):
    project = tmp_path / "demo"
    project.mkdir()
    (project / "main.py").write_text("print(1)")
    (project / ".DS_Store").write_text("x")
    return project


def archived_names(zip_path):
    with zipfile.ZipFile(zip_path) as file:
        return sorted(file.namelist())


def test_zip_without_ignore_files(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    project = make_project(tmp_path)
    zip_path = tmp_path / "demo.zip"

    zip_dir(str(project), str(zip_path))

    assert archived_names(zip_path) == ["demo/.DS_Store", "demo/main.py"]


def test_zip_does_not_mutate_ignore_files(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    project = make_project(tmp_path)
    zip_path = tmp_path / "demo.zip"
    ignore_files = [".DS_Store"]

    zip_dir(str(project), str(zip_path), ignore_files=ignore_files)

    assert ignore_files == [".DS_Store"]
    assert archived_names(zip_path) == ["demo/main.py"]
