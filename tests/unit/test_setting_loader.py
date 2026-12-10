import json
import os
import subprocess
import sys
import textwrap

import pytest

PROBE = textwrap.dedent(
    """
    import json
    import feapder.setting as s
    print(json.dumps({
        "REDIS_KEY": s.REDIS_KEY,
        "SPIDER_THREAD_COUNT": s.SPIDER_THREAD_COUNT,
        "KEEP_ALIVE": s.KEEP_ALIVE,
        "PROJECT_NAME": s.PROJECT_NAME,
        "CUSTOM": getattr(s, "CUSTOM", None),
        "_PRIVATE": getattr(s, "_PRIVATE", None),
    }))
    """
)


def run_probe(cwd, env=None):
    return subprocess.run(
        [sys.executable, "-c", PROBE],
        cwd=cwd,
        capture_output=True,
        text=True,
        env={**os.environ, "PROJECT_NAME": "", **(env or {})},
        check=False,
    )


def load(cwd, env=None):
    result = run_probe(cwd, env)
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout.strip().splitlines()[-1])


def write_setting(directory, content, name="setting.py"):
    (directory / name).write_text(textwrap.dedent(content), encoding="utf-8")


def test_defaults_without_user_setting(tmp_path):
    values = load(tmp_path)

    assert values["REDIS_KEY"] == ""
    assert values["SPIDER_THREAD_COUNT"] == 1


def test_user_setting_overrides_defaults(tmp_path):
    project = tmp_path / "my_project"
    project.mkdir()
    write_setting(
        project,
        """
        REDIS_KEY = "demo"
        SPIDER_THREAD_COUNT = 8
        CUSTOM = {"a": 1}
        _PRIVATE = "hidden"
        """,
    )

    values = load(project)

    assert values["REDIS_KEY"] == "demo"
    assert values["SPIDER_THREAD_COUNT"] == 8
    assert values["CUSTOM"] == {"a": 1}
    assert values["_PRIVATE"] is None
    assert values["PROJECT_NAME"] == "my_project"


def test_user_setting_all_limits_exported_names(tmp_path):
    write_setting(
        tmp_path,
        """
        __all__ = ["REDIS_KEY"]
        REDIS_KEY = "only_this"
        SPIDER_THREAD_COUNT = 99
        """,
    )

    values = load(tmp_path)

    assert values["REDIS_KEY"] == "only_this"
    assert values["SPIDER_THREAD_COUNT"] == 1


def test_explicit_project_name_wins(tmp_path):
    write_setting(tmp_path, 'PROJECT_NAME = "explicit"\n')

    assert load(tmp_path)["PROJECT_NAME"] == "explicit"


@pytest.mark.parametrize(("auto_stop", "keep_alive"), [(True, False), (False, True)])
def test_legacy_auto_stop_setting(tmp_path, auto_stop, keep_alive):
    write_setting(tmp_path, f"AUTO_STOP_WHEN_SPIDER_DONE = {auto_stop}\n")

    assert load(tmp_path)["KEEP_ALIVE"] is keep_alive


def test_keep_alive_untouched_without_legacy_setting(tmp_path):
    write_setting(tmp_path, "KEEP_ALIVE = True\n")

    assert load(tmp_path)["KEEP_ALIVE"] is True


def test_error_in_user_setting_is_raised(tmp_path):
    write_setting(tmp_path, "REDIS_KEY = undefined_name\n")

    result = run_probe(tmp_path)

    assert result.returncode != 0
    assert "NameError" in result.stderr


def test_missing_dependency_in_user_setting_is_raised(tmp_path):
    write_setting(tmp_path, "import not_installed_module_xyz\n")

    result = run_probe(tmp_path)

    assert result.returncode != 0
    assert "not_installed_module_xyz" in result.stderr


def test_settings_module_env_selects_module(tmp_path):
    package = tmp_path / "conf"
    package.mkdir()
    (package / "__init__.py").write_text("")
    write_setting(package, 'REDIS_KEY = "prod"\n', name="prod.py")
    write_setting(tmp_path, 'REDIS_KEY = "default"\n')

    values = load(tmp_path, env={"FEAPDER_SETTINGS_MODULE": "conf.prod"})

    assert values["REDIS_KEY"] == "prod"


def test_missing_settings_module_from_env_is_raised(tmp_path):
    result = run_probe(tmp_path, env={"FEAPDER_SETTINGS_MODULE": "conf.missing"})

    assert result.returncode != 0
    assert "conf" in result.stderr
