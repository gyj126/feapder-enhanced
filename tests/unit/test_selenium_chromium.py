from unittest.mock import Mock

import pytest

from feapder.utils.webdriver.selenium_driver import SeleniumDriver


def make_driver(tmp_path, **overrides):
    driver = object.__new__(SeleniumDriver)
    driver._kwargs = overrides.pop("kwargs", {})
    driver._executable_path = None
    driver._auto_install_driver = False
    driver._proxy = "http://127.0.0.1:8888"
    driver._user_agent = "test-agent"
    driver._load_images = True
    driver._headless = True
    driver._window_size = (1024, 768)
    driver._download_path = str(tmp_path / "downloads")
    driver._custom_argument = ["--lang=zh-CN"]
    driver._use_stealth_js = True
    driver._xhr_url_regexes = ["/api/"]
    for key, value in overrides.items():
        setattr(driver, f"_{key}", value)
    return driver


def capture(driver):
    captured = {}
    browser = Mock()

    def create_driver(driver_cls, options, service):
        captured["driver_cls"] = driver_cls
        captured["options"] = options
        captured["service"] = service
        return browser

    driver.create_driver = create_driver
    driver.build_service = Mock(return_value=None)
    return captured, browser


@pytest.mark.parametrize("method", ["chrome_driver", "edge_driver"])
def test_chromium_options(tmp_path, method):
    driver = make_driver(tmp_path, kwargs={"desired_capabilities": {"foo": "bar"}})
    captured, _browser = capture(driver)

    getattr(driver, method)()

    options = captured["options"]
    assert options.arguments == [
        "--no-sandbox",
        "--proxy-server=http://127.0.0.1:8888",
        "user-agent=test-agent",
        "--headless",
        "--disable-gpu",
        "--window-size=1024,768",
        "--lang=zh-CN",
    ]
    assert options.experimental_options["excludeSwitches"] == ["enable-automation"]
    assert options.experimental_options["useAutomationExtension"] is False
    assert options.experimental_options["prefs"] == {
        "download.prompt_for_download": False,
        "download.default_directory": str(tmp_path / "downloads"),
    }
    assert options.capabilities["foo"] == "bar"
    assert (tmp_path / "downloads").is_dir()


@pytest.mark.parametrize("method", ["chrome_driver", "edge_driver"])
def test_chromium_cdp_scripts(tmp_path, method):
    driver = make_driver(tmp_path)
    _captured, browser = capture(driver)

    getattr(driver, method)()

    commands = [call.args for call in browser.execute_cdp_cmd.call_args_list]
    assert [name for name, _params in commands] == [
        "Page.addScriptToEvaluateOnNewDocument",
        "Page.addScriptToEvaluateOnNewDocument",
        "Page.addScriptToEvaluateOnNewDocument",
        "Page.setDownloadBehavior",
    ]
    assert commands[2][1] == {"source": "window.__urlRegexes = ['/api/']"}
    assert commands[3][1] == {
        "behavior": "allow",
        "downloadPath": str(tmp_path / "downloads"),
    }


@pytest.mark.parametrize("method", ["chrome_driver", "edge_driver"])
def test_chromium_minimal_options(tmp_path, method):
    driver = make_driver(
        tmp_path,
        proxy=None,
        user_agent=None,
        load_images=False,
        headless=False,
        window_size=None,
        download_path=None,
        custom_argument=None,
        use_stealth_js=False,
        xhr_url_regexes=None,
    )
    captured, browser = capture(driver)

    getattr(driver, method)()

    options = captured["options"]
    assert options.arguments == ["--no-sandbox"]
    assert options.experimental_options["prefs"] == {
        "profile.managed_default_content_settings.images": 2
    }
    browser.execute_cdp_cmd.assert_not_called()


def test_chrome_uses_driver_manager_but_edge_does_not(tmp_path):
    from webdriver_manager.chrome import ChromeDriverManager

    chrome = make_driver(tmp_path)
    capture(chrome)
    chrome.chrome_driver()
    edge = make_driver(tmp_path)
    capture(edge)
    edge.edge_driver()

    assert chrome.build_service.call_args.args[1] is ChromeDriverManager
    assert len(edge.build_service.call_args.args) == 1


def test_quit_closes_underlying_browser(tmp_path):
    driver = make_driver(tmp_path)
    driver.driver = Mock()

    driver.quit()

    driver.driver.quit.assert_called_once_with()


def test_xhr_json_returns_none_when_not_intercepted(tmp_path):
    driver = make_driver(tmp_path)
    driver.xhr_response = Mock(return_value=None)

    assert driver.xhr_json("/api/") is None
