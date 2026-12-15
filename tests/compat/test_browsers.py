"""在隔离环境以真实浏览器验证驱动退出，全程只使用空白页。"""

from __future__ import annotations

import os
import shutil

import pytest

from feapder.utils.webdriver.playwright_driver import PlaywrightDriver
from feapder.utils.webdriver.selenium_driver import SeleniumDriver

pytestmark = pytest.mark.integration


def test_selenium_shutdown():
    driver_path = os.environ.get("CHROMEDRIVER") or shutil.which("chromedriver")
    assert driver_path, "请预装 chromedriver"
    driver = SeleniumDriver(
        headless=True,
        executable_path=driver_path,
        auto_install_driver=False,
        use_stealth_js=False,
        custom_argument=["--disable-background-networking"],
    )
    service = driver.driver.service.process
    try:
        driver.driver.get("about:blank")
        assert driver.driver.current_url == "about:blank"
    finally:
        driver.quit()
    assert service.poll() is not None


def test_playwright_shutdown():
    driver = PlaywrightDriver(
        headless=True,
        executable_path=os.environ.get("CHROME_BINARY"),
        use_stealth_js=False,
    )
    browser = driver.browser
    try:
        driver.page.goto("about:blank")
        assert browser.is_connected()
    finally:
        driver.quit()
    assert not browser.is_connected()
