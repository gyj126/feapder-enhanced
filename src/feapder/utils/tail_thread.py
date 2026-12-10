"""主线程等待全部子线程结束后才退出的线程基类。

Created on 2024/3/19 20:00
@author: Boris
@email: boris_liu@foxmail.com
"""

import sys
import threading


class TailThread(threading.Thread):
    """所有子线程结束后，主线程才会退出。"""

    # CPython Thread.__init__ 创建，类型存根未声明。clear 后线程可再次 start。
    _started: threading.Event

    def start(self) -> None:
        """启动线程，并在 Python 3.12+ 上等待其余非守护线程结束。

        解决 Python 3.12 的 ``RuntimeError: cannot join thread before it is started``。
        """
        super().start()

        if sys.version_info.minor >= 12 and sys.version_info.major >= 3:
            for thread in threading.enumerate():
                if (
                    thread.daemon
                    or thread is threading.current_thread()
                    or not thread.is_alive()
                ):
                    continue
                thread.join()
