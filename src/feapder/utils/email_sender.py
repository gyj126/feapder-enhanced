"""基于 SMTP 的邮件发送，用于报警。

Created on 2020/2/19 12:57 PM
@author: Boris
@email: boris_liu@foxmail.com
"""

from __future__ import annotations

import os
import smtplib
from email.header import Header
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from email.utils import formataddr
from types import TracebackType

from feapder.utils.log import log


class EmailSender:
    """通过 SMTP SSL 发送邮件，可作为上下文管理器自动登录与退出。"""

    SENDER = "feapder报警系统"

    def __init__(
        self, username: str, password: str, smtpserver: str = "smtp.163.com"
    ) -> None:
        """初始化发送器。

        Args:
            username: 发件人邮箱账号。
            password: 邮箱授权码。
            smtpserver: SMTP 服务器地址。
        """
        self.username = username
        self.password = password
        self.smtpserver = smtpserver
        self.smtp_client = smtplib.SMTP_SSL(smtpserver)
        self.sender = EmailSender.SENDER

    def __enter__(self) -> EmailSender:
        """登录后返回自身。"""
        self.login()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        """退出 SMTP 会话。"""
        self.quit()

    def quit(self) -> None:
        """退出 SMTP 会话。"""
        self.smtp_client.quit()

    def login(self) -> None:
        """连接 SMTP 服务器并登录。"""
        self.smtp_client.connect(self.smtpserver)
        self.smtp_client.login(self.username, self.password)

    def send(
        self,
        receivers: list[str],
        title: str,
        content: str,
        content_type: str = "plain",
        filepath: str | os.PathLike[str] | None = None,
    ) -> bool:
        """逐个发送邮件给收件人。

        Args:
            receivers: 收件人邮箱列表。
            title: 邮件标题。
            content: 邮件正文。
            content_type: 正文类型，``plain`` 或 ``html``。
            filepath: 附件路径。

        Returns:
            发送成功返回 True；发送失败时 smtplib 抛出异常。
        """
        message = MIMEMultipart()
        # 发件人昵称与发件人邮箱账号
        message["From"] = formataddr((self.sender, self.username))
        message["To"] = ",".join(
            [formataddr((receiver, receiver)) for receiver in receivers]
        )

        # typeshed 只接受 str，运行时 Header 会按 RFC 2047 编码中文标题
        message["Subject"] = Header(title, "utf-8")  # ty: ignore[invalid-assignment]

        message.attach(MIMEText(content, content_type, "utf-8"))

        if filepath:
            with open(filepath, "rb") as file:
                # typeshed 只接受 str，运行时也支持以 bytes 作为附件内容
                attach = MIMEText(file.read(), "base64", "utf-8")  # ty: ignore[invalid-argument-type]
            attach.add_header(
                "content-disposition",
                "attachment",
                filename=("utf-8", "", os.path.basename(filepath)),
            )
            message.attach(attach)

        msg = message.as_string()
        # 此处直接发送多个邮箱有问题，改成一个个发送
        for receiver in receivers:
            log.debug("发送邮件到 %s", receiver)
            self.smtp_client.sendmail(self.username, receiver, msg)
        log.debug("邮件发送成功！！！")
        return True
