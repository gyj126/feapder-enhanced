from unittest.mock import Mock

import pytest

from feapder.utils import email_sender
from feapder.utils.email_sender import EmailSender


@pytest.fixture
def smtp(monkeypatch):
    client = Mock()
    monkeypatch.setattr(email_sender.smtplib, "SMTP_SSL", Mock(return_value=client))
    return client


def test_context_manager_logs_in_and_quits(smtp):
    with EmailSender("me@163.com", "secret") as sender:
        assert sender.smtp_client is smtp
        smtp.login.assert_called_once_with("me@163.com", "secret")

    smtp.connect.assert_called_once_with("smtp.163.com")
    smtp.quit.assert_called_once_with()


def test_send_delivers_to_each_receiver(smtp):
    sender = EmailSender("me@163.com", "secret")

    assert sender.send(["a@x.com", "b@x.com"], "标题", "内容") is True

    receivers = [c.args[1] for c in smtp.sendmail.call_args_list]
    assert receivers == ["a@x.com", "b@x.com"]
    assert all(c.args[0] == "me@163.com" for c in smtp.sendmail.call_args_list)


def test_send_attaches_file(smtp, tmp_path):
    attachment = tmp_path / "report.txt"
    attachment.write_text("hello")
    sender = EmailSender("me@163.com", "secret")

    sender.send(
        ["a@x.com"], "标题", "<b>内容</b>", content_type="html", filepath=attachment
    )

    message = smtp.sendmail.call_args.args[2]
    assert "report.txt" in message
    assert "text/html" in message
