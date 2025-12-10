import ssl

import aiosmtplib
import logging
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart

import certifi

from mail.exception import EmailConnectionError, EmailSendError
from settings import settings, SMTPSettings


class AsyncEmailSession:
    """Асинхронный сервис для отправки писем (например, при регистрации)."""

    def __init__(self, smtp_settings: SMTPSettings) -> None:
        self._smtp_settings = smtp_settings
        self.ssl_context = ssl.create_default_context(cafile=certifi.where())

        self._logger = logging.getLogger(__name__)

    @staticmethod
    def _build_message(
        to: str, subject: str, body: str, from_addr: str
    ) -> MIMEMultipart:
        """Создаёт MIME-сообщение в HTML-формате."""
        msg = MIMEMultipart()
        msg["From"] = from_addr
        msg["To"] = to
        msg["Subject"] = subject
        msg.attach(MIMEText(body, "html"))
        return msg

    async def send_email(self, to: str, subject: str, body: str) -> None:
        """Отправляет письмо пользователю"""

        self._logger.debug("preparing to send an email")  # , to=to, subject=subject)

        message = self._build_message(
            to=to,
            subject=subject,
            body=body,
            from_addr=self._smtp_settings.from_addr,
        )

        try:
            await aiosmtplib.send(
                message,
                hostname=self._smtp_settings.host,
                port=self._smtp_settings.port,
                username=self._smtp_settings.user,
                password=self._smtp_settings.password,
                use_tls=False,  # ИЗМЕНИТЕ: для порта 465 используйте use_tls=False
                tls_context=self.ssl_context,
                timeout=30.0,  # Увеличьте таймаут
            )

            self._logger.info("email sent successfully")  # , to=to, subject=subject)

        except aiosmtplib.errors.SMTPConnectError as e:
            self._logger.error("SMTP Server Connection Error")  # , error=str(e))
            raise EmailConnectionError("Не удалось подключиться к SMTP-серверу") from e

        except aiosmtplib.errors.SMTPException as e:
            self._logger.error("error when sending an email")  # , error=str(e))
            raise EmailSendError(f"Ошибка при отправке письма пользователю {to}") from e

        except Exception as e:
            self._logger.error("unexpected error when sending an email")  # , to=to)
            raise EmailSendError("Внутренняя ошибка при отправке письма") from e


email_session = AsyncEmailSession(settings)
