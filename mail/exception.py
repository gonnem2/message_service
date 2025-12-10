class EmailError(Exception):
    """Базовое исключение для ошибок при работе с почтой."""


class EmailConnectionError(EmailError):
    """Ошибка соединения с SMTP-сервером."""


class EmailSendError(EmailError):
    """Ошибка при попытке отправить письмо."""
