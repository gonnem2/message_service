from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class SMTPSettings(BaseSettings):
    host: str = Field(
        "smtp.gmail.com",
        alias="SMTP_HOST",
        description="Хост SMTP сервера (например: smtp.gmail.com, smtp.yandex.ru)",
    )
    port: int = Field(
        587, alias="SMTP_PORT", description="Порт SMTP сервера", ge=1, le=65535
    )
    user: str = Field(
        "example@gmail.com",
        alias="SMTP_USER",
        description="Логин/email для аутентификации на SMTP сервере",
    )
    password: str = Field(
        "example111",
        alias="SMTP_PASSWORD",
        description="Пароль или app password (для Gmail используйте app password)",
    )
    from_addr: str = Field(
        "example@gmail.com",
        alias="SMTP_FROM_ADDR",
        description="Email адрес, который будет указан в поле 'От' отправляемых писем",
    )

    redis_host: str = Field(
        "redis",
        alias="REDIS_HOST",
    )

    redis_port: int = Field(
        6379,
        alias="REDIS_PORT",
    )

    model_config = SettingsConfigDict(
        env_file=".env",
        extra="ignore",
    )


settings = SMTPSettings()
