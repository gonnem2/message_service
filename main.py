import asyncio
import hashlib
import json
import logging
import os
from aiokafka import AIOKafkaConsumer

from mail.session import email_session
from redis_service.session import RedisService

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)
redis_service = RedisService()


class EmailConsumer:
    def __init__(self):
        kafka_broker = os.getenv("KAFKA_BROKER", "localhost:9092")

        self.consumer = AIOKafkaConsumer(
            "email-events",
            bootstrap_servers=kafka_broker,
            group_id="email-service-group",
            value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            auto_offset_reset="earliest",
            enable_auto_commit=True,
        )

    def _get_fingerprint(self, message: dict):
        """Получаем хэш сообщения для организации атомарности отправки сообщений"""
        normalized = json.dumps(message, sort_keys=True, separators=(",", ":"))
        return hashlib.md5(normalized.encode()).hexdigest()


    async def start_consuming(self):
        await self.consumer.start()
        logger.info("Email Consumer started")

        try:
            async for message in self.consumer:
                await self.process_message(message.value)

        except Exception as e:
            logger.error(f"Consumer error: {e}")

        finally:
            await self.consumer.stop()

    async def send_message(self, action: str, data: dict):
        if action == "send_verification":
            await self.send_verification_email(data)

        elif action == "welcome_email":
            await self.send_welcome_email(data)
        else:
            logger.warning(f"Unknown action: {action}")
            return

    async def process_message(self, data: dict):
        logger.info(f"Received message: {data}")

        action = data.get("action")
        fingerprint = self._get_fingerprint(data)
        lock_key = f"email:lock:{fingerprint}"
        status_key = f"email:status:{fingerprint}"

        # 1. Пытаемся захватить блокировку (атомарно!)
        lock_acquired = await redis_service.acquire_lock(
            lock_key,
            "processing",
            ttl=300
        )

        if not lock_acquired:
            # Проверяем, может уже обработано?
            current_status = await redis_service.get(status_key)
            if current_status == "processed":
                logger.info(f"Сообщение уже обработано: {fingerprint}")
                return
            else:
                # Кто-то другой обрабатывает сейчас
                logger.info(f"Сообщение в обработке, ждем: {fingerprint}")
                await asyncio.sleep(0.5)
                return await self.process_message(data)

        try:
            # 2. Двойная проверка под блокировкой
            current_status = await redis_service.get(status_key)
            if current_status == "processed":
                logger.info(f"Сообщение уже обработано: {fingerprint}")
                return

            # 3. Отправляем email
            await self.send_message(action, data)

            # 4. Сохраняем статус
            await redis_service.set(status_key, "processed", ttl=86400)

        except Exception as e:
            logger.error(f"Ошибка: {e}")
            raise
        finally:
            # 5. Всегда освобождаем блокировку
            await redis_service.release_lock(lock_key)



    async def send_verification_email(self, data: dict):
        email = data["email"]
        token = data["verification_token"]
        full_name = data.get("full_name", "User")

        subject = "Verify your account"
        body = f"""
        <h3>Hello, {full_name}!</h3>
        <p>Thank you for registering.</p>
        <p>Your verification link:</p>
        <b>{token}</b>
        """

        logger.info(f"Sending verification email to {email}")
        await email_session.send_email(to=email, subject=subject, body=body)
        logger.info(f"Send verification email to {email}")

    async def send_welcome_email(self, data: dict):
        email = data["email"]
        full_name = data.get("full_name", "User")

        subject = "Welcome to our platform"
        body = f"""
        <h2>Welcome, {full_name}!</h2>
        <p>Your account has been successfully verified.</p>
        """

        logger.info(f"Sending welcome email to {email}")

        await email_session.send_email(to=email, subject=subject, body=body)
        logger.info(f"Send welcome email to {email}")


async def main():
    consumer = EmailConsumer()
    await consumer.start_consuming()


if __name__ == "__main__":
    asyncio.run(main())
