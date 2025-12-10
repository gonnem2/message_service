import hashlib

from redis.asyncio import Redis

from settings import settings


class RedisService:
	def __init__(self):
		self.redis = Redis(
			host='redis',  # имя сервиса из docker-compose
			port=6379,
			decode_responses=True,
			socket_connect_timeout=5,
			socket_timeout=5,
			max_connections=10
		)
	async def acquire_lock(self, key, value, ttl=300):
		"""
        Атомарная установка блокировки
        SET key value NX EX ttl - атомарная операция в Redis
        """
		result = await self.redis.set(
			key,
			value,
			nx=True,    # Только если не существует
			ex=ttl      # TTL в секундах
		)
		return result is True  # True если установили, False если уже есть

	async def release_lock(self, key):
		"""Освобождение блокировки"""
		await self.redis.delete(key)

	async def get(self, key):
		return await self.redis.get(key)

	async def set(self, key, value, ttl=300):
		return await self.redis.set(key, value, ex=ttl)
