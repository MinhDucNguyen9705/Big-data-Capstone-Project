"""Redis as a cache and nothing else: with Redis down every call goes to the source and the answer is the same."""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import Awaitable, Callable
from typing import Any

from redis.asyncio import Redis
from redis.exceptions import RedisError

from cryptopipe.api import whales
from cryptopipe.common.logging import get_logger

LOG = get_logger(__name__)
RETRY_AFTER_S = 5  # after an error, do not try Redis again (and pay its timeout) on every request


class Cache:
    def __init__(self, redis: Redis | None):
        self.redis = redis
        self._down_until = 0.0
        self._locks: dict[str, asyncio.Lock] = {}

    @classmethod
    def from_url(cls, url: str) -> Cache:
        if not url:
            return cls(None)
        return cls(Redis.from_url(url, socket_timeout=0.5, socket_connect_timeout=0.5, decode_responses=True))

    @property
    def available(self) -> bool:
        return self.redis is not None and time.monotonic() >= self._down_until

    def _failed(self, exc: Exception) -> None:
        self._down_until = time.monotonic() + RETRY_AFTER_S
        LOG.warning("redis_unavailable", extra={"error": str(exc)})

    async def _get(self, key: str) -> Any | None:
        if not self.available:
            return None
        try:
            raw = await self.redis.get(key)
        except (RedisError, OSError) as exc:
            self._failed(exc)
            return None
        return None if raw is None else json.loads(raw)

    async def _set(self, key: str, value: Any, ttl: float) -> None:
        if not self.available:
            return
        try:
            await self.redis.set(key, json.dumps(value), px=int(ttl * 1000))
        except (RedisError, OSError) as exc:
            self._failed(exc)

    async def live_whales(self) -> tuple[list[dict[str, Any]], int | None]:
        """What the publisher collected since the returned time; None = nothing, the lake alone has to do."""
        if not self.available:
            return [], None
        try:
            since, raw = await asyncio.gather(self.redis.get(whales.SINCE), self.redis.lrange(whales.KEY, 0, -1))
        except (RedisError, OSError) as exc:
            self._failed(exc)
            return [], None
        return [json.loads(r) for r in raw], None if since is None else int(since)

    async def get_or_load(self, key: str, ttl: float, load: Callable[[], Awaitable[Any]]) -> Any:
        """The cached JSON value of `key`, or the result of `load` (then cached for `ttl` seconds).

        One load per key at a time: when an entry expires, a page full of users sends one query, not hundreds.
        """
        key = f"api:v1:{key}"
        hit = await self._get(key)
        if hit is not None:
            return hit["v"]
        lock = self._locks.setdefault(key, asyncio.Lock())
        try:
            async with lock:
                hit = await self._get(key)
                if hit is not None:
                    return hit["v"]
                value = await load()
                await self._set(key, {"v": value}, ttl)
                return value
        finally:
            if not lock.locked():
                self._locks.pop(key, None)

    async def ping(self) -> bool:
        if self.redis is None:
            return False
        try:
            return bool(await self.redis.ping())
        except (RedisError, OSError):
            return False

    async def close(self) -> None:
        if self.redis is not None:
            await self.redis.aclose()
