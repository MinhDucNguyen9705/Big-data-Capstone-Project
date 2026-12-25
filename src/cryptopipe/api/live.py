"""Live prices for every connected browser: Redis pub/sub when it works, Cassandra polling when it does not."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable
from typing import Any

from redis.exceptions import RedisError

from cryptopipe.api.cache import Cache
from cryptopipe.common.logging import get_logger

LOG = get_logger(__name__)
CHANNEL = "live:prices"
SILENCE_S = 5.0  # nothing on the channel for this long: the publisher or Redis is down
POLL_S = 2.0
QUEUE = 20  # messages a slow client may lag behind; older ones are dropped, prices supersede each other

Prices = list[dict[str, Any]]


class Broadcaster:
    def __init__(self, cache: Cache, poll: Callable[[], Awaitable[Prices]], silence_s=SILENCE_S, poll_s=POLL_S):
        self.cache, self.poll = cache, poll
        self.silence_s, self.poll_s = silence_s, poll_s
        self.clients: set[asyncio.Queue] = set()
        self._task: asyncio.Task | None = None

    def start(self) -> None:
        self._task = asyncio.create_task(self._run())

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)

    def subscribe(self) -> asyncio.Queue:
        queue: asyncio.Queue = asyncio.Queue(QUEUE)
        self.clients.add(queue)
        return queue

    def unsubscribe(self, queue: asyncio.Queue) -> None:
        self.clients.discard(queue)

    def send(self, prices: Prices, source: str) -> None:
        message = {"type": "prices", "source": source, "prices": prices}
        for queue in self.clients:
            if queue.full():
                queue.get_nowait()
            queue.put_nowait(message)

    async def _run(self) -> None:
        while True:
            try:
                await self._from_redis()
            except (RedisError, OSError) as exc:
                LOG.warning("live_channel_lost", extra={"error": str(exc)})
            await self._from_cassandra()

    async def _from_redis(self) -> None:
        """Relay the channel; return when it has been silent for too long."""
        if self.cache.redis is None:
            return
        async with self.cache.redis.pubsub(ignore_subscribe_messages=True) as channel:
            await channel.subscribe(CHANNEL)
            last = asyncio.get_running_loop().time()
            while asyncio.get_running_loop().time() - last < self.silence_s:
                message = await channel.get_message(timeout=0.4)
                if message is not None:
                    last = asyncio.get_running_loop().time()
                    self.send(json.loads(message["data"]), "stream")

    async def _from_cassandra(self) -> None:
        """A few polls, then the caller tries Redis again."""
        for _ in range(3):
            if self.clients:
                try:
                    self.send(await self.poll(), "poll")
                except Exception as exc:  # both sources down: keep trying, the page shows the age of its prices
                    LOG.warning("live_poll_failed", extra={"error": str(exc)})
            await asyncio.sleep(self.poll_s)
