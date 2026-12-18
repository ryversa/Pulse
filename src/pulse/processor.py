"""Partition-parallel stream processor with retries, poison-pill isolation and a DLQ.

One asyncio task per partition reads batches from the log, hands them to a
handler, and only then commits the offset (at-least-once). Failure handling:

1. Transient failures: retry the whole batch with capped exponential backoff + jitter.
2. Persistent failures: bisect the batch. Sub-batches get a single attempt each,
   so a single poison record is isolated in O(log n) handler calls without
   blocking the other records in the batch.
3. A lone record that still fails (after the full retry budget) is dead-lettered
   and the partition moves on. One bad event never stalls a partition.
"""
from __future__ import annotations

import asyncio
import logging
import random
from dataclasses import dataclass
from typing import Awaitable, Callable

from .log import PartitionedLog, Record

log = logging.getLogger("pulse.processor")

Handler = Callable[[int, list[Record]], Awaitable[None]]
DeadLetter = Callable[[int, Record, str], Awaitable[None]]


@dataclass(frozen=True)
class RetryPolicy:
    max_attempts: int = 5
    base: float = 0.05
    cap: float = 2.0

    def delay(self, attempt: int) -> float:
        # "full jitter": uniform(0, min(cap, base * 2^attempt))
        return random.uniform(0, min(self.cap, self.base * (2**attempt)))


class Processor:
    def __init__(
        self,
        log_: PartitionedLog,
        group: str,
        handler: Handler,
        *,
        on_dead_letter: DeadLetter | None = None,
        batch_size: int = 500,
        retry: RetryPolicy = RetryPolicy(),
        poll_timeout: float = 0.5,
    ) -> None:
        self.log = log_
        self.group = group
        self.handler = handler
        self.on_dead_letter = on_dead_letter
        self.batch_size = batch_size
        self.retry = retry
        self.poll_timeout = poll_timeout
        self.processed = 0
        self.dead_lettered = 0
        self.retries = 0
        self._stop = asyncio.Event()
        self._tasks: list[asyncio.Task] = []

    def start(self) -> None:
        self.log.lag(self.group)  # register group so backpressure accounts for it
        self._tasks = [asyncio.create_task(self._run(p), name=f"proc-{p}") for p in range(self.log.n)]

    async def stop(self) -> None:
        self._stop.set()
        await asyncio.gather(*self._tasks, return_exceptions=True)

    async def drain(self, timeout: float = 30.0) -> None:
        """Wait until every partition is fully consumed (used by tests/bench)."""
        async def _wait() -> None:
            while sum(self.log.lag(self.group)) > 0:
                await asyncio.sleep(0.005)
        await asyncio.wait_for(_wait(), timeout)

    async def _run(self, p: int) -> None:
        while not self._stop.is_set():
            version = self.log.version
            offset = self.log.committed(self.group, p)
            batch = self.log.read(p, offset, self.batch_size)
            if not batch:
                await self.log.wait_for_change(version, self.poll_timeout)
                continue
            await self._deliver(p, batch, self.retry.max_attempts)
            self.log.commit(self.group, p, offset + len(batch))

    async def _deliver(self, p: int, batch: list[Record], attempts: int) -> None:
        for attempt in range(attempts):
            try:
                await self.handler(p, batch)
                self.processed += len(batch)
                return
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - handler errors are arbitrary
                err = f"{type(exc).__name__}: {exc}"
                if attempt + 1 < attempts:
                    self.retries += 1
                    await asyncio.sleep(self.retry.delay(attempt))
        # exhausted
        if len(batch) == 1:
            self.dead_lettered += 1
            log.warning("dead-lettering %s/%s: %s", batch[0]["tenant"], batch[0]["id"], err)
            if self.on_dead_letter:
                await self.on_dead_letter(p, batch[0], err)
            return
        mid = len(batch) // 2
        # Halves get one attempt; a lone survivor gets the full budget again.
        for half in (batch[:mid], batch[mid:]):
            await self._deliver(p, half, 1 if len(half) > 1 else self.retry.max_attempts)
