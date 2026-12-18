"""Async client SDK: buffered batching, bounded memory, retries with idempotency.

* ``track`` enqueues into a bounded queue, so a slow or down server applies
  backpressure to the *caller* instead of growing memory without limit.
* Batches flush on size or time, whichever comes first.
* Each event gets a client-generated id up front; retries resend the same ids
  and the server dedupes, giving safe at-least-once -> effectively-once ingest.
* 429/5xx/network errors retry with full-jitter backoff and honour Retry-After.
"""
from __future__ import annotations

import asyncio
import random
import time
import uuid
from typing import Any, Callable

import httpx


class PulseClient:
    def __init__(
        self,
        base_url: str,
        api_key: str,
        *,
        batch_size: int = 500,
        flush_interval: float = 0.2,
        max_retries: int = 6,
        max_buffer: int = 10_000,
        on_error: Callable[[list[dict], Exception], None] | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._http = httpx.AsyncClient(base_url=base_url, headers={"X-API-Key": api_key}, timeout=10, transport=transport)
        self._q: asyncio.Queue[dict] = asyncio.Queue(maxsize=max_buffer)
        self._batch_size, self._interval, self._max_retries = batch_size, flush_interval, max_retries
        self._on_error = on_error
        self._task: asyncio.Task | None = None
        self.sent = 0
        self.failed = 0

    async def __aenter__(self) -> "PulseClient":
        self._task = asyncio.create_task(self._worker())
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self.close()

    async def track(self, type: str, key: str, payload: dict[str, Any] | None = None, *, id: str | None = None, ts: float | None = None) -> str:
        ev = {"id": id or uuid.uuid4().hex, "type": type, "key": key, "ts": ts if ts is not None else time.time(), "payload": payload or {}}
        await self._q.put(ev)  # blocks when buffer is full -> backpressure
        return ev["id"]

    async def flush(self) -> None:
        await self._q.join()

    async def close(self) -> None:
        await self.flush()
        if self._task:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
        await self._http.aclose()

    async def _worker(self) -> None:
        while True:
            batch = [await self._q.get()]
            deadline = time.monotonic() + self._interval
            while len(batch) < self._batch_size:
                timeout = deadline - time.monotonic()
                if timeout <= 0:
                    break
                try:
                    batch.append(await asyncio.wait_for(self._q.get(), timeout))
                except asyncio.TimeoutError:
                    break
            try:
                await self._send(batch)
                self.sent += len(batch)
            except Exception as exc:  # noqa: BLE001
                self.failed += len(batch)
                if self._on_error:
                    self._on_error(batch, exc)
            finally:
                for _ in batch:
                    self._q.task_done()

    async def _send(self, batch: list[dict]) -> None:
        last: Exception | None = None
        for attempt in range(self._max_retries):
            delay = random.uniform(0, min(5.0, 0.1 * 2**attempt))
            try:
                r = await self._http.post("/v1/events", json={"events": batch})
                if r.status_code < 300:
                    return
                if r.status_code not in (429, 500, 502, 503, 504):
                    raise httpx.HTTPStatusError(f"non-retryable {r.status_code}: {r.text}", request=r.request, response=r)
                delay = max(delay, float(r.headers.get("Retry-After", 0)))
                last = RuntimeError(f"HTTP {r.status_code}")
            except (httpx.TransportError, asyncio.TimeoutError) as exc:
                last = exc
            await asyncio.sleep(delay)
        raise RuntimeError(f"gave up after {self._max_retries} attempts") from last
