"""Partitioned, durable, append-only log (a miniature Kafka-style commit log).

Design notes
------------
* Records are routed to a partition by a stable hash of ``tenant:key`` so all
  events for one entity are totally ordered, while different entities fan out
  across partitions for horizontal parallelism.
* Every append batch goes to a per-partition write-ahead log (JSON lines) and is
  fsync'd before the call returns, so an acknowledged event survives a crash.
  On startup the log is rebuilt by replaying the WALs; a torn final line from a
  crash mid-write is detected and truncated.
* Consumer groups track committed offsets (persisted atomically). Delivery is
  at-least-once; downstream sinks must be idempotent (see ``sink.py``).
* Ingest-side dedupe on ``(tenant, event id)`` makes client retries safe.
* Backpressure: if the slowest consumer group lags more than ``max_lag``
  records, ``append_many`` raises ``Overloaded`` *before* writing anything, and
  the API turns that into a 429 + Retry-After instead of buffering unboundedly.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
from collections import OrderedDict
from pathlib import Path
from typing import Any

Record = dict[str, Any]


class Overloaded(Exception):
    """Raised when consumers are too far behind to accept more data."""


def stable_hash(s: str) -> int:
    return int.from_bytes(hashlib.blake2b(s.encode(), digest_size=8).digest(), "big")


class PartitionedLog:
    def __init__(
        self,
        partitions: int = 8,
        data_dir: str | os.PathLike | None = None,
        *,
        fsync: bool = True,
        max_lag: int = 200_000,
        dedup_capacity: int = 1_000_000,
    ) -> None:
        self.n = partitions
        self.max_lag = max_lag
        self._fsync = fsync
        self._parts: list[list[Record]] = [[] for _ in range(partitions)]
        self._commits: dict[str, list[int]] = {}
        self._seen: OrderedDict[tuple[str, str], None] = OrderedDict()
        self._dedup_capacity = dedup_capacity
        self._lock = asyncio.Lock()
        self._cond = asyncio.Condition()
        self._version = 0
        self._dir = Path(data_dir) if data_dir else None
        self._wal: list[Any] = [None] * partitions
        if self._dir:
            self._dir.mkdir(parents=True, exist_ok=True)
            self._recover()

    # ------------------------------------------------------------------ routing
    def partition_for(self, tenant: str, key: str) -> int:
        return stable_hash(f"{tenant}:{key}") % self.n

    # ----------------------------------------------------------------- recovery
    def _recover(self) -> None:
        assert self._dir
        for p in range(self.n):
            path = self._dir / f"p{p}.wal"
            good = 0
            if path.exists():
                with open(path, "rb") as f:
                    for line in f:
                        try:
                            rec = json.loads(line)
                        except json.JSONDecodeError:
                            break  # torn write at the tail; drop it
                        if not line.endswith(b"\n"):
                            break
                        self._parts[p].append(rec)
                        self._remember((rec["tenant"], rec["id"]))
                        good += len(line)
                if good != path.stat().st_size:
                    with open(path, "r+b") as f:
                        f.truncate(good)
            self._wal[p] = open(path, "ab")
        cpath = self._dir / "commits.json"
        if cpath.exists():
            self._commits = json.loads(cpath.read_text())

    def _remember(self, k: tuple[str, str]) -> bool:
        """Return True if k was already seen."""
        if k in self._seen:
            self._seen.move_to_end(k)
            return True
        self._seen[k] = None
        if len(self._seen) > self._dedup_capacity:
            self._seen.popitem(last=False)
        return False

    # ------------------------------------------------------------------- append
    async def append_many(self, records: list[Record]) -> tuple[int, int]:
        """Append records. Returns ``(accepted, duplicates)``."""
        async with self._lock:
            if self._lag_total_worst() > self.max_lag:
                raise Overloaded("consumers are behind")
            touched: set[int] = set()
            accepted = dups = 0
            for rec in records:
                if self._remember((rec["tenant"], rec["id"])):
                    dups += 1
                    continue
                p = self.partition_for(rec["tenant"], rec["key"])
                self._parts[p].append(rec)
                if self._dir:
                    self._wal[p].write(json.dumps(rec, separators=(",", ":")).encode() + b"\n")
                touched.add(p)
                accepted += 1
            if self._dir and touched:
                for p in touched:
                    self._wal[p].flush()
                if self._fsync:
                    await asyncio.to_thread(self._fsync_all, touched)
        if accepted:
            async with self._cond:
                self._version += 1
                self._cond.notify_all()
        return accepted, dups

    def _fsync_all(self, parts: set[int]) -> None:
        for p in parts:
            os.fsync(self._wal[p].fileno())

    # --------------------------------------------------------------------- read
    def head(self, partition: int) -> int:
        return len(self._parts[partition])

    def read(self, partition: int, offset: int, limit: int) -> list[Record]:
        return self._parts[partition][offset : offset + limit]

    @property
    def version(self) -> int:
        return self._version

    async def wait_for_change(self, seen_version: int, timeout: float) -> None:
        """Block until something is appended after ``seen_version`` (no lost wakeups)."""
        async with self._cond:
            if self._version != seen_version:
                return
            try:
                await asyncio.wait_for(self._cond.wait(), timeout)
            except asyncio.TimeoutError:
                pass

    # ------------------------------------------------------------ consumer state
    def committed(self, group: str, partition: int) -> int:
        return self._commits.setdefault(group, [0] * self.n)[partition]

    def commit(self, group: str, partition: int, offset: int) -> None:
        self._commits.setdefault(group, [0] * self.n)[partition] = offset
        if self._dir:
            tmp = self._dir / "commits.json.tmp"
            tmp.write_text(json.dumps(self._commits))
            os.replace(tmp, self._dir / "commits.json")  # atomic on POSIX

    def lag(self, group: str) -> list[int]:
        c = self._commits.setdefault(group, [0] * self.n)
        return [self.head(p) - c[p] for p in range(self.n)]

    def _lag_total_worst(self) -> int:
        if not self._commits:
            return 0
        return max(sum(self.lag(g)) for g in list(self._commits))

    def close(self) -> None:
        for f in self._wal:
            if f:
                f.close()
