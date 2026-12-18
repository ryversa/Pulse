"""Warehouse sink abstraction + a SQLite implementation.

``WarehouseSink`` is the seam where Snowflake / BigQuery / Redshift / Postgres
adapters plug in. The contract that matters is **idempotent, atomic batch
writes**: the processor delivers at-least-once, so replays must not double count.

SQLiteSink achieves exactly-once *effect* by, in a single transaction,
(1) inserting events keyed on ``(tenant, id)`` with ``INSERT OR IGNORE`` and
(2) folding only the rows that were actually new into the per-minute rollups.
A replayed batch inserts nothing, so it adds nothing. A warehouse adapter would
do the same with staging table + ``MERGE``.
"""
from __future__ import annotations

import asyncio
import json
import sqlite3
import threading
import time
from collections import defaultdict
from typing import Any, Protocol

from .log import Record

WINDOW_SECONDS = 60


class WarehouseSink(Protocol):
    async def write_batch(self, records: list[Record]) -> None: ...
    async def write_dead_letter(self, partition: int, record: Record, error: str) -> None: ...
    async def query_events(self, tenant: str, *, type: str | None, since: float | None, limit: int) -> list[dict]: ...
    async def query_aggregates(self, tenant: str, *, type: str | None) -> list[dict]: ...
    def close(self) -> None: ...


SCHEMA = """
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;
CREATE TABLE IF NOT EXISTS events(
  tenant TEXT NOT NULL, id TEXT NOT NULL, type TEXT NOT NULL, key TEXT NOT NULL,
  ts REAL NOT NULL, ingest_ts REAL NOT NULL, payload TEXT NOT NULL,
  PRIMARY KEY(tenant, id)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS events_by_type_ts ON events(tenant, type, ts);
CREATE TABLE IF NOT EXISTS rollups(
  tenant TEXT NOT NULL, type TEXT NOT NULL, window_start INTEGER NOT NULL,
  count INTEGER NOT NULL, value_sum REAL NOT NULL,
  PRIMARY KEY(tenant, type, window_start)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS dead_letters(
  tenant TEXT, id TEXT, partition INTEGER, error TEXT, record TEXT, at REAL);
"""


class SQLiteSink:
    def __init__(self, path: str = ":memory:") -> None:
        self._db = sqlite3.connect(path, check_same_thread=False)
        self._db.executescript(SCHEMA)
        self._lock = threading.Lock()  # single writer; sqlite is the "warehouse" here

    # -- writes ---------------------------------------------------------------
    def _write_batch(self, records: list[Record]) -> None:
        roll: dict[tuple[str, str, int], list[float]] = defaultdict(lambda: [0, 0.0])
        with self._lock, self._db:  # one atomic transaction
            for r in records:
                cur = self._db.execute(
                    "INSERT OR IGNORE INTO events VALUES(?,?,?,?,?,?,?)",
                    (r["tenant"], r["id"], r["type"], r["key"], r["ts"], r["ingest_ts"], json.dumps(r["payload"])),
                )
                if cur.rowcount == 1:  # genuinely new -> contributes to rollups
                    w = int(r["ts"] // WINDOW_SECONDS) * WINDOW_SECONDS
                    agg = roll[(r["tenant"], r["type"], w)]
                    agg[0] += 1
                    v = r["payload"].get("value")
                    agg[1] += float(v) if isinstance(v, (int, float)) and not isinstance(v, bool) else 0.0
            self._db.executemany(
                "INSERT INTO rollups VALUES(?,?,?,?,?) ON CONFLICT(tenant,type,window_start) "
                "DO UPDATE SET count=count+excluded.count, value_sum=value_sum+excluded.value_sum",
                [(t, ty, w, c, s) for (t, ty, w), (c, s) in roll.items()],
            )

    async def write_batch(self, records: list[Record]) -> None:
        await asyncio.to_thread(self._write_batch, records)

    async def write_dead_letter(self, partition: int, record: Record, error: str) -> None:
        def _w() -> None:
            with self._lock, self._db:
                self._db.execute(
                    "INSERT INTO dead_letters VALUES(?,?,?,?,?,?)",
                    (record.get("tenant"), record.get("id"), partition, error, json.dumps(record), time.time()),
                )
        await asyncio.to_thread(_w)

    # -- reads ----------------------------------------------------------------
    def _rows(self, sql: str, args: tuple) -> list[sqlite3.Row]:
        with self._lock:
            cur = self._db.execute(sql, args)
            cols = [c[0] for c in cur.description]
            return [dict(zip(cols, row)) for row in cur.fetchall()]  # type: ignore[misc]

    async def query_events(self, tenant: str, *, type: str | None = None, since: float | None = None, limit: int = 100) -> list[dict]:
        sql, args = "SELECT id,type,key,ts,payload FROM events WHERE tenant=?", [tenant]
        if type:
            sql += " AND type=?"; args.append(type)
        if since is not None:
            sql += " AND ts>=?"; args.append(since)
        sql += " ORDER BY ts DESC LIMIT ?"; args.append(min(limit, 1000))
        rows = await asyncio.to_thread(self._rows, sql, tuple(args))
        for r in rows:
            r["payload"] = json.loads(r["payload"])
        return rows

    async def query_aggregates(self, tenant: str, *, type: str | None = None) -> list[dict]:
        sql, args = "SELECT type,window_start,count,value_sum FROM rollups WHERE tenant=?", [tenant]
        if type:
            sql += " AND type=?"; args.append(type)
        sql += " ORDER BY window_start DESC LIMIT 1000"
        return await asyncio.to_thread(self._rows, sql, tuple(args))

    def count_events(self) -> int:
        return self._rows("SELECT COUNT(*) AS n FROM events", ())[0]["n"]

    def close(self) -> None:
        self._db.close()
