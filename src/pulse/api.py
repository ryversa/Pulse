"""HTTP surface: ingest, query, rollups, SSE tail, metrics."""
from __future__ import annotations

import asyncio
import json
import math
import os
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import JSONResponse, PlainTextResponse, StreamingResponse
from pydantic import BaseModel, Field

from .auth import KeyStore, Principal, TenantLimiter, redact
from .log import Overloaded, PartitionedLog
from .processor import Processor
from .sink import SQLiteSink, WarehouseSink

GROUP = "warehouse"


@dataclass
class Settings:
    partitions: int = int(os.getenv("PULSE_PARTITIONS", "8"))
    data_dir: str | None = os.getenv("PULSE_DATA_DIR")
    db_path: str = os.getenv("PULSE_DB", ":memory:")
    keys: str = os.getenv("PULSE_KEYS", "dev-writer:acme:svc-ingest:writer,dev-admin:acme:alice:admin")
    rate_per_sec: float = float(os.getenv("PULSE_RATE", "50000"))
    burst: float = float(os.getenv("PULSE_BURST", "100000"))
    max_lag: int = int(os.getenv("PULSE_MAX_LAG", "200000"))
    fsync: bool = os.getenv("PULSE_FSYNC", "1") == "1"
    sink: WarehouseSink | None = None


class EventIn(BaseModel):
    id: str = Field(min_length=1, max_length=64)
    type: str = Field(min_length=1, max_length=128)
    key: str = Field(min_length=1, max_length=256)
    ts: float | None = None
    payload: dict[str, Any] = Field(default_factory=dict)


class IngestRequest(BaseModel):
    events: list[EventIn] = Field(min_length=1, max_length=1000)


@dataclass
class Metrics:
    ingested: int = 0
    duplicates: int = 0
    throttled: int = 0
    shed: int = 0
    extra: dict[str, int] = field(default_factory=dict)


def create_app(settings: Settings | None = None) -> FastAPI:
    s = settings or Settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        plog = PartitionedLog(s.partitions, s.data_dir, fsync=s.fsync, max_lag=s.max_lag)
        sink = s.sink or SQLiteSink(s.db_path)
        proc = Processor(plog, GROUP, lambda p, recs: sink.write_batch(recs), on_dead_letter=sink.write_dead_letter)
        proc.start()
        app.state.log, app.state.sink, app.state.proc = plog, sink, proc
        app.state.keys = KeyStore.from_spec(s.keys)
        app.state.limiter = TenantLimiter(s.rate_per_sec, s.burst)
        app.state.metrics = Metrics()
        try:
            yield
        finally:
            await proc.stop()
            plog.close()
            sink.close()

    app = FastAPI(title="Pulse", version="0.1.0", lifespan=lifespan)

    def principal(request: Request, authorization: str | None = Header(default=None), x_api_key: str | None = Header(default=None)) -> Principal:
        token = x_api_key or (authorization[7:] if authorization and authorization.lower().startswith("bearer ") else None)
        p = request.app.state.keys.authenticate(token)
        if p is None:
            raise HTTPException(401, "invalid or missing API key", headers={"WWW-Authenticate": "Bearer"})
        return p

    def require(permission: str):
        def dep(p: Principal = Depends(principal)) -> Principal:
            if not p.can(permission):
                raise HTTPException(403, f"missing permission {permission}")
            return p
        return dep

    @app.get("/healthz")
    async def healthz(request: Request):
        lag = sum(request.app.state.log.lag(GROUP))
        return {"status": "ok", "consumer_lag": lag}

    @app.post("/v1/events", status_code=202)
    async def ingest(body: IngestRequest, request: Request, p: Principal = Depends(require("events:write"))):
        st, m = request.app.state, request.app.state.metrics
        wait = st.limiter.check(p.tenant, len(body.events))
        if wait > 0:
            m.throttled += 1
            raise HTTPException(429, "tenant rate limit exceeded", headers={"Retry-After": str(max(1, math.ceil(wait)))})
        now = time.time()
        records = [
            {"id": e.id, "tenant": p.tenant, "type": e.type, "key": e.key,  # tenant comes from the credential only
             "ts": e.ts if e.ts is not None else now, "ingest_ts": now, "payload": e.payload}
            for e in body.events
        ]
        try:
            accepted, dups = await st.log.append_many(records)
        except Overloaded:
            m.shed += 1
            raise HTTPException(429, "system overloaded, retry later", headers={"Retry-After": "1"})
        m.ingested += accepted
        m.duplicates += dups
        return {"accepted": accepted, "duplicates": dups}

    @app.get("/v1/events")
    async def list_events(request: Request, type: str | None = None, since: float | None = None,
                          limit: int = Query(100, ge=1, le=1000), p: Principal = Depends(require("events:read"))):
        rows = await request.app.state.sink.query_events(p.tenant, type=type, since=since, limit=limit)
        for r in rows:
            r["payload"] = redact(p, r["payload"])
        return {"events": rows}

    @app.get("/v1/aggregates")
    async def aggregates(request: Request, type: str | None = None, p: Principal = Depends(require("aggregates:read"))):
        return {"windows": await request.app.state.sink.query_aggregates(p.tenant, type=type)}

    @app.get("/v1/stream")
    async def stream(request: Request, p: Principal = Depends(require("stream:read"))):
        """Server-Sent Events tail of this tenant's new events (redacted by role)."""
        plog: PartitionedLog = request.app.state.log
        pos = [plog.head(i) for i in range(plog.n)]

        async def gen():
            yield ": connected\n\n"
            while True:
                version = plog.version
                for i in range(plog.n):
                    for rec in plog.read(i, pos[i], 500):
                        pos[i] += 1
                        if rec["tenant"] == p.tenant:
                            out = {**rec, "payload": redact(p, rec["payload"])}
                            out.pop("tenant")
                            yield f"data: {json.dumps(out)}\n\n"
                await plog.wait_for_change(version, 15)
                if plog.version == version:
                    yield ": keepalive\n\n"
        return StreamingResponse(gen(), media_type="text/event-stream", headers={"Cache-Control": "no-cache"})

    @app.get("/metrics", response_class=PlainTextResponse)
    async def metrics(request: Request, p: Principal = Depends(require("metrics:read"))):
        st = request.app.state
        m, proc = st.metrics, st.proc
        lines = [
            f"pulse_ingested_total {m.ingested}", f"pulse_duplicates_total {m.duplicates}",
            f"pulse_throttled_total {m.throttled}", f"pulse_shed_total {m.shed}",
            f"pulse_processed_total {proc.processed}", f"pulse_retries_total {proc.retries}",
            f"pulse_dead_lettered_total {proc.dead_lettered}",
        ]
        lines += [f'pulse_partition_lag{{partition="{i}"}} {v}' for i, v in enumerate(st.log.lag(GROUP))]
        return "\n".join(lines) + "\n"

    return app


app = None  # `uvicorn pulse.api:create_app --factory`
