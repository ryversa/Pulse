# Pulse

A multi-tenant, real-time event ingestion and processing engine: durable partitioned log, partition-parallel stream processing, idempotent warehouse sink, tenant-scoped access control with field-level redaction, SSE live tail, and an async client SDK.

Built as a backend work sample: Python 3.11+, FastAPI, asyncio, SQLite (stand-in warehouse). **19 tests**, benchmark included.

## Run it

```bash
pip install -e ".[dev]"
pytest -q                        # 19 tests
python bench/bench.py            # throughput / latency
uvicorn pulse.api:create_app --factory --reload
# or: docker build -t pulse . && docker run -p 8000:8000 -v pulse-data:/data pulse
```

```bash
# dev keys: dev-writer (writer) and dev-admin (admin), both tenant "acme"
curl -s -X POST localhost:8000/v1/events -H 'X-API-Key: dev-writer' -H 'content-type: application/json' \
  -d '{"events":[{"id":"e1","type":"signup","key":"user-1","payload":{"email":"a@b.com","value":1}}]}'
curl -s localhost:8000/v1/events -H 'X-API-Key: dev-admin'
curl -s localhost:8000/v1/aggregates -H 'X-API-Key: dev-admin'
curl -N localhost:8000/v1/stream -H 'X-API-Key: dev-admin'        # live tail (SSE)
```

```python
from pulse import PulseClient

async with PulseClient("http://localhost:8000", "dev-writer") as sdk:
    for i in range(100_000):
        await sdk.track("click", f"user-{i % 500}", {"value": 1})   # batched, retried, bounded memory
```

## What this demonstrates

| Job requirement | In this repo |
|---|---|
| Highly available, fault-tolerant backend services | WAL crash recovery, retry/bisect/DLQ, load shedding (`log.py`, `processor.py`) |
| Horizontally scalable, large data volumes | Hash-partitioned log, one consumer task per partition |
| Real-time event processing, low latency | Streaming consumers, SSE tail, p50 ~7-25 ms batch latency (see below) |
| Integrations with enterprise databases / warehouses | `WarehouseSink` protocol with an atomic, idempotent batch contract |
| APIs, reusable components, developer tools | REST API + async SDK with batching, retry, idempotency |
| Complex access control and permissioning | Tenant-bound principals, RBAC, field-level redaction, per-tenant rate limits (`auth.py`) |
| Architectural trade-offs, simple designs | [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) |
| Own it end to end | Dockerfile, CI, tests, metrics, benchmark |

## Benchmark (single process, laptop-class sandbox, 300k events, 8 partitions)

| Configuration | Ingest | End-to-end | Batch latency p50 / p99 |
|---|---|---|---|
| memory log + null sink | ~289k ev/s | ~287k ev/s | 556 / 1032 ms* |
| WAL with fsync per batch + null sink | ~101k ev/s | ~101k ev/s | 7 / 93 ms |
| WAL with fsync per batch + SQLite sink | ~48k ev/s | ~48k ev/s | 25 / 150 ms |

\*The first row has no fsync to pace the producer, so it floods the log and latency measures queueing, not processing. The other rows are the realistic ones. Your numbers will differ; rerun `bench/bench.py`. This measures the engine in-process, not HTTP.

## Layout
```
src/pulse/  log.py  processor.py  sink.py  auth.py  api.py  sdk.py
tests/      log, processor (retry / poison / replay idempotency), auth, API (tenant isolation, SSE, SDK under throttling)
bench/      bench.py
docs/       ARCHITECTURE.md
```
