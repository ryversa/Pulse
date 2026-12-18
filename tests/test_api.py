import asyncio
import json

import httpx
import pytest

from pulse.api import Settings, create_app
from pulse.sdk import PulseClient

KEYS = "w-acme:acme:svc:writer,a-acme:acme:ann:analyst,aud-acme:acme:aud:auditor,adm:acme:root:admin,w-glx:globex:svc:writer,a-glx:globex:gus:analyst"


@pytest.fixture
async def env():
    app = create_app(Settings(keys=KEYS, partitions=4, fsync=False))
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        yield app, transport


def http(transport, key):
    return httpx.AsyncClient(transport=transport, base_url="http://t", headers={"X-API-Key": key})


async def settle(app):
    await app.state.proc.drain(5)


async def test_auth_required_and_permissions_enforced(env):
    app, tr = env
    async with http(tr, "bad") as c:
        assert (await c.get("/v1/events")).status_code == 401
    async with http(tr, "a-acme") as c:
        r = await c.post("/v1/events", json={"events": [{"id": "1", "type": "t", "key": "k"}]})
        assert r.status_code == 403  # analysts cannot write


async def test_tenant_isolation_and_pii_redaction(env):
    app, tr = env
    ev = {"id": "1", "type": "signup", "key": "u1", "payload": {"email": "a@b.com", "plan": "pro"}}
    async with http(tr, "w-acme") as w, http(tr, "w-glx") as g:
        assert (await w.post("/v1/events", json={"events": [ev]})).json() == {"accepted": 1, "duplicates": 0}
        # same event id in another tenant is a different event, not a duplicate
        assert (await g.post("/v1/events", json={"events": [{**ev, "payload": {"plan": "free"}}]})).json()["accepted"] == 1
    await settle(app)
    async with http(tr, "a-acme") as c:
        evs = (await c.get("/v1/events")).json()["events"]
        assert len(evs) == 1 and evs[0]["payload"] == {"email": "***", "plan": "pro"}
    async with http(tr, "aud-acme") as c:
        assert (await c.get("/v1/events")).json()["events"][0]["payload"]["email"] == "a@b.com"
    async with http(tr, "a-glx") as c:
        assert [e["payload"] for e in (await c.get("/v1/events")).json()["events"]] == [{"plan": "free"}]


async def test_body_cannot_spoof_tenant(env):
    app, tr = env
    async with http(tr, "w-acme") as c:
        r = await c.post("/v1/events", json={"events": [{"id": "1", "type": "t", "key": "k", "tenant": "globex"}]})
        assert r.status_code == 202
    await settle(app)
    async with http(tr, "a-glx") as c:
        assert (await c.get("/v1/events")).json()["events"] == []


async def test_retry_is_idempotent_end_to_end(env):
    app, tr = env
    body = {"events": [{"id": f"e{i}", "type": "click", "key": "k", "ts": 120, "payload": {"value": 3}} for i in range(10)]}
    async with http(tr, "w-acme") as c:
        assert (await c.post("/v1/events", json=body)).json()["accepted"] == 10
        assert (await c.post("/v1/events", json=body)).json() == {"accepted": 0, "duplicates": 10}
    await settle(app)
    async with http(tr, "a-acme") as c:
        (w,) = (await c.get("/v1/aggregates?type=click")).json()["windows"]
        assert (w["count"], w["value_sum"], w["window_start"]) == (10, 30.0, 120)


async def test_rate_limit_returns_429_with_retry_after():
    app = create_app(Settings(keys=KEYS, partitions=2, fsync=False, rate_per_sec=1, burst=5))
    async with app.router.lifespan_context(app):
        async with http(httpx.ASGITransport(app=app), "w-acme") as c:
            mk = lambda n: {"events": [{"id": f"{n}-{i}", "type": "t", "key": "k"} for i in range(5)]}
            assert (await c.post("/v1/events", json=mk("a"))).status_code == 202
            r = await c.post("/v1/events", json=mk("b"))
            assert r.status_code == 429 and int(r.headers["Retry-After"]) >= 1


async def test_sdk_batches_and_retries_through_throttling():
    app = create_app(Settings(keys=KEYS, partitions=4, fsync=False, rate_per_sec=2000, burst=300))
    async with app.router.lifespan_context(app):
        async with PulseClient("http://t", "w-acme", batch_size=100, flush_interval=0.05,
                               transport=httpx.ASGITransport(app=app)) as sdk:
            for i in range(1000):
                await sdk.track("click", f"user-{i % 20}", {"value": 1})
            await sdk.flush()
            assert sdk.sent == 1000 and sdk.failed == 0
        await settle(app)
        assert app.state.metrics.throttled >= 1  # it really was throttled, and recovered
        assert app.state.sink.count_events() == 1000


async def test_sse_stream_delivers_redacted_events_for_own_tenant_only():
    """Real socket + uvicorn: httpx's in-process ASGI transport buffers, so it can't test streaming."""
    import socket
    import uvicorn

    with socket.socket() as sk:
        sk.bind(("127.0.0.1", 0))
        port = sk.getsockname()[1]
    app = create_app(Settings(keys=KEYS, partitions=4, fsync=False))
    server = uvicorn.Server(uvicorn.Config(app, port=port, log_level="error"))
    serve = asyncio.create_task(server.serve())
    while not server.started:
        await asyncio.sleep(0.01)
    base = f"http://127.0.0.1:{port}"
    try:
        async with httpx.AsyncClient(base_url=base, headers={"X-API-Key": "aud-acme"}, timeout=10) as reader, \
                   httpx.AsyncClient(base_url=base, headers={"X-API-Key": "w-acme"}) as w, \
                   httpx.AsyncClient(base_url=base, headers={"X-API-Key": "w-glx"}) as g:
            got = asyncio.Future()

            async def tail():
                async with reader.stream("GET", "/v1/stream") as r:
                    async for line in r.aiter_lines():
                        if line.startswith("data:"):
                            got.set_result(json.loads(line[5:]))
                            return

            t = asyncio.create_task(tail())
            await asyncio.sleep(0.3)
            await g.post("/v1/events", json={"events": [{"id": "x", "type": "t", "key": "k"}]})
            await w.post("/v1/events", json={"events": [{"id": "y", "type": "t", "key": "k", "payload": {"email": "e"}}]})
            out = await asyncio.wait_for(got, 5)
            await t
        assert out["id"] == "y" and "tenant" not in out
    finally:
        server.should_exit = True
        await serve
