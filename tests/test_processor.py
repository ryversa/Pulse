import asyncio

from pulse.log import PartitionedLog
from pulse.processor import Processor, RetryPolicy
from pulse.sink import SQLiteSink

FAST = RetryPolicy(max_attempts=3, base=0.001, cap=0.002)


def rec(i, tenant="t", value=1, ts=120.0):
    return {"id": f"e{i}", "tenant": tenant, "type": "click", "key": f"k{i % 5}", "ts": ts,
            "ingest_ts": ts, "payload": {"value": value}}


async def test_transient_failures_are_retried():
    log, seen, calls = PartitionedLog(1), [], {"n": 0}

    async def handler(p, recs):
        calls["n"] += 1
        if calls["n"] < 3:
            raise RuntimeError("warehouse hiccup")
        seen.extend(r["id"] for r in recs)

    proc = Processor(log, "g", handler, retry=FAST)
    proc.start()
    await log.append_many([rec(i) for i in range(10)])
    await proc.drain(5)
    await proc.stop()
    assert len(seen) == 10 and proc.retries == 2 and proc.dead_lettered == 0


async def test_poison_record_is_isolated_and_dead_lettered():
    log, seen, dead = PartitionedLog(1), [], []

    async def handler(p, recs):
        if any(r["id"] == "e7" for r in recs):
            raise ValueError("cannot parse")
        seen.extend(r["id"] for r in recs)

    async def dlq(p, r, err):
        dead.append((r["id"], err))

    await log.append_many([rec(i) for i in range(16)])  # one batch containing the poison pill
    proc = Processor(log, "g", handler, on_dead_letter=dlq, retry=FAST)
    proc.start()
    await proc.drain(5)
    await proc.stop()
    assert sorted(seen) == sorted(f"e{i}" for i in range(16) if i != 7)
    assert dead == [("e7", "ValueError: cannot parse")]


async def test_replay_is_idempotent_exactly_once_effect():
    """At-least-once delivery + idempotent sink => rollups never double count."""
    sink, log = SQLiteSink(), PartitionedLog(2)
    records = [rec(i, value=2) for i in range(100)]
    await log.append_many(records)
    proc = Processor(log, "g", lambda p, r: sink.write_batch(r), retry=FAST)
    proc.start(); await proc.drain(5); await proc.stop()
    # crash-before-commit simulation: the same records are delivered again
    await sink.write_batch(records)
    await sink.write_batch(records[:30])
    assert sink.count_events() == 100
    (w,) = await sink.query_aggregates("t", type="click")
    assert (w["count"], w["value_sum"]) == (100, 200.0)


async def test_consumer_resumes_from_committed_offset(tmp_path):
    log = PartitionedLog(1, tmp_path)
    await log.append_many([rec(i) for i in range(10)])
    got = []

    async def h(p, recs):
        got.extend(r["id"] for r in recs)

    proc = Processor(log, "g", h, batch_size=4)
    proc.start(); await proc.drain(5); await proc.stop(); log.close()
    log2 = PartitionedLog(1, tmp_path)
    await log2.append_many([rec(10)])
    got.clear()
    proc2 = Processor(log2, "g", h)
    proc2.start(); await proc2.drain(5); await proc2.stop(); log2.close()
    assert got == ["e10"]
