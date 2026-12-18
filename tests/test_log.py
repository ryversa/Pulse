import pytest
from pulse.log import Overloaded, PartitionedLog


def rec(i, tenant="t", key=None):
    return {"id": f"e{i}", "tenant": tenant, "type": "x", "key": key or f"k{i}", "ts": 1.0, "ingest_ts": 1.0, "payload": {}}


async def test_same_key_same_partition_and_ordered():
    log = PartitionedLog(8)
    await log.append_many([rec(i, key="user-1") for i in range(50)])
    p = log.partition_for("t", "user-1")
    assert [r["id"] for r in log.read(p, 0, 100)] == [f"e{i}" for i in range(50)]
    assert sum(log.head(i) for i in range(8)) == 50


async def test_ingest_dedupes_retries():
    log = PartitionedLog(4)
    assert await log.append_many([rec(1), rec(2)]) == (2, 0)
    assert await log.append_many([rec(2), rec(3)]) == (1, 1)


async def test_dedupe_is_per_tenant():
    log = PartitionedLog(4)
    assert await log.append_many([rec(1, "a"), rec(1, "b")]) == (2, 0)


async def test_recovery_from_wal_and_torn_tail(tmp_path):
    log = PartitionedLog(2, tmp_path)
    await log.append_many([rec(i) for i in range(20)])
    log.commit("g", 0, 3)
    log.close()
    # simulate crash mid-write: partial JSON line at the tail of a WAL
    with open(tmp_path / "p0.wal", "ab") as f:
        f.write(b'{"id":"torn","ten')
    again = PartitionedLog(2, tmp_path)
    assert sum(again.head(i) for i in range(2)) == 20
    assert again.committed("g", 0) == 3
    assert await again.append_many([rec(0)]) == (0, 1)  # dedupe survives restart
    assert await again.append_many([rec(99)]) == (1, 0)  # and the log is still appendable
    again.close()


async def test_backpressure_sheds_before_writing():
    log = PartitionedLog(1, max_lag=10)
    log.lag("slow")  # register a consumer group that never advances
    await log.append_many([rec(i) for i in range(11)])
    with pytest.raises(Overloaded):
        await log.append_many([rec(100)])
    assert log.head(0) == 11
