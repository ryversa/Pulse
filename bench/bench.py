"""In-process pipeline benchmark: log -> partition processors -> sink.

Measures sustained throughput and end-to-end latency (ingest_ts -> sink write
completion) for the engine itself, without HTTP. Run:  python bench/bench.py
"""
import asyncio, statistics, sys, tempfile, time
sys.path.insert(0, "src")
from pulse.log import PartitionedLog
from pulse.processor import Processor
from pulse.sink import SQLiteSink

N, BATCH, PARTS = 300_000, 1000, 8


class NullSink:
    def __init__(self): self.lat = []
    async def write_batch(self, recs):
        now = time.time(); self.lat.append(now - recs[-1]["ingest_ts"])


class LatSQLite(SQLiteSink):
    def __init__(self): super().__init__(); self.lat = []
    async def write_batch(self, recs):
        await super().write_batch(recs); self.lat.append(time.time() - recs[-1]["ingest_ts"])


async def run(name, sink, fsync, data_dir=None):
    log = PartitionedLog(PARTS, data_dir, fsync=fsync, max_lag=10**9)
    proc = Processor(log, "g", lambda p, r: sink.write_batch(r), batch_size=500)
    proc.start()
    t0 = time.perf_counter()
    for b in range(N // BATCH):
        now = time.time()
        await log.append_many([{"id": f"{b}-{i}", "tenant": f"t{i % 10}", "type": "click", "key": f"user-{(b*BATCH+i) % 5000}",
                                "ts": now, "ingest_ts": now, "payload": {"value": 1}} for i in range(BATCH)])
    t_in = time.perf_counter() - t0
    await proc.drain(300)
    total = time.perf_counter() - t0
    await proc.stop(); log.close()
    lat = sorted(sink.lat)
    print(f"{name:34s} ingest {N/t_in:>9,.0f} ev/s | end-to-end {N/total:>9,.0f} ev/s | batch latency p50 {lat[len(lat)//2]*1000:6.0f} ms  p99 {lat[int(len(lat)*.99)]*1000:6.0f} ms")


async def main():
    print(f"{N:,} events, {PARTS} partitions, producer batch {BATCH}")
    await run("memory log + null sink", NullSink(), False)
    with tempfile.TemporaryDirectory() as d:
        await run("WAL (fsync/batch) + null sink", NullSink(), True, d)
    with tempfile.TemporaryDirectory() as d:
        await run("WAL (fsync/batch) + SQLite sink", LatSQLite(), True, d)

asyncio.run(main())
