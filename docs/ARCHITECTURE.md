# Pulse architecture and trade-offs

```mermaid
flowchart LR
  SDK[Async SDK<br/>batch + retry + idempotent ids] -->|POST /v1/events| API
  subgraph Pulse
    API[FastAPI<br/>authN/Z, tenant rate limit] --> LOG[(Partitioned log<br/>WAL + fsync, dedupe)]
    LOG --> P0[Processor p0] & P1[Processor p1] & Pn[Processor pN]
    P0 & P1 & Pn -->|idempotent batch| SINK[(Warehouse sink<br/>events + rollups)]
    P0 & P1 & Pn -.->|poison record| DLQ[(Dead letters)]
  end
  SINK --> Q[GET /events, /aggregates<br/>field-level redaction]
  LOG --> SSE[GET /stream<br/>SSE tail]
```

## Guarantees

| Concern | Mechanism | Where |
|---|---|---|
| Durability | Per-partition WAL, fsync before ack; torn-tail truncation on recovery | `log.py` |
| Ordering | Stable hash of `tenant:key` -> partition; per-key total order | `log.py` |
| Delivery | At-least-once (commit offset after handler success) | `processor.py` |
| Effect | Exactly-once *effect*: ingest dedupe on `(tenant,id)` + transactional `INSERT OR IGNORE` and rollup of only-new rows | `log.py`, `sink.py` |
| Failure isolation | Retry w/ full-jitter backoff -> batch bisection -> DLQ; a poison event never stalls a partition | `processor.py` |
| Overload | Lag-based load shedding (429 + Retry-After) before any write; per-tenant token bucket; bounded SDK buffer gives caller-side backpressure | `log.py`, `auth.py`, `sdk.py` |
| Tenant isolation | Tenant derived from credential only, never from the body; all queries are tenant-scoped | `api.py` |
| Fine-grained access | Role -> permission map, field-level PII redaction on every read path including SSE | `auth.py` |

## Decisions and alternatives

1. **Own log vs Kafka/Redpanda/Kinesis.** I wrote a small log to show the mechanics (partitioning, offsets, group commits, WAL recovery). In production I would use a managed log. `PartitionedLog` is the seam: `append_many / read / commit / lag`.
2. **Windowed aggregation in the warehouse, not in processor memory.** Keeping window state in the processor means a crash loses partial windows unless state is checkpointed with offsets. Folding only newly-inserted rows into rollups *inside the same transaction* as the insert gives exactly-once effect with no state to recover, and late events just update older windows. Cost: aggregation load lands on the store; for heavier workloads I would move to checkpointed state (Flink/RocksDB-style) or pre-aggregate per batch before the upsert.
3. **Single fsync lock.** `append_many` holds one lock across the fsync. Simple and correct, but it serializes writers. Next step is group commit: let concurrent appenders share a single fsync.
4. **Bounded dedupe window.** Dedupe is an LRU of the last N ids (default 1M), so a retry older than the window would be re-accepted. The sink's primary key is the backstop, so the *warehouse* stays correct even then.
5. **Consumers read from in-memory lists.** Fast, but the log is bounded by RAM. Real segments would be mmapped / paged with retention and compaction.
6. **Single node.** Multi-node would add partition ownership (consistent hashing or a coordinator), replication per partition (leader + ISR or Raft), and per-region logs with async cross-region replication. Because the unit of ordering and ownership is already the partition, this is an extension, not a rewrite.
7. **Warehouse adapters.** `WarehouseSink` is a Protocol. A Snowflake/BigQuery adapter would stage a batch and `MERGE` on `(tenant,id)`, which is the same idempotency contract as the SQLite version.

## Known limitations (deliberately out of scope)
No replication or leader election, no log retention or compaction, no TLS or key rotation, API keys come from env. Metrics are hand-rolled Prometheus text, not OpenTelemetry.
