# Market data pipeline
PostgreSQL retains an ordered spool with a 4,096-row admission limit on pending work and no retention limit. The dispatcher routes each pending tick to partition (source sequence − 1) modulo the configured partition count, reads its assigned offset, and submits it to a transactional PostgreSQL sink. A source sequence uniqueness constraint suppresses redelivery even after broker restart. Store a receipt and update the acknowledged spool position in the same transaction as the tick. Bars are event-time views over unique ticks, so late arrivals revise historical bars automatically. A replay rebuilds the sink from the complete local spool. Embedded Kafka is transport, not the durable system of record.
Enqueue up to 100 sends, verify increasing offsets separately per partition, then seek each active partition to its first acknowledged offset. Each record must match the expected key and payload at that partition and offset. The dispatcher buffers up to 100 verification flags and commits only the verified prefix in spool order, preserving late-tick classification across partitions. Older receipts default to partition zero. Each receipt still commits independently. A read-only repeatable-read check reconstructs bars with Java arithmetic. Quiet polls reuse a snapshot until the spool or receipt stamp changes. Explicit reconciliation bypasses that cache.

## Delivery and consistency

```mermaid
flowchart LR
    A[Synthetic generator] --> B[PostgreSQL spool]
    B -->|Pending rows| C[Dispatcher]
    C --> D[Kafka partitions]
    D -->|Read assigned offsets| E[Transactional sink]
    E --> F[Unique ticks]
    E --> G[Receipts and spool completion]
    F --> H[Event-time minute bars]
```

[The sink](src/main/java/tick/Ticks.java) uses two identities. A spool ID identifies one delivery record and its receipt. A source sequence identifies one trade. The sink locks the spool row and compares the payload. Repeated sequences with identical content leave volume unchanged. Conflicting content aborts the transaction. A crash before commit leaves the row eligible for another attempt.

For a fresh feed, generating sequences 1–50 omits 17 and 34. Four extra deliveries repeat 11, 22, 33 and 44. After drainage, expect 52 receipts and 48 unique trades. Replay requires the queue to drain first. It atomically clears the projections and resets spool flags, then rebuilds incrementally. The reset can put more than 4,096 records back in the queue. Replay cannot supply an omitted trade.

[The load test](src/test/java/tick/TicksTest.java) feeds stored messages directly into the sink, so its commit latency excludes broker transport and the dashboard.
