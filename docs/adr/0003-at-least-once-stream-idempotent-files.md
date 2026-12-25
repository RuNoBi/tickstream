# 0003 — At-least-once streaming into idempotent Parquet files

**Status:** Accepted · Dec 2026

## Context

The Binance WebSocket delivers ~200 trades a second for 20 markets. The sink can crash
between writing a file and committing its Kafka offsets. Exactly-once delivery across Kafka
and a file system would need transactions the lake doesn't have.

## Decision

- Redpanda (Kafka API) with 6 partitions, keyed by symbol, so each market stays ordered.
- The sink writes micro-batches to Parquet and commits offsets only after the file is
  written (at-least-once). A replay rewrites the same file name.
- The warehouse deduplicates on `(symbol, trade_id)` (`stg_trades`), so results are
  exactly-once even though delivery is not.

## Alternatives

- **Kafka Connect / a managed sink:** more moving parts and cost for one topic.
- **Committing before writing (at-most-once):** silent data loss on a crash.

## Consequences

- Duplicates can exist in the lake and are removed in staging; the uniqueness test on
  `(symbol, trade_id)` guards it.
- Latency was measured per stage: a gzip step on the producer's event loop pushed the
  stream 8 s behind; removing it brought the median to ~50 ms.
  This is trade time to receipt by the producer; the sink then writes files every 60 s.
