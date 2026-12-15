# Interview guide

Use the project as independent portfolio evidence, not company employment or production traffic.

1. **What is the business objective?** Give product and growth teams reliable DAU, ordered conversion funnels and experiment metrics with low-latency monitoring, while keeping historical revenue correct after delayed app telemetry.
2. **Why Kafka?** Decouple ingestion and consumption, retain an ordered partition log and scale using partitions. Event key is user ID in the synthetic publisher, so related events can be colocated in Kafka; event time can still arrive out of order. A stable event ID is required independent of broker offsets.
3. **Why are watermarks needed?** Unbounded state is costly. A two-hour watermark bounds live dedup state and 5-minute window finalization. State eviction means late arrivals require a raw-backed correction lane.
4. **Exactly once?** Stable checkpoints and compatible sinks protect retryable Spark file output under their assumptions. Producer idempotence and global event dedup solve different problems. Cross-system transactional exactly-once is not claimed.
5. **Session calculation?** LAG per user ordered by event timestamp and event ID, gap >30 min starts a new session, cumulative sum defines ordinal. Late events may merge sessions; impacted-user recomputation must account for neighbors across dates.
6. **Why strict ordered funnels?** A view of item A, cart of item B and purchase of item A should not qualify. Separate steps verify same session/item and strict timestamp sequencing.
7. **Why experimentation at user grain?** Randomization unit is user and users can generate multiple sessions. Exposure must precede conversion within a mature 24h observation window. Exclude synthetic crossovers and monitor sample-ratio mismatch; conversion differences in demo are generated, not causal evidence.
8. **How handle failures?** Checkpoint retry, immutable raw, classified conflicts, data assertions, write snapshot in new namespace, publish pointer only after checks.
9. **How would you scale?** Measure traffic and partitions, observe state store size and lag, compact small files using transactional tables, run canonical correction by affected key/date, and load-test peak throughput. The local scale run is not proof of production-grade throughput.
10. **Tradeoff and improvement?** Correctness-first full historical rebuild is expensive at large scale; use durable arrival manifests, incremental MERGE, snapshot isolation, schema registry and consumer-specific SLA.

## Resume bullets (project section)

- Engineered a PySpark Structured Streaming product telemetry platform with Kafka-compatible ingestion, independent checkpointed stages, event-time watermarking, and partitioned Parquet storage.
- Modeled sessionization, strictly ordered item-level funnels, DAU/revenue marts and user-grain A/B attribution with crossover, allocation and cohort-maturity checks.
- Validated recovery of late events beyond the live watermark and checkpoint-safe replay on synthetic traffic; reconciled canonical event, session, and finance aggregates and automated integration tests. Cite only measured counts in the recorded benchmark, not the hypothetical capacity design.
