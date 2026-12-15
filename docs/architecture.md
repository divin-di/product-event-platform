# System design: high-volume product telemetry

## Business scenario

A fictional digital marketplace collects client product interactions to support growth, product, engineering, experimentation and revenue analytics. Mobile devices deliver events late after being offline. Retries duplicate events, clients sometimes reuse an identity with conflicting content, and deployments evolve schemas. The analytics platform must support low-latency directional KPIs without silently losing corrections needed for finance or experimentation.

## Implemented architecture

```mermaid
flowchart LR
  P["Synthetic user events"] --> K["Kafka adapter<br/>or file-source adapter"]
  K --> B["Spark streaming bronze<br/>Raw payload + source metadata"]
  B --> L["Live lane<br/>2-hour watermark<br/>Event-ID dedup"]
  L --> W["5-minute<br/>Event-time windows"]
  B --> C["Canonical history<br/>Contract + duplicate/conflict decisions"]
  C --> S["30-minute<br/>User sessions"]
  S --> F["Ordered item-level<br/>Conversion funnels"]
  C --> X["Mature user-level<br/>Experiment cohorts"]
  C --> D["Daily active users<br/>Revenue + purchases"]
  F --> M["Versioned Parquet snapshot"]
  D --> M
  X --> M
  M --> R["Validated CURRENT manifest"]
  W --> A["Provisional monitoring"]
```

The **local streaming implementation is real Spark Structured Streaming**, not a loop pretending to be a stream. Each stage has an independent file sink and checkpoint. The offline synthetic file source is exercised in the demo, while a Kafka adapter and local broker configuration are provided separately for a live environment. The checkpoint replay preserves committed outputs under the same source/sink/checkpoint. The live lane is intentionally provisional, not a financial source of truth.

The source uses UTC timestamps and pseudonymous synthetic identifiers. Data dated more than five minutes beyond ingestion time is rejected to reduce watermark poisoning. Historical events remain admissible in the canonical lane. Schema version is explicit; unknown fields remain in bronze but are ignored in the v1 projection. No actual user or purchase data is needed.

## Why two paths?

Event-time watermarks bound state and allow finalized window output, but very old events can be dropped from the live lane. Retaining all raw events independently lets the canonical batch reconstruct complete history and classify duplicate/conflicting event identities, including events that arrive after state eviction. The test injects one future clock-advance event and then three old records; the live state drops those three while canonical logic recovers a valid late purchase and deduplicates its replay.

The local canonical batch rebuilds all history for correctness, not efficiency at arbitrary scale. A late session event can bridge two previously separate sessions, so simply replacing one event-date partition is incorrect. A production backfill should derive affected **user keys** from new arrival manifests, include enough neighboring history to resolve session boundaries, and update all impacted sessions, reporting dates and experiment cohorts. Canonical event identity is global, so conflict discovery also has to invalidate earlier outputs.

## Deployment topology for big-tech scale (proposal, not deployed)

| Local implementation | Distributed evolution |
|---|---|
| File source / Kafka adapter | Partitioned managed Kafka (SASL/TLS, ACLs, replicated topics, schema registry), event producers with stable IDs |
| Local Spark Structured Streaming | Managed Spark on Kubernetes / EMR / equivalent; partition parallelism; time-lag and state metrics |
| Partitioned Parquet bronze | S3 or equivalent object storage with durable checkpoints and suitable object-store committer |
| Isolated Parquet snapshots | Delta Lake or Apache Iceberg transactional tables, governed schema/catalog and incremental merges |
| Local CURRENT manifest | Conditional/atomic catalog pointer or versioned publish manifest with concurrency control |
| Local exact tests and CI | Staging canaries, data contract registry, replay and recovery drills, monitored data SLOs |
| Snapshot marts | Warehouse/lakehouse SQL and experiment-service data products |

The provided engine writes Parquet; Delta Lake or Iceberg are **proposed migration choices**, not implemented or deployed features. The project does not claim distributed exactly-once semantics. A Kafka producer's idempotence, Spark checkpoints, sink commits and stable business identifiers are distinct controls.

### Capacity design exercise (hypothetical, not benchmark)

For a design target of 100 million events/day averaging 1 KiB/event:
- Average ~1,157 events/sec; 5× peak ~5,787 events/sec.
- ~95.4 GiB/day uncompressed payload; 3-day Kafka retention ~286 GiB logical, ~858 GiB for replication factor 3 before overhead/compression.
- 90-day raw retention ~8.38 TiB uncompressed, subject to retention and privacy policies.
- Choose Kafka partition count using measured broker/consumer capacity, expected skew and scale-out—not an arbitrary partition count. Load-test sustained peak plus recovery catch-up. Design for hot-user skew, small Parquet files, state store memory, late event volume and storage costs.

## Reliability and observability

- Broker offsets or immutable file-source progress persisted in the bronze checkpoint.
- Bronze raw retained independent of streaming watermark decisions.
- State-store metrics: watermark, input rows, state rows, dropped-by-watermark rows, batch duration.
- Canonical quality checks: physical-row conservation, global identity uniqueness, conflict isolation.
- Analytics checks: session row conservation, daily revenue reconciliation, strictly ordered funnel monotonicity, one attribution row per experiment/user.
- Batch snapshot staged under new run ID; publish manifest replaced only after checks and all outputs succeed. Readers bind to the snapshot ID. On local filesystem rename is atomic, but distributed publication requires an external transaction/catalog and single-writer control.
- No production PII. Do not apply this synthetic prototype to real customer data until explicit access, retention, deletion and consent controls exist.
