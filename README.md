# Product Event Analytics & Experimentation Platform

**PySpark · Spark Structured Streaming · Kafka · Parquet · Python**

[![Spark regression](https://github.com/divin-di/product-event-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/divin-di/product-event-platform/actions/workflows/ci.yml)

A correctness-focused data platform for a fictional digital marketplace. Ingest product interaction telemetry, provide watermark-bounded live monitoring, and publish authoritative historical analytics for **daily active users, sessions, ordered conversion funnels, revenue and A/B experiments**.

This is an independent big-tech-style portfolio simulation. All events and users are synthetic; no real product, employer or customer data is used.

## Measured engineering evidence

| Metric | Standard demo | Sharded local scale benchmark |
|---|---:|---:|
| Synthetic users generated | 2,000 | 50,000 |
| Raw events processed | 8,887 | 223,489 |
| Canonical unique events | 8,860 | 222,967 |
| Sessions | 2,668 | 66,668 |
| Duplicate raw rows isolated | 22 | 517 |
| Conflicting event rows isolated | 2 | 2 |
| Checkpoint replay unchanged | Yes | Yes |
| Late purchase recovered in canonical history | Yes | Yes |
| End-to-end processing time (inside Spark session) | 25.34 s | 43.36 s |

The scale run uses 8 initial delivery shards, Spark local[4], 8 shuffle partitions and a 3 GiB driver configuration. See actual [standard demo evidence](examples/demo-results.json), [scale run evidence](examples/scale-benchmark.json) and [validation summary](examples/validation-summary.json). These are local synthetic benchmarks, not distributed production throughput claims.

The six unit fixtures cover contract validation, duplicate/conflict conservation, session-gap boundary, same-item ordered funnel, mature user-level experiment attribution, and UTC timestamp export. The event-time test first ingests initial activity, then advances the observed event clock, then sends three very late records. The live dedup state drops those records as intended; Bronze retains them. Canonical history recovers a valid late purchase exactly once. Replaying the same delivery changes no sink counts.

## Architecture

```mermaid
flowchart LR
  A["Product events<br/>Synthetic producer"] --> B["Kafka adapter<br/>or local file source"]
  B --> C["Bronze<br/>Append-only raw Parquet<br/>Source checkpoint"]
  C --> D["Live streaming<br/>2-hour watermark<br/>Event-ID dedup"]
  D --> E["5-minute windows<br/>Checkpointed counts"]
  C --> F["Canonical batch<br/>Validation, identity conflicts,<br/>global dedup"]
  F --> G["30-minute sessions<br/>Ordered item funnels"]
  F --> H["Mature experiment cohorts<br/>User-level attribution + SRM"]
  F --> I["DAU / purchases / revenue"]
  G --> J["Versioned Parquet snapshot"]
  H --> J
  I --> J
  J --> K["Validated CURRENT pointer"]
```

**Two-path design:** the live lane is bounded and timely; the canonical lane reconciles the complete retained history, including late events. Run-scoped snapshot outputs are published only after financial and grain controls pass.

## Engineering problems solved

| Requirement | Implementation |
|---|---|
| Unreliable client delivery | Immutable raw events + independent Spark checkpoints |
| Schema drift / bad values | Explicit v1 contract, typed JSON parsing, decision outcomes and future-clock guard |
| Duplicate and conflicting events | Stable global ID, normalized payload hash; reject all conflicting valid payloads rather than selecting one |
| Bounded streaming state | Event-time watermark and `dropDuplicatesWithinWatermark`; 5-minute append windows |
| Late-arriving records | Preserve raw before watermark decisions; recompute canonical from retained history |
| Sessionization | Per-user LAG and cumulative boundary sum; new session after >30 minutes |
| Accurate funnels | View, then cart, then purchase; same item/session and strict event-time order |
| Experimentation | First exposure, mature 24-hour user cohorts, crossover exclusion, allocation diagnostic |
| Financial consistency | Integer cents; canonical-to-daily reconciliation; no enrichment fanout |
| Safe publication | Validate ten output datasets and publish a versioned local manifest |
| CI/CD | Spark unit fixtures plus full streaming integration acceptance |

## Quick start

Requires Java 17/21 and Python 3.12. No cloud account or Kafka broker is needed for the local regression.

```bash
git clone https://github.com/divin-di/product-event-platform.git
cd product-event-platform
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt

export SPARK_LOCAL_IP=127.0.0.1
python -m unittest discover -s tests -v
python -m event_platform.demo --users 2000
```

The demo uses a temporary directory by default, starts actual Structured Streaming queries, exercises checkpoints and state, and prints the validated snapshot metrics. To keep Parquet datasets for exploration, specify a new directory:

```bash
python -m event_platform.demo --users 2000 --work build/demo-run
```

The published pointer is `build/demo-run/platform/CURRENT.json`.

### Larger benchmark

```bash
export SPARK_MASTER='local[4]'
export SPARK_SHUFFLE_PARTITIONS=8
export PYSPARK_SUBMIT_ARGS='--driver-memory 3g pyspark-shell'
python -m event_platform.demo --users 50000 --shards 8
```

Use enough local memory and disk; lower the user count if necessary. Report elapsed time from the generated evidence rather than extrapolating it to a production cluster.

### Kafka integration

The optional live source uses Kafka with matching Spark Kafka connector artifact and separate storage/checkpoint root. Follow [Kafka integration guide](docs/kafka.md) for the local broker, synthetic producer, topic creation and source commands. The file-source stream is verified here; Kafka integration code and compose config are provided but not executed. In a production architecture the broker needs TLS, ACLs and replication.

## Model tour

```text
event_platform/
  generate.py        # synthetic product telemetry + fault injection
  contracts.py       # Spark SQL parsing, schema and value contract
  streaming.py       # bronze, watermark dedup and window streams
  analytics.py       # canonical facts, sessions, funnels, experiment cohorts
  snapshot.py        # assertions, Parquet snapshots, local publish manifest
  cli.py             # independent streaming and snapshot commands
  demo.py            # initial / clock advance / late data / replay acceptance
  publish_kafka.py   # optional synthetic Kafka producer
tests/
  test_analytics.py  # exact Spark unit fixtures
infra/               # local Kafka compose
docs/                # design, contracts, Kafka setup, incident runbook, interview notes
examples/            # real local benchmark evidence
.github/workflows/   # Spark automated CI definition
```

## Explore the data products

```python
import json
from pathlib import Path
from event_platform.spark import create_spark

root = Path("build/demo-run/platform")
pointer = json.loads((root / "CURRENT.json").read_text())
snapshot = root / pointer["path"]
spark = create_spark()
spark.read.parquet(str(snapshot / "daily_metrics")).show()
spark.read.parquet(str(snapshot / "daily_funnel")).show()
spark.read.parquet(str(snapshot / "experiment_metrics")).show()
spark.stop()
```

Experiment conversions use eligible mature **users**, not events or sessions. Variant differences are artificially generated and do not establish real product impact.

## System-design and interview documentation

- [Architecture and hypothetical 100M-events/day capacity exercise](docs/architecture.md)
- [Event contract and data-model grain](docs/data-contract.md)
- [Kafka integration](docs/kafka.md)
- [Production-style incidents and troubleshooting](docs/runbook.md)
- [Interview and resume talking points](docs/interview.md)

## Scope and limitations

The actual engine is Spark local mode with Parquet sinks. Production evolution to a distributed Kafka/Spark deployment, S3/object storage, Delta/Iceberg catalog and transactional publish controls is described, not deployed. Canonical batch reconstruction scans retained raw history; incremental affected-key/state repair is a production optimization. The local manifest assumes one publisher and a consistent stopped/complete Bronze input. The experiment cutoff uses maximum observed event time as a simulation, not a source-completeness guarantee. Docker/Kafka execution, object-store commit behavior, full distributed recovery and production SLAs were not tested. The project is intended for synthetic portfolio evaluation.
