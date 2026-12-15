# Production-style tickets and operations

| Incident | What to inspect | Response |
|---|---|---|
| Bronze consumer lag grows | Kafka partition offsets, Spark input/processing rates, batch duration | Inspect skew/available partitions, broker health and sink throughput; scale or throttle; retain checkpoints |
| Large watermark drops | Event-time watermark and state operator dropped-row count | Check offline-client or upstream delay, replay Bronze canonical batch; do not blindly widen delay |
| Late purchase missing from live KPIs | Raw event ID and snapshot manifest | Confirm watermark passed event-time; reconcile canonical snapshot with accepted event |
| Event ID reused with different payload | event_decisions EVENT_ID_CONFLICT | Inspect original event and source provenance; escalate producer identity bug; resolve with authorized corrected event |
| Funnel conversion exceeds cart/view | Snapshot controls | Block publication; inspect grain and event ordering, item join, session segmentation |
| Experiment conversion changes unexpectedly | Cohort maturity, crossover exclusions, SRM, variant denominator | Verify assignment instrumentation, observed completeness cutoff and attribution window before reporting |
| Snapshot write fails midway | Snapshot directory and CURRENT.json | Keep previous published pointer; retry from same raw history into a fresh snapshot ID; cleanup abandoned data only under retention policy |
| Spark process interrupted | Checkpoint and append sink progress | Restart with same query/source/sink configuration. New source or incompatible state schema needs explicit new root/checkpoint and replay plan |
| Small-file growth | File count/size, query scan metrics | Tune trigger and partitions, schedule compaction in transactional production table; never compact a live append sink in-place without supported procedure |
| Far-future client clock | FUTURE_EVENT decisions, watermark movement | Isolate client clock issue and validate corrected event timestamps; don't let one event poison global state |

### Run stages against immutable input

Use a fresh root for experiments. After any initial delivery, start/stop the three streaming queries independently with their same checkpoints; run a snapshot only after the required raw delivery is complete. In a continuous environment, pin a Bronze source version or complete-through manifest before publishing, rather than reading a moving raw listing without a completeness contract.

To inspect current output:
```python
import json
from pathlib import Path
from event_platform.spark import create_spark

root = Path("build/platform")
current = json.loads((root / "CURRENT.json").read_text())
snapshot = root / current["path"]
spark = create_spark()
spark.read.parquet(str(snapshot / "daily_metrics")).orderBy("event_date").show()
spark.read.parquet(str(snapshot / "experiment_metrics")).show()
spark.stop()
```

The local runner intentionally doesn't launch AWS resources. For a real data platform, add schema registry, secrets management, TLS, managed Kafka/Spark, object store catalog, approved privacy policies, alerting, lineage, automated batch publication and an incident ownership rota before serving external consumers.
