"""Exercises real streaming checkpoints, watermark eviction, late-data recovery and snapshot checks."""
from __future__ import annotations
import argparse
import json
import shutil
import tempfile
import time
from pathlib import Path
from pyspark.sql import functions as F
from .generate import generate,LATE_EVENT_ID
from .spark import create_spark
from .streaming import ingest,live_dedup,live_windows
from .snapshot import build_snapshot


def counts(spark,root):
    counts={}
    for name in ("bronze","live_events","live_windows"):
        # A valid first window query can have no finalized windows yet.
        counts[name]=spark.read.parquet(str(root/name)).count() if any((root/name).rglob("*.parquet")) else 0
    return counts


def stream_stats(progress):
    return {"input_rows":sum(int(p["input_rows"]) for p in progress),
            "num_batches":len(progress),
            "rows_dropped_by_watermark":sum(int(op.get("numRowsDroppedByWatermark",0))
                                           for p in progress for op in p.get("state",[])),
            "watermark":next((p["event_time"]["watermark"] for p in reversed(progress)
                              if "watermark" in p["event_time"]),None)}


def run(work:Path,users=2000,seed=42,shards=1):
    root=work/"platform";root.mkdir(parents=True)
    delivery=work/"deliveries";inbox=work/"inbox";inbox.mkdir()
    source=generate(delivery,users,seed,shards)
    spark=create_spark("product-event-acceptance")
    start=time.perf_counter()
    try:
        stages=[]
        for batch in ("01_initial","02_clock_advance","03_late","03_late"):
            for path in sorted((delivery/batch).glob("*.jsonl")):
                dest=inbox/f"{batch}-{path.name}"
                if not dest.exists(): shutil.copyfile(path,dest)
            timed=time.perf_counter()
            b=ingest(spark,root,inbox=inbox)
            d=live_dedup(spark,root)
            w=live_windows(spark,root) 
            stages.append({"delivery":batch,"bronze":stream_stats(b),"live_dedup":stream_stats(d),
                           "live_windows":stream_stats(w),"counts":counts(spark,root),
                           "elapsed_seconds":round(time.perf_counter()-timed,3)})
        assert stages[2]["counts"]==stages[3]["counts"],"Checkpoint replay mutated outputs"
        assert stages[3]["bronze"]["input_rows"]==0,"Same file was consumed again"
        stream_late=spark.read.parquet(str(root/"live_events")).filter(F.col("event_id")==LATE_EVENT_ID).count()
        assert stream_late==0,"Late event was unexpectedly included in watermark-bounded stream"
        assert stages[2]["live_dedup"]["rows_dropped_by_watermark"]>=1
        manifest=build_snapshot(spark,root)
        snapshot=root/manifest["path"]
        recovered=spark.read.parquet(str(snapshot/"canonical_events")).filter(F.col("event_id")==LATE_EVENT_ID).count()
        assert recovered==1,"Late event lost from authoritative history"
        assert manifest["metrics"]["raw_rows"]==source["initial_records"]+source["clock_records"]+source["late_records"]
        assert manifest["metrics"]["decision_counts"].get("EVENT_ID_CONFLICT")==2
        assert manifest["metrics"]["decision_counts"].get("DUPLICATE",0)>=1
        assert manifest["metrics"]["experiment_health"][0]["crossovers_excluded"]==1
        return {"source":source,"seed":seed,"streaming_stages":stages,
                "checkpoint_replay_unchanged":True,"late_event_live_count":stream_late,
                "late_event_authoritative_count":recovered,"all_snapshot_controls_passed":True,
                "snapshot_metrics":manifest["metrics"],"elapsed_seconds":round(time.perf_counter()-start,3)}
    finally: spark.stop()


if __name__=="__main__":
    parser=argparse.ArgumentParser();parser.add_argument("--users",type=int,default=2000)
    parser.add_argument("--seed",type=int,default=42)
    parser.add_argument("--shards",type=int,default=1)
    parser.add_argument("--work",type=Path,help="Optional new output directory; must not exist")
    args=parser.parse_args()
    if args.work:
        args.work.mkdir(parents=True,exist_ok=False);print(json.dumps(run(args.work,args.users,args.seed,args.shards),default=str,indent=2))
    else:
        with tempfile.TemporaryDirectory(prefix="bigtech-events-") as work:
            print(json.dumps(run(Path(work),args.users,args.seed,args.shards),default=str,indent=2))
