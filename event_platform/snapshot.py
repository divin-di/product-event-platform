"""Write isolated immutable snapshot datasets, then atomically publish a local pointer."""
from __future__ import annotations
import json
import os
import uuid
from datetime import datetime,timezone
from pathlib import Path
from pyspark.sql import functions as F,types as T
from . import analytics as a


def scalar(df,col):
    value=df.select(F.coalesce(F.sum(col),F.lit(0)).alias("n")).first()["n"]
    return int(value)


def rows(df,sort):
    # Spark timestamp collection can otherwise use the Python host timezone.
    # Serialize UTC in Spark before crossing the JVM/Python boundary.
    out=df.orderBy(*sort)
    for field in out.schema.fields:
        if isinstance(field.dataType,T.TimestampType):
            out=out.withColumn(field.name,F.date_format(field.name,"yyyy-MM-dd'T'HH:mm:ss'Z'"))
    return [r.asDict(recursive=True) for r in out.collect()]


def build_snapshot(spark,root:Path):
    run_id=uuid.uuid4().hex
    destination=root/"snapshots"/run_id
    destination.mkdir(parents=True,exist_ok=False)
    cached=[]
    def cache(df):
        cached.append(df.persist())
        return cached[-1]
    raw=spark.read.parquet(str(root/"bronze"))
    decisions=cache(a.classify(raw))
    events=cache(a.canonical(decisions))
    session_events=cache(a.sessionize(events))
    session_summary=cache(a.sessions(session_events))
    funnel=cache(a.ordered_funnel(session_events,session_summary))
    funnel_mart=cache(a.funnel_daily(funnel))
    daily_mart=cache(a.daily(events))
    exposure,attribution=a.experiment_users(events)
    exposure=cache(exposure);attribution=cache(attribution)
    exp=cache(a.experiment_metrics(attribution));health=a.experiment_health(exposure,exp)
    try:
        counts={r["row_decision"]:r["count"] for r in decisions.groupBy("row_decision").count().collect()}
        raw_count=raw.count()
        assert sum(counts.values())==raw_count,"Row conservation violation"
        accepted=events.count()
        assert accepted==counts.get("ACCEPTED",0),"Accepted conservation violation"
        assert events.select("event_id").distinct().count()==accepted,"Duplicate canonical event"
        assert session_events.count()==accepted,"Session enrichment fanout"
        assert scalar(session_summary,"event_count")==accepted,"Session rollup mismatch"
        assert scalar(daily_mart,"events")==accepted,"Daily rollup mismatch"
        assert scalar(daily_mart,"revenue_cents")==scalar(events,"revenue_cents"),"Revenue reconciliation"
        assert funnel.filter((F.col("converted")>F.col("carted"))|(F.col("carted")>F.col("viewed"))).count()==0
        assert funnel.count()==session_summary.count(),"Funnel grain mismatch"
        assert exp.filter(F.col("converted_users")>F.col("exposed_users")).count()==0
        assert attribution.groupBy("experiment_id","user_id").count().filter(F.col("count")>1).count()==0
        datasets=[
            ("event_decisions",decisions,None),("canonical_events",events,"event_date"),
            ("session_events",session_events,"event_date"),("sessions",session_summary,"session_date"),
            ("session_funnel",funnel,"session_date"),("daily_metrics",daily_mart,"event_date"),
            ("daily_funnel",funnel_mart,"session_date"),("experiment_users",attribution,None),
            ("experiment_metrics",exp,None),("experiment_health",health,None)]
        for name,df,partition in datasets:
            writer=df.write.mode("errorifexists")
            if partition: writer=writer.partitionBy(partition)
            writer.parquet(str(destination/name))
        stats={
            "raw_rows":raw_count,"decision_counts":counts,"canonical_events":accepted,
            "sessions":session_summary.count(),"total_revenue_cents":scalar(events,"revenue_cents"),
            "daily_metrics":rows(daily_mart,["event_date"]),
            "daily_funnel":rows(funnel_mart,["session_date"]),
            "experiment_metrics":rows(exp,["experiment_id","variant"]),
            "experiment_health":rows(health,["experiment_id"]),
        }
        manifest={"snapshot_id":run_id,"published_at":datetime.now(timezone.utc).isoformat(),
                  "path":str(destination.relative_to(root)),"datasets":[x[0] for x in datasets],"metrics":stats}
        (destination/"manifest.json").write_text(json.dumps(manifest,default=str,indent=2)+"\n")
        # Atomic rename on the same local filesystem. Do not treat this as
        # an ACID multi-table transaction or directly transplant to S3.
        pending=root/f".CURRENT-{run_id}.json"
        pending.write_text(json.dumps(manifest,default=str,indent=2)+"\n")
        os.replace(pending,root/"CURRENT.json")
        return manifest
    finally:
        for df in reversed(cached): df.unpersist()
