"""Spark Structured Streaming append sinks with independent checkpoints."""
from __future__ import annotations
from pyspark.sql import functions as F,types as T
from .contracts import parse,EVENT_COLUMNS,SCHEMA

RAW_SCHEMA=T.StructType([
    T.StructField("payload",T.StringType()),T.StructField("source_kind",T.StringType()),
    T.StructField("source_locator",T.StringType()),T.StructField("source_partition",T.IntegerType()),
    T.StructField("source_offset",T.LongType()),T.StructField("ingested_at",T.TimestampType()),
    T.StructField("ingest_date",T.DateType()),
])

LIVE_SCHEMA=T.StructType([next(f for f in SCHEMA if f.name==name) if name!="event_ts" else
                          T.StructField("event_ts",T.TimestampType()) for name in EVENT_COLUMNS]+
                          [T.StructField("event_date",T.DateType())])


def run_stream(df,path,checkpoint,partition=None,continuous=False):
    writer=(df.writeStream.format("parquet").outputMode("append")
            .option("path",str(path)).option("checkpointLocation",str(checkpoint)))
    if partition: writer=writer.partitionBy(partition)
    query=writer.trigger(processingTime="10 seconds").start() if continuous else writer.trigger(availableNow=True).start()
    try:
        query.awaitTermination()
        return [{"batch_id":p["batchId"],"input_rows":p["numInputRows"],
                 "event_time":p.get("eventTime",{}),
                 "state":p.get("stateOperators",[])} for p in query.recentProgress]
    finally:
        if query.isActive: query.stop()


def ingest(spark,root,source="file",inbox=None,bootstrap="localhost:9092",topic="product-events",continuous=False):
    root.mkdir(parents=True,exist_ok=True)
    marker=root/".bronze-source"
    try:
        with marker.open("x") as handle: handle.write(source)
    except FileExistsError:
        if marker.read_text()!=source:
            raise ValueError("Use a separate root/checkpoint for a different input source")
    if source=="file":
        raw=(spark.readStream.format("text").option("maxFilesPerTrigger",1).load(str(inbox))
             .select(F.col("value").alias("payload"),F.lit("file").alias("source_kind"),
                     F.input_file_name().alias("source_locator"),F.lit(None).cast("int").alias("source_partition"),
                     F.lit(None).cast("long").alias("source_offset")))
    elif source=="kafka":
        raw=(spark.readStream.format("kafka").option("kafka.bootstrap.servers",bootstrap)
             .option("subscribe",topic).option("startingOffsets","earliest")
             .option("failOnDataLoss","true").option("maxOffsetsPerTrigger",100000).load()
             .select(F.col("value").cast("string").alias("payload"),F.lit("kafka").alias("source_kind"),
                     F.col("topic").alias("source_locator"),F.col("partition").alias("source_partition"),
                     F.col("offset").alias("source_offset")))
    else: raise ValueError("Unknown source")
    bronze=raw.withColumn("ingested_at",F.current_timestamp()).withColumn("ingest_date",F.to_date("ingested_at"))
    # Source-specific checkpoint is not interchangeable across file/Kafka.
    return run_stream(bronze,root/"bronze",root/"checkpoints"/f"bronze-{source}", "ingest_date",continuous)


def live_dedup(spark,root,watermark="2 hours",continuous=False):
    raw=spark.readStream.schema(RAW_SCHEMA).option("maxFilesPerTrigger",10).parquet(str(root/"bronze"))
    valid=parse(raw).filter(F.col("reject_reason").isNull())
    live=(valid.select(*EVENT_COLUMNS,"event_date")
          .withWatermark("event_ts",watermark).dropDuplicatesWithinWatermark(["event_id"]))
    return run_stream(live,root/"live_events",root/"checkpoints"/"live-dedup","event_date",continuous)


def live_windows(spark,root,watermark="2 hours",continuous=False):
    # Explicit output contract; the dedup sink may have no rows yet.
    # Keep a separate state/checkpoint.
    live=spark.readStream.schema(LIVE_SCHEMA).option("maxFilesPerTrigger",10).parquet(str(root/"live_events"))
    windows=(live.withWatermark("event_ts",watermark)
             .groupBy(F.window("event_ts","5 minutes"),"event_type")
             .agg(F.count("*").alias("event_count"),F.sum("revenue_cents").alias("revenue_cents"))
             .select(F.col("window.start").alias("window_start"),F.col("window.end").alias("window_end"),
                     "event_type","event_count","revenue_cents")
             .withColumn("window_date",F.to_date("window_start")))
    return run_stream(windows,root/"live_windows",root/"checkpoints"/"live-windows","window_date",continuous)
