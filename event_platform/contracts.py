"""Spark-native parsing, validation and canonical normalized event identity."""
from pyspark.sql import functions as F,types as T

EVENT_TYPES=("app_open","experiment_exposure","view_item","add_to_cart","purchase")
PLATFORMS=("web","ios","android")
SCHEMA=T.StructType([
    T.StructField("schema_version",T.IntegerType()),
    T.StructField("event_id",T.StringType()),
    T.StructField("user_id",T.StringType()),
    T.StructField("event_time",T.StringType()),
    T.StructField("event_type",T.StringType()),
    T.StructField("platform",T.StringType()),
    T.StructField("item_id",T.StringType()),
    T.StructField("revenue_cents",T.LongType()),
    T.StructField("experiment_id",T.StringType()),
    T.StructField("variant",T.StringType()),
    T.StructField("_corrupt_record",T.StringType())
])
EVENT_COLUMNS=["schema_version","event_id","user_id","event_ts","event_type","platform",
               "item_id","revenue_cents","experiment_id","variant"]


def parse(raw):
    df=(raw.withColumn("decoded",F.from_json("payload",SCHEMA,{"mode":"PERMISSIVE","columnNameOfCorruptRecord":"_corrupt_record"}))
        .select("*","decoded.*").drop("decoded")
        .withColumn("event_ts",F.try_to_timestamp("event_time",F.lit("yyyy-MM-dd'T'HH:mm:ssX"))))
    err=(F.when(F.col("_corrupt_record").isNotNull()|F.col("payload").isNull(),"INVALID_JSON_OR_TYPE")
         .when(F.col("schema_version").isNull()|(F.col("schema_version")!=1),"INVALID_SCHEMA_VERSION")
         .when(F.col("event_id").isNull()|(F.trim("event_id")=="")|F.col("user_id").isNull()|(F.trim("user_id")==""),"INVALID_ID")
         .when(F.col("event_ts").isNull()|(~F.col("event_time").rlike(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(Z|[+-]\d{2}:\d{2})$")),"INVALID_TIMESTAMP")
         .when(F.col("event_ts")>F.col("ingested_at")+F.expr("INTERVAL 5 MINUTES"),"FUTURE_EVENT")
         .when(F.col("event_type").isNull()|(~F.col("event_type").isin(*EVENT_TYPES)),"INVALID_EVENT_TYPE")
         .when(F.col("platform").isNull()|(~F.col("platform").isin(*PLATFORMS)),"INVALID_PLATFORM")
         .when(F.col("event_type").isin("view_item","add_to_cart","purchase") &
               (F.col("item_id").isNull()|(F.trim("item_id")=="")),"MISSING_ITEM")
         .when(F.col("revenue_cents").isNull()|(F.col("revenue_cents")<0)|(F.col("revenue_cents")>10**12)|
               ((F.col("event_type")=="purchase")&(F.col("revenue_cents")<=0))|
               ((F.col("event_type")!="purchase")&(F.col("revenue_cents")!=0)),"INVALID_REVENUE")
         .when((F.col("event_type")=="experiment_exposure") &
              (F.col("experiment_id").isNull()|(F.trim("experiment_id")=="")|F.col("variant").isNull()|
               (~F.col("variant").isin("A","B"))),"INVALID_EXPOSURE")
         .when((F.col("event_type")!="experiment_exposure") &
               (F.col("experiment_id").isNotNull()|F.col("variant").isNotNull()),"UNEXPECTED_EXPERIMENT_FIELDS"))
    return (df.withColumn("reject_reason",err)
            .withColumn("event_date",F.to_date("event_ts"))
            .withColumn("payload_hash",F.sha2(F.to_json(F.struct(*EVENT_COLUMNS),{"ignoreNullFields":"false"}),256)))
