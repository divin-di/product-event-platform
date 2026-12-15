"""Authoritative replay-safe Spark batch models over immutable bronze history."""
from __future__ import annotations
from pyspark.sql import functions as F,Window
from .contracts import parse,EVENT_COLUMNS


def classify(raw):
    typed=parse(raw)
    variants=(typed.filter(F.col("reject_reason").isNull()).groupBy("event_id")
              .agg(F.countDistinct("payload_hash").alias("variant_count")))
    w=Window.partitionBy("event_id","payload_hash","reject_reason").orderBy(
        "ingested_at","source_locator","source_partition","source_offset")
    return (typed.join(variants,"event_id","left")
            .withColumn("repeat_rank",F.row_number().over(w))
            .withColumn("row_decision",F.when(F.col("reject_reason").isNotNull(),F.col("reject_reason"))
                        .when(F.col("variant_count")>1,"EVENT_ID_CONFLICT")
                        .when(F.col("repeat_rank")>1,"DUPLICATE").otherwise("ACCEPTED")))


def canonical(decisions):
    return decisions.filter(F.col("row_decision")=="ACCEPTED").select(
        *EVENT_COLUMNS,"event_date","source_kind","source_locator","source_partition","source_offset")


def sessionize(events,gap_minutes=30):
    # An event after exactly 30 minutes remains in the same session.
    order=Window.partitionBy("user_id").orderBy("event_ts","event_id")
    cumulative=order.rowsBetween(Window.unboundedPreceding,Window.currentRow)
    return (events.withColumn("previous_ts",F.lag("event_ts").over(order))
            .withColumn("is_new_session",F.when(F.col("previous_ts").isNull()|
                  ((F.unix_timestamp("event_ts")-F.unix_timestamp("previous_ts"))>gap_minutes*60),1).otherwise(0))
            .withColumn("session_number",F.sum("is_new_session").over(cumulative))
            .withColumn("session_id",F.sha2(F.concat_ws("|","user_id",F.col("session_number").cast("string")),256))
            .drop("previous_ts","is_new_session"))


def sessions(session_events):
    return (session_events.groupBy("user_id","session_id")
        .agg(F.min("event_ts").alias("session_start"),F.max("event_ts").alias("session_end"),
             F.count("*").alias("event_count"),
             F.sum(F.when(F.col("event_type")=="purchase",1).otherwise(0)).alias("purchases"),
             F.sum("revenue_cents").alias("revenue_cents"))
        .withColumn("session_date",F.to_date("session_start"))
        .withColumn("duration_seconds",F.unix_timestamp("session_end")-F.unix_timestamp("session_start")))


def daily(events):
    return events.groupBy("event_date").agg(
        F.count("*").alias("events"),F.countDistinct("user_id").alias("daily_active_users"),
        F.sum(F.when(F.col("event_type")=="purchase",1).otherwise(0)).alias("purchases"),
        F.sum("revenue_cents").alias("revenue_cents"))


def ordered_funnel(session_events,session_summary):
    # A purchase qualifies only after view -> cart -> purchase, same session
    # and same item. Equal timestamps do not establish strict causal order.
    keys=["session_id","item_id"]
    views=(session_events.filter(F.col("event_type")=="view_item").groupBy(*keys)
           .agg(F.min("event_ts").alias("view_at")))
    carts=(session_events.filter(F.col("event_type")=="add_to_cart").select(*keys,"event_ts")
           .join(views,keys,"inner").filter(F.col("event_ts")>F.col("view_at")).groupBy(*keys)
           .agg(F.min("event_ts").alias("cart_at")))
    purchases=(session_events.filter(F.col("event_type")=="purchase").select(*keys,"event_ts")
                .join(carts,keys,"inner").filter(F.col("event_ts")>F.col("cart_at")).groupBy(*keys)
                .agg(F.min("event_ts").alias("purchase_at")))
    item_path=(views.join(carts,keys,"left").join(purchases,keys,"left")
               .groupBy("session_id").agg(F.lit(1).alias("viewed"),
                    F.max(F.when(F.col("cart_at").isNotNull(),1).otherwise(0)).alias("carted"),
                    F.max(F.when(F.col("purchase_at").isNotNull(),1).otherwise(0)).alias("converted")))
    return (session_summary.select("session_id","user_id","session_date").join(item_path,"session_id","left")
            .fillna(0,subset=["viewed","carted","converted"]))


def funnel_daily(funnel):
    return funnel.groupBy("session_date").agg(F.count("*").alias("sessions"),
            F.sum("viewed").alias("view_sessions"),F.sum("carted").alias("cart_sessions"),
            F.sum("converted").alias("conversion_sessions"))


def experiment_users(events):
    # Randomization unit is user, not event or session. Exclude users with
    # any crossover from the analysis, and expose the excluded population.
    exposures=(events.filter(F.col("event_type")=="experiment_exposure")
               .groupBy("experiment_id","user_id")
               .agg(F.min("event_ts").alias("first_exposure"),F.countDistinct("variant").alias("variants_seen"),
                    F.min("variant").alias("variant")))
    cutoff=events.agg(F.max("event_ts").alias("observation_cutoff"))
    exposures=(exposures.crossJoin(cutoff)
               .withColumn("mature",F.col("first_exposure")+F.expr("INTERVAL 24 HOURS")<=F.col("observation_cutoff")))
    eligible=exposures.filter((F.col("variants_seen")==1)&F.col("mature"))
    buys=events.filter(F.col("event_type")=="purchase").select(
        F.col("user_id").alias("purchase_user"),F.col("event_ts").alias("purchase_ts"),"revenue_cents")
    attributed=(eligible.join(buys,(eligible.user_id==buys.purchase_user)&
                         (buys.purchase_ts>eligible.first_exposure)&
                         (buys.purchase_ts<eligible.first_exposure+F.expr("INTERVAL 24 HOURS")),"left")
                .groupBy("experiment_id","user_id","variant","first_exposure")
                .agg(F.count("purchase_ts").alias("purchases"),
                     F.coalesce(F.sum("revenue_cents"),F.lit(0)).alias("attributed_revenue_cents"))
                .withColumn("converted",F.when(F.col("purchases")>0,1).otherwise(0)))
    return exposures,attributed


def experiment_metrics(attributed):
    return (attributed.groupBy("experiment_id","variant")
            .agg(F.count("*").alias("exposed_users"),F.sum("converted").alias("converted_users"),
                 F.sum("attributed_revenue_cents").alias("revenue_cents"))
            .withColumn("conversion_rate",F.col("converted_users")/F.col("exposed_users")))


def experiment_health(exposures,metrics):
    crossovers=exposures.groupBy("experiment_id").agg(
        F.sum(F.when(F.col("variants_seen")>1,1).otherwise(0)).alias("crossovers_excluded"),
        F.sum(F.when((F.col("variants_seen")==1)&(~F.col("mature")),1).otherwise(0)).alias("immature_users_excluded"),
        F.max("observation_cutoff").alias("observation_cutoff"))
    totals=(metrics.groupBy("experiment_id").agg(
        F.sum(F.when(F.col("variant")=="A",F.col("exposed_users")).otherwise(0)).alias("users_a"),
        F.sum(F.when(F.col("variant")=="B",F.col("exposed_users")).otherwise(0)).alias("users_b"))
        .withColumn("expected_per_arm",(F.col("users_a")+F.col("users_b"))/2.0)
        .withColumn("srm_chi_square",F.when(F.col("expected_per_arm")>0,
            (F.pow(F.col("users_a")-F.col("expected_per_arm"),2)+
             F.pow(F.col("users_b")-F.col("expected_per_arm"),2))/F.col("expected_per_arm"))))
    # 50/50 allocation; threshold 3.841 is an illustrative 1-df 5% alert,
    # only meaningful if sample sizes and randomization assumptions hold.
    return crossovers.join(totals,"experiment_id","left").withColumn(
        "srm_alert",F.when(F.col("expected_per_arm")>=5,F.col("srm_chi_square")>3.841))
