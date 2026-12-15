import os
from pyspark.sql import SparkSession


def create_spark(name="product-event-platform"):
    os.environ.setdefault("SPARK_LOCAL_HOSTNAME", "localhost")
    spark=(SparkSession.builder.appName(name)
           .master(os.getenv("SPARK_MASTER","local[2]"))
           .config("spark.sql.session.timeZone","UTC")
           .config("spark.sql.shuffle.partitions",os.getenv("SPARK_SHUFFLE_PARTITIONS","4"))
           .config("spark.ui.enabled","false")
           .config("spark.sql.adaptive.enabled","false")
           .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark
