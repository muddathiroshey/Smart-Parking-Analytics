"""
Smart Parking - Batch analysis on clean.jsonl (PySpark).

Handles both shapes of the file:
  - one JSON object per line
  - one JSON array per line  ( [ {...} ] )

All fields arrive as strings, so we cast them here.
Hours are computed in Melbourne local time (event_time is UTC).
"""
import sys
from pyspark.sql import SparkSession, functions as F, types as T

PATH = sys.argv[1] if len(sys.argv) > 1 else "/tmp/data/clean.jsonl"
TZ = "Australia/Melbourne"

spark = (SparkSession.builder.appName("parking_analysis").getOrCreate())
spark.sparkContext.setLogLevel("WARN")

schema = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("zone_number", T.StringType()),
    T.StructField("bay_id", T.StringType()),
    T.StructField("event_type", T.StringType()),
    T.StructField("event_time", T.StringType()),
    T.StructField("street_name", T.StringType()),
    T.StructField("sign", T.StringType()),
    T.StructField("duration_minutes", T.StringType()),
    T.StructField("ingest_time", T.StringType()),
    T.StructField("processed_at", T.StringType()),
])

raw = spark.read.text(PATH)

# Normalise: wrap single objects in [ ] so everything parses as an array
line = F.trim(F.col("value"))
wrapped = F.when(line.startswith("["), line).otherwise(F.concat(F.lit("["), line, F.lit("]")))

events = (
    raw.filter(F.length(line) > 0)
    .select(F.explode(F.from_json(wrapped, T.ArrayType(schema))).alias("e"))
    .select("e.*")
    .filter(F.col("event_id").isNotNull())
    .withColumn("event_ts", F.to_timestamp("event_time"))
    .withColumn("local_ts", F.from_utc_timestamp("event_ts", TZ))
    .withColumn("hour", F.hour("local_ts"))
    .withColumn("duration", F.col("duration_minutes").cast("double"))
    .cache()
)

print("\n=== 1) Total events ===")
print(events.count())

print("\n=== 2) Entries / exits per hour (Melbourne time) ===")
per_hour = (
    events.groupBy("hour")
    .agg(
        F.sum(F.when(F.col("event_type") == "entry", 1).otherwise(0)).alias("entries"),
        F.sum(F.when(F.col("event_type") == "exit", 1).otherwise(0)).alias("exits"),
        F.count("*").alias("total"),
    )
    .orderBy("hour")
)
per_hour.show(24, truncate=False)

print("\n=== 3) Peak hours (top 5 by total events) ===")
per_hour.orderBy(F.desc("total")).show(5, truncate=False)

print("\n=== 4) Least used streets (bottom 10) ===")
(events.groupBy("street_name").count().orderBy("count", "street_name").show(10, truncate=False))

print("\n=== 5) Average parking duration (minutes, entry events) ===")
(events.filter(F.col("event_type") == "entry")
 .agg(F.round(F.avg("duration"), 1).alias("avg_duration_min"))
 .show())

spark.stop()
