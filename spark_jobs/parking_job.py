"""
Smart Parking - Spark job (BATCH): Kafka [parking-clean] -> Oracle.

What it does
  1. Reads every message currently in the topic.
  2. Parses the JSON (all fields arrive as strings) and removes duplicates.
     The producer was run several times and each run gave new event_id values,
     so duplicates are detected by a natural key instead.
  3. Aggregates per (Melbourne hour, street) and writes two tables:
        STREET_HOURLY   - entries, exits, net change, duration sums
        STREET_CAPACITY - number of distinct bays seen in each street
  4. The five analyses are then SQL views on top of these tables (views.sql).

Run (inside spark-master):
  spark-submit --master local[*] --conf spark.jars.ivy=/tmp/.ivy \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1,com.oracle.database.jdbc:ojdbc11:23.5.0.24.07 \
    /tmp/jobs/parking_job.py
"""
import os
from pyspark.sql import SparkSession, functions as F, types as T

KAFKA = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "parking-clean")
JDBC_URL = os.getenv("ORACLE_URL", "jdbc:oracle:thin:@//oracle:1521/FREEPDB1")
DB_USER = os.getenv("ORACLE_USER", "parking")
DB_PASS = os.getenv("ORACLE_PASSWORD", "Parking_Pass_123")
TZ = "Australia/Melbourne"

FIELDS = ["event_id", "zone_number", "bay_id", "event_type", "event_time",
          "street_name", "sign", "duration_minutes", "ingest_time", "processed_at"]
# Natural key used to drop duplicates (event_id changes on every producer run)
DEDUP_KEY = ["zone_number", "bay_id", "event_type", "event_time",
             "street_name", "sign", "duration_minutes"]

spark = (SparkSession.builder.appName("parking_job")
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

schema = T.StructType([T.StructField(n, T.StringType()) for n in FIELDS])

# ---------- 1) read from Kafka ----------
raw = (spark.read.format("kafka")
       .option("kafka.bootstrap.servers", KAFKA)
       .option("subscribe", TOPIC)
       .option("startingOffsets", "earliest")
       .option("endingOffsets", "latest")
       .load())

# ---------- 2) parse, clean, deduplicate ----------
events = (
    raw.select(F.from_json(F.col("value").cast("string"), schema).alias("e"))
    .select("e.*")
    .filter(F.col("event_id").isNotNull())
    .filter(F.col("event_type").isin("entry", "exit"))
    .dropDuplicates(DEDUP_KEY)
    .withColumn("event_ts", F.to_timestamp("event_time"))
    .withColumn("local_ts", F.from_utc_timestamp("event_ts", TZ))   # Melbourne wall-clock
        .withColumn("duration", F.regexp_replace("duration_minutes", ",", "").cast("double"))
    .cache()
)

n_events = events.count()
print(f"\nEvents after parsing + dedup: {n_events}")
if n_events == 0:
    raise SystemExit("No events found in the topic - nothing to write.")

# ---------- 3) aggregate ----------
is_entry = F.col("event_type") == "entry"
is_exit = F.col("event_type") == "exit"
valid_duration = is_entry & (F.col("duration") > 0)      # zero durations are excluded from averages

hourly = (
    events
    .withColumn("hour_start", F.date_format("local_ts", "yyyy-MM-dd HH:00:00"))
    .groupBy("hour_start", "street_name")
    .agg(
        F.sum(is_entry.cast("int")).alias("entries"),
        F.sum(is_exit.cast("int")).alias("exits"),
        F.sum(F.when(valid_duration, F.col("duration")).otherwise(0.0)).alias("dur_sum"),
        F.sum(valid_duration.cast("int")).alias("dur_cnt"),
    )
    .withColumn("net_change", F.col("entries") - F.col("exits"))
)
hourly = hourly.toDF(*[c.upper() for c in hourly.columns])   # Oracle likes UPPERCASE names

capacity = (events.groupBy("street_name")
            .agg(F.countDistinct("bay_id").alias("bays")))
capacity = capacity.toDF(*[c.upper() for c in capacity.columns])

# ---------- 4) write to Oracle ----------
def write_oracle(df, table, column_types):
    (df.write.format("jdbc")
       .option("url", JDBC_URL)
       .option("dbtable", table)
       .option("user", DB_USER)
       .option("password", DB_PASS)
       .option("driver", "oracle.jdbc.OracleDriver")
       .option("createTableColumnTypes", column_types)
       .option("truncate", "true")          # re-runs replace the rows but keep the table
       .mode("overwrite")
       .save())

write_oracle(hourly, "STREET_HOURLY", "HOUR_START VARCHAR(19), STREET_NAME VARCHAR(200)")
write_oracle(capacity, "STREET_CAPACITY", "STREET_NAME VARCHAR(200)")

print("\nSTREET_HOURLY rows  :", hourly.count())
print("STREET_CAPACITY rows:", capacity.count())
print("Done. Now create the views with views.sql\n")

spark.stop()
