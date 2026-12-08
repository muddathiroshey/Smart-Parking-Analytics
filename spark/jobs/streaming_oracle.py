import os
from pyspark.sql import SparkSession, functions as F, types as T

KAFKA = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "parking-clean")
JDBC_URL = os.getenv("ORACLE_URL", "jdbc:oracle:thin:@//oracle:1521/FREEPDB1")
TZ = "Australia/Melbourne"
CKPT = "/tmp/ckpt-parking-oracle"

spark = SparkSession.builder.appName("SmartParkingStreamingOracle").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

schema = T.StructType([T.StructField(n, T.StringType()) for n in
    ["event_id","zone_number","bay_id","event_type","event_time","street_name",
     "sign","duration_minutes","ingest_time","processed_at"]])

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", KAFKA)
       .option("subscribe", TOPIC)
       .option("startingOffsets", "earliest")
       .option("maxOffsetsPerTrigger", 20000)
       .load())

events = (raw.select(F.from_json(F.col("value").cast("string"), schema).alias("e"))
          .select("e.*")
          .filter(F.col("event_type").isin("entry", "exit"))
          .withColumn("event_ts", F.to_timestamp("event_time"))
          .withColumn("local_ts", F.from_utc_timestamp("event_ts", TZ))
          .withColumn("duration", F.regexp_replace("duration_minutes", ",", "").cast("double"))
          .withWatermark("event_ts", "7 days")
          .dropDuplicates(["event_id"]))

def jdbc_conn():
    jvm = spark._sc._gateway.jvm
    cl = jvm.java.lang.Thread.currentThread().getContextClassLoader()
    drv = jvm.java.lang.Class.forName('oracle.jdbc.OracleDriver', True, cl).newInstance()
    props = jvm.java.util.Properties()
    props.setProperty('user', 'parking')
    props.setProperty('password', 'Parking_Pass_123')
    return drv.connect(JDBC_URL, props)

def process_batch(df, batch_id):
    if df.rdd.isEmpty():
        return
    is_entry = F.col("event_type") == "entry"
    is_exit = F.col("event_type") == "exit"
    valid = is_entry & (F.col("duration") > 0)
    hourly = (df.withColumn("hour_start", F.date_format("local_ts", "yyyy-MM-dd HH:00:00"))
              .groupBy("hour_start", "street_name")
              .agg(F.sum(is_entry.cast("int")).alias("entries"),
                   F.sum(is_exit.cast("int")).alias("exits"),
                   F.sum(F.when(valid, F.col("duration")).otherwise(0.0)).alias("dur_sum"),
                   F.sum(valid.cast("int")).alias("dur_cnt")))
    rows = hourly.collect()
    bays = df.groupBy("street_name").agg(F.countDistinct("bay_id").alias("bays")).collect()
    conn = jdbc_conn()
    try:
        conn.setAutoCommit(False)
        m = conn.prepareStatement(
            "MERGE INTO STREET_HOURLY t USING (SELECT ? HS, ? SN FROM dual) s "
            "ON (t.HOUR_START = s.HS AND t.STREET_NAME = s.SN) "
            "WHEN MATCHED THEN UPDATE SET t.ENTRIES = t.ENTRIES + ?, t.EXITS = t.EXITS + ?, "
            "t.DUR_SUM = t.DUR_SUM + ?, t.DUR_CNT = t.DUR_CNT + ?, t.NET_CHANGE = t.NET_CHANGE + ? "
            "WHEN NOT MATCHED THEN INSERT (HOUR_START, STREET_NAME, ENTRIES, EXITS, DUR_SUM, DUR_CNT, NET_CHANGE) "
            "VALUES (s.HS, s.SN, ?, ?, ?, ?, ?)")
        for r in rows:
            e, x, ds, dc = int(r["entries"]), int(r["exits"]), float(r["dur_sum"]), int(r["dur_cnt"])
            vals = [(1, r["hour_start"]), (2, r["street_name"])]
            for i, v in vals: m.setString(i, v)
            m.setLong(3, e); m.setLong(4, x); m.setDouble(5, ds); m.setLong(6, dc); m.setLong(7, e - x)
            m.setLong(8, e); m.setLong(9, x); m.setDouble(10, ds); m.setLong(11, dc); m.setLong(12, e - x)
            m.executeUpdate()
        c = conn.prepareStatement(
            "MERGE INTO STREET_CAPACITY t USING (SELECT ? SN FROM dual) s ON (t.STREET_NAME = s.SN) "
            "WHEN MATCHED THEN UPDATE SET t.BAYS = GREATEST(t.BAYS, ?) "
            "WHEN NOT MATCHED THEN INSERT (STREET_NAME, BAYS) VALUES (s.SN, ?)")
        for r in bays:
            c.setString(1, r["street_name"]); c.setLong(2, int(r["bays"])); c.setLong(3, int(r["bays"]))
            c.executeUpdate()
        conn.commit()
        print(f"batch {batch_id}: {len(rows)} hourly rows merged")
    finally:
        conn.close()

(events.writeStream
 .foreachBatch(process_batch)
 .option("checkpointLocation", CKPT)
 .trigger(processingTime="10 seconds")
 .start()
 .awaitTermination())

