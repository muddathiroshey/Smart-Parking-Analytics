from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, TimestampType

spark = SparkSession.builder.appName("lesson3").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("event_id", StringType()),
    StructField("zone_number", IntegerType()),
    StructField("bay_id", StringType()),
    StructField("event_type", StringType()),
    StructField("event_time", TimestampType()),
    StructField("ingest_time", TimestampType()),
    StructField("lat", DoubleType()),
    StructField("lon", DoubleType()),
])

events = spark.readStream.schema(schema).json("/tmp/input")

counts = events.groupBy("event_type").count()

query = (counts.writeStream
    .outputMode("complete")
    .format("console")
    .option("checkpointLocation", "/tmp/ckpt")
    .start())

query.awaitTermination()
