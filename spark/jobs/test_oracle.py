"""
Smoke test: can Spark reach Oracle?
Prints one row with the word "connected" if the JDBC connection works.
"""
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("oracle-test").getOrCreate()

df = (spark.read.format("jdbc")
      .option("url", "jdbc:oracle:thin:@//oracle:1521/FREEPDB1")   # "oracle" = the compose service name
      .option("dbtable", "(SELECT 'connected' AS status FROM dual) t")
      .option("user", "parking")
      .option("password", "Parking_Pass_123")
      .option("driver", "oracle.jdbc.OracleDriver")
      .load())

df.show()
spark.stop()
