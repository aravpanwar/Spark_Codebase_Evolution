from pyspark.sql import SparkSession
from pyspark.sql.functions import *

# Create safe backup of Spark events
spark = SparkSession.builder.appName("BackupSpark").getOrCreate()

# Read all data
df = spark.read.json("gharchive_data/*.json.gz")
print(f"Total events: {df.count():,}")

# Filter for Spark only
spark_events = df.filter(col("repo.name") == "apache/spark")
print(f"Spark events: {spark_events.count():,}")

# Save JUST Spark events
spark_events.write.json("spark_events_backup.json.gz", compression="gzip", mode="overwrite")
print("✅ Spark events saved to spark_events_backup.json.gz")

spark.stop()
