from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# Initialize Spark
spark = SparkSession.builder \
    .appName("BackupSpark") \
    .config("spark.driver.memory", "4g") \
    .getOrCreate()

# Path for current month (January)
INPUT_PATH = "/home/arav/projects/data_analytics/gharchive_2024_jan/*.json.gz"
OUTPUT_PATH = "/home/arav/projects/data_analytics/spark_events_backup_jan"

print("Reading JSON files...")
df = spark.read.json(INPUT_PATH)

total_events = df.count()
print(f"Total events loaded: {total_events:,}")

# Filter for apache/spark repo
spark_events = df.filter(col("repo.name") == "apache/spark")
spark_event_count = spark_events.count()
print(f"Apache Spark events: {spark_event_count:,}")

# Save compressed backup
spark_events.write.json(OUTPUT_PATH, compression="gzip", mode="overwrite")
print(f"✅ Backup complete — saved to {OUTPUT_PATH}")

spark.stop()
