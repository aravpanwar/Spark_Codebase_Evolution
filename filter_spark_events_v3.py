#!/usr/bin/env python3
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

if len(sys.argv) < 2:
    print("Usage: python3 filter_spark_events.py /path/to/raw_data_folder")
    sys.exit(1)

RAW_DIR = sys.argv[1]
OUTPUT_DIR = RAW_DIR + "_spark_filtered"

spark = SparkSession.builder.appName("FilterSparkEvents").getOrCreate()

# Read all GHArchive JSONs for the month
df = spark.read.json(f"{RAW_DIR}/*.json.gz")
print(f"Total events loaded: {df.count():,}")

# Filter only Apache Spark events
spark_events = df.filter(col("repo.name") == "apache/spark")
print(f"Apache Spark events found: {spark_events.count():,}")

# Save only Spark events
spark_events.write.json(OUTPUT_DIR, compression="gzip", mode="overwrite")
print(f"Spark events saved to {OUTPUT_DIR}")

spark.stop()
