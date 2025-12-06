import sys, shutil, os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

input_dir, output_dir = sys.argv[1], sys.argv[2]
spark = SparkSession.builder.appName("FilterSparkEvents").getOrCreate()

df = spark.read.json(f"{input_dir}/*.json.gz")
total = df.count()
spark_events = df.filter(col("repo.name") == "apache/spark")
filtered = spark_events.count()

print(f"📦 Total events: {total}")
print(f"🚀 Apache Spark events: {filtered}")

spark_events.write.json(output_dir, mode="overwrite", compression="gzip")
print(f"✅ Spark events saved to {output_dir}")

# Delete raw files
print("🗑 Deleting raw JSON files...")
shutil.rmtree(input_dir, ignore_errors=True)
print(f"🗑 Done deleting raw files for {input_dir.split('_')[-1]}")

spark.stop()
