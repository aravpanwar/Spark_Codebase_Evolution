#!/bin/bash
set -e

# Activate Python environment
source spark_env/bin/activate

BASE_DIR="/home/arav/projects/data_analytics"
TARGET_DIR="$BASE_DIR/gharchive_2024_apr_may"
SPARK_FILTER_DIR_PREFIX="gharchive_2024"

mkdir -p "$TARGET_DIR"

# Months to process
for MONTH in 04 05; do
    echo "🚀 Starting month $MONTH 2024..."

    MONTH_DIR="$TARGET_DIR/2024-$MONTH"
    mkdir -p "$MONTH_DIR"

    # Download hourly files
    for DAY in $(seq -w 01 31); do
        for HOUR in $(seq 0 23); do
            FILE="2024-$MONTH-$DAY-$HOUR.json.gz"
            URL="https://data.gharchive.org/$FILE"
            echo "⬇️  Downloading $FILE..."
            wget -c "$URL" -P "$MONTH_DIR" || echo "⚠️  Failed $FILE, skipping..."
        done
    done

    # Run Spark filter
    echo "⚡ Filtering Spark events for 2024-$MONTH..."
    python3 <<EOF
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
import os

spark = SparkSession.builder.appName("BackupSpark").getOrCreate()

input_path = "$MONTH_DIR/*.json.gz"
output_path = "$BASE_DIR/${SPARK_FILTER_DIR_PREFIX}_${MONTH}_spark_filtered"

df = spark.read.json(input_path)
print(f"Total events loaded: {df.count():,}")

spark_events = df.filter(col("repo.name") == "apache/spark")
print(f"Apache Spark events found: {spark_events.count():,}")

spark_events.write.json(output_path, compression="gzip", mode="overwrite")
print(f"✅ Spark events saved to {output_path}")

spark.stop()
EOF

    # Delete raw JSON files after processing month
    echo "🗑 Deleting raw JSON files for 2024-$MONTH..."
    rm -rf "$MONTH_DIR"
    echo "🗑 Done deleting raw files for 2024-$MONTH"
    echo "🎉 Completed month $MONTH 2024!"
done

echo "✅ All done for April and May 2024!"

