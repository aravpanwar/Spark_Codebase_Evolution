#!/bin/bash
# Usage: ./download_and_filter.sh YEAR START_MONTH END_MONTH
YEAR=$1
START_MONTH=$2
END_MONTH=$3

for MONTH in $(seq -w $START_MONTH $END_MONTH); do
    RAW_DIR="/home/arav/projects/data_analytics/gharchive_${YEAR}_${MONTH}"
    mkdir -p "$RAW_DIR"

    echo "📥 Downloading GHArchive data for $YEAR-$MONTH..."

    # Loop over days and hours
    for DAY in $(seq -w 1 31); do
        for HOUR in $(seq 0 23); do
            FILE="${YEAR}-${MONTH}-${DAY}-${HOUR}.json.gz"
            URL="https://data.gharchive.org/$FILE"
            wget -c "$URL" -P "$RAW_DIR" || echo " $FILE not found, skipping..."
        done
    done

    echo "Download complete for $YEAR-$MONTH"

    # Filter Spark events
    echo " Filtering Apache Spark events..."
    python3 filter_spark_events_v3.py "$RAW_DIR"

    # Delete raw JSONs
    echo " Deleting raw JSON files..."
    rm -rf "$RAW_DIR"
    echo "Done deleting raw files for $YEAR-$MONTH"
done

echo "All done from $START_MONTH to $END_MONTH $YEAR!"
