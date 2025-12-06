#!/bin/bash
set -e  # Exit on first error

# Create base output directory
mkdir -p gharchive_2024_04_spark_filtered
mkdir -p gharchive_2024_05_spark_filtered

download_and_verify() {
    local date_hour=$1
    local retries=5
    local success=false
    local file="raw_${date_hour}.json.gz"

    for ((i=1; i<=retries; i++)); do
        echo "⬇️  Download attempt $i for $date_hour..."
        wget -q --show-progress -O "$file" "https://data.gharchive.org/${date_hour}.json.gz" && success=true || success=false

        if [ "$success" = true ] && [ -s "$file" ]; then
            echo "✅ Downloaded $file successfully."
            break
        else
            echo "⚠️  Failed attempt $i for $date_hour. Retrying in 5s..."
            sleep 5
        fi
    done

    if [ "$success" = false ]; then
        echo "❌ Could not download $date_hour after $retries attempts."
        exit 1
    fi
}

filter_month() {
    local month=$1
    local output_dir="gharchive_2024_${month}_spark_filtered"

    echo "🚀 Starting month ${month} 2024..."
    for day in $(seq -w 1 30); do
        for hour in $(seq -w 0 23); do
            date_hour="2024-${month}-${day}-${hour}"
            download_and_verify "$date_hour"

            echo "🧹 Filtering $date_hour..."
            zcat "raw_${date_hour}.json.gz" | \
                grep -E '("type":"PushEvent"|"type":"PullRequestEvent"|"type":"IssuesEvent")' \
                > "${output_dir}/${date_hour}_filtered.json"

            rm "raw_${date_hour}.json.gz"
        done
    done
    echo "✅ Finished month ${month}."
}

# Run April and May
filter_month 04
filter_month 05

