#!/usr/bin/env python3
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import matplotlib.pyplot as plt
import seaborn as sns

print("Starting Apache Spark Evolution Analysis - Based on Literature Review")
print("Analyzing: Sustainable Growth, Module Evolution, Community Patterns")

# Initialize Spark
spark = SparkSession.builder \
    .appName("SparkEvolution") \
    .config("spark.driver.memory", "2g") \
    .config("spark.executor.memory", "2g") \
    .getOrCreate()

# Read data
print("Reading GHArchive data...")
df = spark.read.json("gharchive_data/*.json.gz")
total_events = df.count()
print(f"Total GitHub events loaded: {total_events:,}")

# First, let's examine the schema to understand the data structure
print("\nData schema:")
df.printSchema()

# Show sample data to understand the structure
print("\nSample data:")
df.select("type", "repo", "actor").limit(5).show(truncate=False)

# Filter for Apache Spark repository - using the correct column path
spark_events = df.filter(col("repo.name") == "apache/spark")
spark_count = spark_events.count()
print(f"Apache Spark events found: {spark_count:,}")

if spark_count == 0:
    print("No Spark events found in this dataset.")
    print("Top 10 repositories in dataset:")
    top_repos = df.groupBy("repo.name").count().orderBy(desc("count")).limit(10)
    top_repos.show(truncate=False)
else:
    print("\n" + "="*60)
    print("1. SUSTAINABLE GROWTH TRAJECTORY (Contributor Analysis)")
    print("="*60)
    
    # Show sample Spark events to understand structure
    print("Sample Spark events:")
    spark_events.select("type", "actor", "created_at").limit(5).show(truncate=False)
    
    # Unique contributors over time - using correct column reference
    contributors_timeline = spark_events.groupBy(
        date_format("created_at", "yyyy-MM").alias("month"),
        col("actor.login").alias("contributor")
    ).count().groupBy("month").agg(
        count("contributor").alias("unique_contributors"),
        count("*").alias("total_contributions")
    ).orderBy("month")
    
    print("Contributor growth timeline:")
    contributors_timeline.show(truncate=False)
    
    # Top contributors
    top_contributors = spark_events.groupBy(col("actor.login").alias("contributor")).agg(
        count("*").alias("total_events"),
        countDistinct("type").alias("event_types")
    ).orderBy(desc("total_events")).limit(10)
    
    print("Top 10 most active contributors:")
    top_contributors.show(truncate=False)
    
    print("\n" + "="*60)
    print("2. EVENT TYPE ANALYSIS")
    print("="*60)
    
    # Event type distribution
    event_analysis = spark_events.groupBy("type").agg(
        count("*").alias("count"),
        countDistinct("actor.login").alias("unique_actors")
    ).orderBy(desc("count"))
    
    print("GitHub event types distribution:")
    event_analysis.show(truncate=False)
    
    # Analyze push events for code changes if they exist
    push_events = spark_events.filter(col("type") == "PushEvent")
    push_count = push_events.count()
    print(f"Push events (code changes): {push_count:,}")
    
    if push_count > 0:
        print("\n" + "="*60)
        print("3. CODE CHANGE ANALYSIS")
        print("="*60)
        
        # Show sample push event structure
        print("Sample push event payload structure:")
        push_events.select("payload").limit(2).show(truncate=False)
        
        # Extract file changes from commits - handle nested structure carefully
        try:
            # First, explode commits from push events
            commits_exploded = push_events.select(
                col("created_at"),
                col("actor.login").alias("author"),
                explode(col("payload.commits")).alias("commit")
            )
            
            # Then explode files from commits
            file_changes = commits_exploded.select(
                col("created_at"),
                col("author"),
                explode(col("commit.files")).alias("file")
            ).select(
                col("created_at"),
                col("author"),
                col("file.filename"),
                col("file.additions"),
                col("file.deletions")
            )
            
            print("Sample file changes:")
            file_changes.limit(5).show(truncate=False)
            
            # File type analysis
            file_ext_analysis = file_changes.withColumn(
                "file_extension",
                regexp_extract(col("filename"), r"\.([^\.]+)$", 1)
            ).filter(length(col("file_extension")) > 0)
            
            language_stats = file_ext_analysis.groupBy("file_extension").agg(
                count("*").alias("changes"),
                sum("additions").alias("additions"),
                sum("deletions").alias("deletions")
            ).orderBy(desc("changes"))
            
            print("File types/languages changed:")
            language_stats.show(truncate=False)
            
        except Exception as e:
            print(f"Error processing file changes: {e}")
            print("This might be due to schema differences in the data")
    
    # Generate basic visualizations
    print("\nGENERATING VISUALIZATIONS...")
    
    try:
        # Convert to pandas for plotting
        contributors_pd = contributors_timeline.limit(12).toPandas()
        events_pd = event_analysis.toPandas()
        
        # Create basic dashboard
        plt.style.use('seaborn-v0_8')
        fig, axes = plt.subplots(1, 2, figsize=(15, 6))
        
        # Plot 1: Contributor activity over time
        if not contributors_pd.empty and len(contributors_pd) > 1:
            axes[0].plot(contributors_pd['month'], contributors_pd['unique_contributors'], marker='o', linewidth=2, markersize=6)
            axes[0].set_title('Contributor Growth Over Time', fontweight='bold')
            axes[0].set_xlabel('Month')
            axes[0].set_ylabel('Unique Contributors')
            axes[0].tick_params(axis='x', rotation=45)
            axes[0].grid(True, alpha=0.3)
        
        # Plot 2: Event type distribution
        if not events_pd.empty:
            axes[1].pie(events_pd['count'], labels=events_pd['type'], autopct='%1.1f%%', startangle=90)
            axes[1].set_title('GitHub Event Distribution', fontweight='bold')
        
        plt.suptitle('Apache Spark Codebase Evolution Analysis', fontsize=16, fontweight='bold')
        plt.tight_layout()
        plt.savefig('spark_evolution_dashboard.png', dpi=150, bbox_inches='tight')
        print("Dashboard saved as 'spark_evolution_dashboard.png'")
        
    except Exception as e:
        print(f"Error generating visualizations: {e}")

print(f"\nANALYSIS COMPLETE!")
print(f"Processed {total_events:,} total GitHub events")
print(f"Found {spark_count:,} Apache Spark events")

spark.stop()
