#!/usr/bin/env python3
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import matplotlib.pyplot as plt
import seaborn as sns
import os

print("Starting Apache Spark Evolution Analysis - Using Backup Data")
print("Analyzing: Sustainable Growth, Module Evolution, Community Patterns")

# Initialize Spark
spark = SparkSession.builder \
    .appName("SparkEvolution") \
    .config("spark.driver.memory", "2g") \
    .config("spark.executor.memory", "2g") \
    .getOrCreate()

# Read from the backup file
backup_path = "/home/arav/projects/data_analytics/spark_events_backup.json.gz"
print(f"Reading backup data from: {backup_path}")

# Check if file exists
if not os.path.exists(backup_path):
    print(f"ERROR: Backup file not found at {backup_path}")
    spark.stop()
    exit(1)

# Read the backup data
df = spark.read.json(backup_path)
total_events = df.count()
print(f"Total events in backup: {total_events:,}")

# Show schema to understand the data structure
print("\nData Schema:")
df.printSchema()

# Show sample data to understand content
print("\nSample records:")
df.limit(5).show(truncate=False)

# Check what repositories are in the data
print("\nTop repositories in dataset:")
top_repos = df.groupBy("repo.name").count().orderBy(desc("count")).limit(10)
top_repos.show(truncate=False)

# Filter for Apache Spark repository (case insensitive)
spark_events = df.filter(lower(col("repo.name")).contains("spark"))
spark_count = spark_events.count()
print(f"\nApache Spark related events found: {spark_count:,}")

if spark_count == 0:
    print("No Spark events found. Showing available Spark-related repos:")
    spark_repos = df.filter(lower(col("repo.name")).contains("spark")).select("repo.name").distinct()
    spark_repos.show(truncate=False)
else:
    print("\n" + "="*60)
    print("1. SUSTAINABLE GROWTH TRAJECTORY (Contributor Analysis)")
    print("="*60)
    
    # Convert timestamp and analyze by month
    spark_events = spark_events.withColumn("created_at", to_timestamp(col("created_at")))
    
    # Unique contributors over time - FIXED: Use countDistinct function
    contributors_timeline = spark_events.groupBy(
        date_format("created_at", "yyyy-MM").alias("month"),
        col("actor.login").alias("contributor")
    ).count().groupBy("month").agg(
        countDistinct("contributor").alias("unique_contributors"),  # FIXED
        count("*").alias("total_contributions")
    ).orderBy("month")
    
    print("Contributor growth timeline:")
    contributors_timeline.show(truncate=False)
    
    # Top contributors - FIXED: Use countDistinct function
    top_contributors = spark_events.groupBy(col("actor.login").alias("contributor")).agg(
        count("*").alias("total_events"),
        countDistinct("type").alias("event_types")  # FIXED
    ).orderBy(desc("total_events")).limit(15)
    
    print("Top 15 most active contributors:")
    top_contributors.show(truncate=False)
    
    print("\n" + "="*60)
    print("2. EVENT TYPE ANALYSIS")
    print("="*60)
    
    # Event type distribution - FIXED: Use countDistinct function
    event_analysis = spark_events.groupBy("type").agg(
        count("*").alias("count"),
        countDistinct("actor.login").alias("unique_actors")  # FIXED
    ).orderBy(desc("count"))
    
    print("GitHub event types distribution:")
    event_analysis.show(truncate=False)
    
    # Analyze push events for code changes
    push_events = spark_events.filter(col("type") == "PushEvent")
    push_count = push_events.count()
    print(f"Push events (code changes): {push_count:,}")
    
    # Analyze pull requests
    pr_events = spark_events.filter(col("type").contains("PullRequest"))
    pr_count = pr_events.count()
    print(f"Pull Request events: {pr_count:,}")
    
    if push_count > 0:
        print("\n" + "="*60)
        print("3. CODE CHANGE ANALYSIS")
        print("="*60)
        
        try:
            # Show push event structure
            print("Push event payload structure:")
            push_events.select("payload").limit(1).show(truncate=False)
            
            # Extract commit information
            commits_data = push_events.select(
                col("created_at"),
                col("actor.login").alias("author"),
                explode(col("payload.commits")).alias("commit")
            )
            
            print("Commits extracted:")
            commits_data.limit(5).show(truncate=False)
            
            # Count commits per author
            commit_stats = commits_data.groupBy("author").agg(
                count("*").alias("commits")
            ).orderBy(desc("commits"))
            
            print("Top committers:")
            commit_stats.show(truncate=False)
            
        except Exception as e:
            print(f"Error processing push events: {e}")
    
    print("\n" + "="*60)
    print("4. TEMPORAL ANALYSIS")
    print("="*60)
    
    # Activity by hour of day
    hourly_activity = spark_events.groupBy(
        hour("created_at").alias("hour_of_day")
    ).agg(
        count("*").alias("events")
    ).orderBy("hour_of_day")
    
    print("Activity by hour of day:")
    hourly_activity.show(truncate=False)
    
    # Activity by day of week
    daily_activity = spark_events.groupBy(
        date_format("created_at", "EEEE").alias("day_of_week")
    ).agg(
        count("*").alias("events")
    )
    
    # Add numeric ordering for days
    daily_activity = daily_activity.withColumn(
        "day_order", 
        when(col("day_of_week") == "Sunday", 1)
        .when(col("day_of_week") == "Monday", 2)
        .when(col("day_of_week") == "Tuesday", 3)
        .when(col("day_of_week") == "Wednesday", 4)
        .when(col("day_of_week") == "Thursday", 5)
        .when(col("day_of_week") == "Friday", 6)
        .when(col("day_of_week") == "Saturday", 7)
    ).orderBy("day_order")
    
    print("Activity by day of week:")
    daily_activity.select("day_of_week", "events").show(truncate=False)
    
    # Generate visualizations
    print("\nGENERATING VISUALIZATIONS...")
    
    try:
        # Convert to pandas for plotting
        contributors_pd = contributors_timeline.toPandas()
        events_pd = event_analysis.toPandas()
        hourly_pd = hourly_activity.toPandas()
        top_contributors_pd = top_contributors.limit(10).toPandas()
        
        # Create comprehensive dashboard
        plt.style.use('seaborn-v0_8')
        fig, axes = plt.subplots(2, 2, figsize=(16, 12))
        
        # Plot 1: Contributor activity over time
        if not contributors_pd.empty:
            if len(contributors_pd) > 1:
                axes[0,0].plot(contributors_pd['month'], contributors_pd['unique_contributors'], 
                              marker='o', linewidth=2, markersize=6, label='Unique Contributors')
                axes[0,0].plot(contributors_pd['month'], contributors_pd['total_contributions'], 
                              marker='s', linewidth=2, markersize=6, label='Total Contributions')
                axes[0,0].set_title('Contributor Activity Over Time', fontweight='bold')
                axes[0,0].set_xlabel('Month')
                axes[0,0].set_ylabel('Count')
                axes[0,0].tick_params(axis='x', rotation=45)
                axes[0,0].legend()
                axes[0,0].grid(True, alpha=0.3)
            else:
                axes[0,0].text(0.5, 0.5, 'Insufficient timeline data', 
                              ha='center', va='center', transform=axes[0,0].transAxes)
                axes[0,0].set_title('Contributor Activity Over Time', fontweight='bold')
        
        # Plot 2: Event type distribution
        if not events_pd.empty:
            axes[0,1].pie(events_pd['count'], labels=events_pd['type'], autopct='%1.1f%%', 
                         startangle=90, textprops={'fontsize': 8})
            axes[0,1].set_title('GitHub Event Distribution', fontweight='bold')
        
        # Plot 3: Hourly activity
        if not hourly_pd.empty:
            axes[1,0].bar(hourly_pd['hour_of_day'], hourly_pd['events'], alpha=0.7)
            axes[1,0].set_title('Activity by Hour of Day', fontweight='bold')
            axes[1,0].set_xlabel('Hour of Day (UTC)')
            axes[1,0].set_ylabel('Number of Events')
            axes[1,0].grid(True, alpha=0.3)
        
        # Plot 4: Top contributors bar chart
        if not top_contributors_pd.empty:
            axes[1,1].barh(top_contributors_pd['contributor'], top_contributors_pd['total_events'])
            axes[1,1].set_title('Top 10 Contributors', fontweight='bold')
            axes[1,1].set_xlabel('Number of Events')
        
        plt.suptitle(f'Apache Spark Evolution Analysis ({spark_count:,} events)', fontsize=16, fontweight='bold')
        plt.tight_layout()
        plt.savefig('spark_evolution_dashboard.png', dpi=150, bbox_inches='tight')
        print("Dashboard saved as 'spark_evolution_dashboard.png'")
        
    except Exception as e:
        print(f"Error generating visualizations: {e}")

print(f"\nANALYSIS COMPLETE!")
print(f"Processed {total_events:,} total events in backup")
print(f"Found {spark_count:,} Apache Spark related events")

# Show final summary
if spark_count > 0:
    print("\n" + "="*60)
    print("SUMMARY STATISTICS")
    print("="*60)
    print(f"Total Spark events: {spark_count:,}")
    print(f"Unique contributors: {spark_events.select('actor.login').distinct().count()}")
    print(f"Event types: {spark_events.select('type').distinct().count()}")
    
    # Date range
    date_range = spark_events.agg(
        min("created_at").alias("first_event"),
        max("created_at").alias("last_event")
    ).collect()[0]
    print(f"Date range: {date_range['first_event']} to {date_range['last_event']}")

spark.stop()
