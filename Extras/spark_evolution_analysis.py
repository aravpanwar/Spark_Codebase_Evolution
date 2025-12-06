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

# Filter for Apache Spark repository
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
    
    # Unique contributors over time
    contributors_timeline = spark_events.groupBy(
        date_format("created_at", "yyyy-MM").alias("month"),
        "actor.login"
    ).count().groupBy("month").agg(
        count("actor.login").alias("unique_contributors"),
        count("*").alias("total_contributions")
    ).orderBy("month")
    
    print("Contributor growth timeline:")
    contributors_timeline.show(truncate=False)
    
    # Top contributors
    top_contributors = spark_events.groupBy("actor.login").agg(
        count("*").alias("total_events"),
        countDistinct("type").alias("event_types")
    ).orderBy(desc("total_events")).limit(10)
    
    print("Top 10 most active contributors:")
    top_contributors.show(truncate=False)
    
    print("\n" + "="*60)
    print("2. MODULE EVOLUTION & MATURITY (Code Churn Analysis)")
    print("="*60)
    
    # Analyze push events for code changes
    push_events = spark_events.filter(col("type") == "PushEvent")
    push_count = push_events.count()
    print(f"Push events (code changes): {push_count:,}")
    
    if push_count > 0:
        # Extract file changes from commits
        file_changes = push_events.select(
            col("created_at"),
            col("actor.login").alias("author"),
            explode(col("payload.commits")).alias("commit")
        ).select(
            col("created_at"),
            col("author"), 
            explode(col("commit.files")).alias("file")
        ).select(
            col("created_at"),
            col("author"),
            col("file.filename"),
            col("file.additions"),
            col("file.deletions"),
            col("file.status")
        )
        
        # Categorize by Spark modules (as mentioned in your paper)
        module_analysis = file_changes.withColumn(
            "module",
            when(col("filename").contains("/sql/") | col("filename").contains("org/apache/spark/sql"), "Spark SQL")
            .when(col("filename").contains("/core/") | col("filename").contains("org/apache/spark/core"), "Spark Core")
            .when(col("filename").contains("/mllib/") | col("filename").contains("org/apache/spark/mllib"), "MLlib")
            .when(col("filename").contains("/streaming/") | col("filename").contains("org/apache/spark/streaming"), "Streaming")
            .when(col("filename").contains("/graphx/"), "GraphX")
            .when(col("filename").contains("/sparkr/"), "SparkR")
            .otherwise("Other")
        )
        
        # Module summary
        module_summary = module_analysis.groupBy("module").agg(
            sum("additions").alias("total_additions"),
            sum("deletions").alias("total_deletions"),
            count("*").alias("file_changes"),
            countDistinct("author").alias("contributors")
        ).orderBy(desc("file_changes"))
        
        print("Code changes by Spark module:")
        module_summary.show(truncate=False)
        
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
    
    print("\n" + "="*60)
    print("3. COMMUNITY DYNAMICS & EFFICIENCY")
    print("="*60)
    
    # Event type distribution
    event_analysis = spark_events.groupBy("type").agg(
        count("*").alias("count"),
        countDistinct("actor.login").alias("unique_actors")
    ).orderBy(desc("count"))
    
    print("GitHub event types distribution:")
    event_analysis.show(truncate=False)
    
    # PR analysis for efficiency metrics
    pr_events = spark_events.filter(col("type") == "PullRequestEvent")
    pr_analysis = pr_events.groupBy("payload.action").count().orderBy(desc("count"))
    
    print("Pull Request activity:")
    pr_analysis.show(truncate=False)
    
    # Generate visualizations
    print("\nGENERATING VISUALIZATIONS...")
    
    # Convert to pandas for plotting
    contributors_pd = contributors_timeline.limit(12).toPandas()
    modules_pd = module_summary.filter(col("module") != "Other").toPandas()
    events_pd = event_analysis.toPandas()
    
    # Create comprehensive dashboard
    plt.style.use('seaborn-v0_8')
    fig, axes = plt.subplots(2, 2, figsize=(16, 12))
    
    # Plot 1: Contributor activity over time
    if not contributors_pd.empty and len(contributors_pd) > 1:
        axes[0,0].plot(contributors_pd['month'], contributors_pd['unique_contributors'], marker='o', linewidth=2, markersize=6)
        axes[0,0].set_title('Contributor Growth Over Time\n(Sustainable Growth Trajectory)', fontweight='bold')
        axes[0,0].set_xlabel('Month')
        axes[0,0].set_ylabel('Unique Contributors')
        axes[0,0].tick_params(axis='x', rotation=45)
        axes[0,0].grid(True, alpha=0.3)
    
    # Plot 2: Module activity (code changes)
    if not modules_pd.empty:
        axes[0,1].bar(modules_pd['module'], modules_pd['file_changes'], color='skyblue', alpha=0.8)
        axes[0,1].set_title('File Changes by Spark Module\n(Module Evolution & Maturity)', fontweight='bold')
        axes[0,1].set_ylabel('Number of File Changes')
        axes[0,1].tick_params(axis='x', rotation=45)
        axes[0,1].grid(True, alpha=0.3)
    
    # Plot 3: Code additions vs deletions by module
    if not modules_pd.empty:
        x = range(len(modules_pd))
        width = 0.35
        axes[1,0].bar(x, modules_pd['total_additions'], width, label='Additions', color='green', alpha=0.7)
        axes[1,0].bar([i + width for i in x], modules_pd['total_deletions'], width, label='Deletions', color='red', alpha=0.7)
        axes[1,0].set_title('Code Changes: Additions vs Deletions\n(Code Churn Analysis)', fontweight='bold')
        axes[1,0].set_ylabel('Lines of Code')
        axes[1,0].set_xticks([i + width/2 for i in x])
        axes[1,0].set_xticklabels(modules_pd['module'], rotation=45)
        axes[1,0].legend()
        axes[1,0].grid(True, alpha=0.3)
    
    # Plot 4: Event type distribution
    if not events_pd.empty:
        axes[1,1].pie(events_pd['count'], labels=events_pd['type'], autopct='%1.1f%%', startangle=90)
        axes[1,1].set_title('GitHub Event Distribution\n(Community Activity Patterns)', fontweight='bold')
    
    plt.suptitle('Apache Spark Codebase Evolution Analysis\nBased on Literature Review Metrics', fontsize=16, fontweight='bold')
    plt.tight_layout()
    plt.savefig('spark_evolution_dashboard.png', dpi=150, bbox_inches='tight')
    print("Dashboard saved as 'spark_evolution_dashboard.png'")

print(f"\nANALYSIS COMPLETE!")
print(f"Processed {total_events:,} total GitHub events")
print(f"Found {spark_count:,} Apache Spark events")
print(f"Generated comprehensive analysis matching literature review focus areas")

spark.stop()
