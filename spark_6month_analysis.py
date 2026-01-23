#!/usr/bin/env python3
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, month, year, countDistinct, to_timestamp, dayofmonth, hour, weekofyear, dayofweek, mean, expr, sum as spark_sum, when
from pyspark.sql.types import StructType, StructField, StringType, BooleanType
from functools import reduce
import matplotlib.pyplot as plt
import pandas as pd
import os
import sys
from datetime import datetime

# ============================================================
# TERMINAL FORMATTING CLASS
# ============================================================
class TerminalFormatter:
    RESET = "\033[0m"
    BOLD = "\033[1m"
    GREEN = "\033[92m"
    BLUE = "\033[94m"
    YELLOW = "\033[93m"
    RED = "\033[91m"
    CYAN = "\033[96m"
    MAGENTA = "\033[95m"
    
    BOX_TOP_LEFT = "╭"
    BOX_TOP_RIGHT = "╮"
    BOX_BOTTOM_LEFT = "╰"
    BOX_BOTTOM_RIGHT = "╯"
    BOX_HORIZONTAL = "─"
    BOX_VERTICAL = "│"
    
    @classmethod
    def header(cls, text):
        width = len(text) + 4
        top_line = cls.CYAN + cls.BOX_TOP_LEFT + cls.BOX_HORIZONTAL * (width - 2) + cls.BOX_TOP_RIGHT + cls.RESET
        middle_line = cls.CYAN + cls.BOX_VERTICAL + cls.RESET + " " + cls.BOLD + text + cls.RESET + " " + cls.CYAN + cls.BOX_VERTICAL + cls.RESET
        bottom_line = cls.CYAN + cls.BOX_BOTTOM_LEFT + cls.BOX_HORIZONTAL * (width - 2) + cls.BOX_BOTTOM_RIGHT + cls.RESET
        return f"\n{top_line}\n{middle_line}\n{bottom_line}\n"
    
    @classmethod
    def success(cls, text):
        return cls.GREEN + "[SUCCESS] " + text + cls.RESET
    
    @classmethod
    def info(cls, text):
        return cls.BLUE + "[INFO] " + text + cls.RESET
    
    @classmethod
    def warning(cls, text):
        return cls.YELLOW + "[WARNING] " + text + cls.RESET
    
    @classmethod
    def error(cls, text):
        return cls.RED + "[ERROR] " + text + cls.RESET
    
    @classmethod
    def progress(cls, text):
        return cls.MAGENTA + "[PROGRESS] " + text + cls.RESET
    
    @classmethod
    def dataset_name(cls, text):
        return cls.BOLD + text + cls.RESET
    
    @classmethod
    def number(cls, num):
        return cls.GREEN + f"{num:,}" + cls.RESET
    
    @classmethod
    def highlight(cls, text):
        return cls.YELLOW + cls.BOLD + text + cls.RESET
    
    @classmethod
    def print_table(cls, data, title, headers):
        if data.empty:
            print(cls.warning(f"No data available for {title}"))
            return
            
        col_widths = [len(str(h)) for h in headers]
        for row in data.itertuples(index=False):
            for i, value in enumerate(row):
                col_widths[i] = max(col_widths[i], len(str(value)))
        
        col_widths = [w + 2 for w in col_widths]
        total_width = sum(col_widths) + len(headers) + 1
        
        print(cls.BOLD + title + cls.RESET)
        print(cls.CYAN + "┌" + "─" * (total_width - 2) + "┐" + cls.RESET)
        
        header_line = cls.CYAN + "│" + cls.RESET
        for i, header in enumerate(headers):
            header_line += f" {header:<{col_widths[i]-1}}"
        header_line += cls.CYAN + "│" + cls.RESET
        print(header_line)
        
        print(cls.CYAN + "├" + "─" * (total_width - 2) + "┤" + cls.RESET)
        
        for row in data.itertuples(index=False):
            data_line = cls.CYAN + "│" + cls.RESET
            for i, value in enumerate(row):
                data_line += f" {str(value):<{col_widths[i]-1}}"
            data_line += cls.CYAN + "│" + cls.RESET
            print(data_line)
        
        print(cls.CYAN + "└" + "─" * (total_width - 2) + "┘" + cls.RESET)

# ============================================================
# ANALYSIS INSIGHTS CLASS
# ============================================================
class AnalysisInsights:
    @staticmethod
    def analyze_contributor_trends(contributors_pd):
        insights = []
        if contributors_pd is None or contributors_pd.empty:
            return insights
            
        data = contributors_pd.copy()
        data['month_str'] = data['year'].astype(str) + '-' + data['month'].astype(str).str.zfill(2)
        
        # Growth analysis
        first_month = data['unique_contributors'].iloc[0]
        last_month = data['unique_contributors'].iloc[-1]
        growth_rate = ((last_month - first_month) / first_month * 100) if first_month > 0 else 0
        
        if growth_rate > 10:
            insights.append(f"Strong growth: Contributor count increased by {growth_rate:.1f}% over the period")
        elif growth_rate < -10:
            insights.append(f"Concerning decline: Contributor count decreased by {abs(growth_rate):.1f}%")
        else:
            insights.append(f"Stable community: Contributor count remained relatively stable ({growth_rate:.1f}% change)")
        
        # Peak analysis
        peak_month = data.loc[data['unique_contributors'].idxmax()]
        insights.append(f"Peak activity: {peak_month['unique_contributors']} contributors in {peak_month['month_str']}")
        
        # Variability analysis
        cv = (data['unique_contributors'].std() / data['unique_contributors'].mean()) * 100
        if cv > 20:
            insights.append(f"High variability: Contributor count fluctuates significantly (CV: {cv:.1f}%)")
        else:
            insights.append(f"Consistent engagement: Stable contributor patterns (CV: {cv:.1f}%)")
            
        return insights
    
    @staticmethod
    def analyze_event_patterns(event_types_pd, total_events_count):
        insights = []
        if event_types_pd is None or event_types_pd.empty:
            return insights
        
        # Code review focus
        review_events = event_types_pd[event_types_pd['type'].str.contains('Review')]['event_count'].sum()
        total_events = event_types_pd['event_count'].sum()
        review_percentage = (review_events / total_events) * 100
        
        if review_percentage > 40:
            insights.append(f"Code review heavy: {review_percentage:.1f}% of activity is review-related (mature process)")
        else:
            insights.append(f"Development focused: {review_percentage:.1f}% review activity (more coding than reviewing)")
        
        # Top event dominance
        top_event = event_types_pd.iloc[0]
        top_event_percentage = (top_event['event_count'] / total_events) * 100
        insights.append(f"Dominant activity: {top_event['type']} comprises {top_event_percentage:.1f}% of all events")
        
        # Community engagement types
        social_events = event_types_pd[event_types_pd['type'].str.contains('Watch|Fork')]['event_count'].sum()
        if social_events > 1000:
            insights.append(f"Strong community: {social_events:,} social engagement events (watches/forks)")
        
        return insights
    
    @staticmethod
    def analyze_contributor_health(top_contributors_pd, total_events_count):
        insights = []
        if top_contributors_pd is None or top_contributors_pd.empty:
            return insights
        
        # Concentration analysis
        total_top_events = top_contributors_pd['total_events'].sum()
        top_10_percentage = (total_top_events / total_events_count) * 100
        
        if top_10_percentage > 50:
            insights.append(f"High concentration: Top 10 contributors account for {top_10_percentage:.1f}% of all activity")
        else:
            insights.append(f"Distributed contributions: Healthy spread with top 10 at {top_10_percentage:.1f}%")
        
        # Diversity of activities
        avg_event_types = top_contributors_pd['activity_diversity'].mean()
        if avg_event_types >= 4:
            insights.append(f"Multi-skilled team: Top contributors average {avg_event_types:.1f} different activity types")
        else:
            insights.append(f"Specialized roles: Contributors focus on {avg_event_types:.1f} activity types on average")
        
        return insights
    
    @staticmethod
    def analyze_temporal_patterns(df_clean):
        insights = []
        
        # Daily patterns
        from pyspark.sql.functions import count as spark_count
        daily_activity = df_clean.groupBy(dayofweek("created_at").alias("day_of_week")) \
            .agg(spark_count("*").alias("daily_count")) \
            .orderBy("day_of_week") \
            .toPandas()
        
        if not daily_activity.empty:
            weekdays_avg = daily_activity[daily_activity['day_of_week'].isin([2,3,4,5,6])]['daily_count'].mean()
            weekend_avg = daily_activity[daily_activity['day_of_week'].isin([1,7])]['daily_count'].mean()
            
            if weekdays_avg > weekend_avg * 2:
                insights.append("Professional pattern: Most activity occurs on weekdays (typical work schedule)")
            else:
                insights.append("Round-the-clock: Significant weekend activity (global/distributed team)")
        
        # Hourly patterns
        hourly_activity = df_clean.groupBy(hour("created_at").alias("hour")) \
            .agg(spark_count("*").alias("hourly_count")) \
            .orderBy("hour") \
            .toPandas()
        
        if not hourly_activity.empty:
            peak_hour = hourly_activity.loc[hourly_activity['hourly_count'].idxmax()]
            insights.append(f"Peak hour: Most active at {peak_hour['hour']}:00 UTC ({peak_hour['hourly_count']:,} events)")
        
        return insights

# ============================================================
# MAIN ANALYSIS SCRIPT
# ============================================================
print(TerminalFormatter.header("APACHE SPARK 6-MONTH GITHUB ANALYSIS"))

# Configure Spark
spark = (
    SparkSession.builder
    .appName("Apache Spark 6-Month GitHub Analysis")
    .config("spark.sql.debug.maxToStringFields", "100")
    .config("spark.sql.adaptive.enabled", "true")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print(TerminalFormatter.info(f"Analysis started at {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}"))

# ============================================================
# DATA LOADING PHASE - SIMPLIFIED APPROACH
# ============================================================
print(TerminalFormatter.header("DATA LOADING PHASE"))

paths = [
    "spark_events_backup_jan",
    "gharchive_2024_02_spark_filtered", 
    "gharchive_2024_03_spark_filtered",
    "gharchive_2024_04_spark_filtered",
    "gharchive_2024_05_spark_filtered",
    "gharchive_2024_06_spark_filtered",
]

# Load each dataset separately and extract only the columns we need
clean_dfs = []

for path in paths:
    if os.path.exists(path):
        print(TerminalFormatter.progress(f"Processing {TerminalFormatter.dataset_name(path)}..."))
        try:
            # Load the raw data
            df = spark.read.json(path)
            
            # Extract only the essential columns we need
            df_clean = df.select(
                "id", 
                "type", 
                col("actor.login").alias("contributor"),
                col("repo.name").alias("repo"), 
                "created_at"
            ).filter(
                (col("repo") == "apache/spark") &
                col("contributor").isNotNull() & 
                col("created_at").isNotNull() &
                col("type").isNotNull()
            )
            
            record_count = df_clean.count()
            if record_count > 0:
                clean_dfs.append(df_clean)
                print(TerminalFormatter.success(f"Processed {TerminalFormatter.dataset_name(path)} with {TerminalFormatter.number(record_count)} valid records"))
            else:
                print(TerminalFormatter.warning(f"No valid records found in {path}"))
                
        except Exception as e:
            print(TerminalFormatter.error(f"Failed to process {path}: {str(e)}"))
    else:
        print(TerminalFormatter.warning(f"Missing dataset: {TerminalFormatter.dataset_name(path)}"))

if not clean_dfs:
    print(TerminalFormatter.error("No valid data could be processed"))
    spark.stop()
    sys.exit(1)

# ============================================================
# COMBINE CLEANED DATASETS
# ============================================================
print(TerminalFormatter.header("DATA COMBINATION PHASE"))

try:
    if len(clean_dfs) == 1:
        df_combined = clean_dfs[0]
    else:
        # Since we've already selected the same columns, we can safely union them
        df_combined = clean_dfs[0]
        for df in clean_dfs[1:]:
            df_combined = df_combined.union(df)
    
    total_count = df_combined.count()
    print(TerminalFormatter.success(f"Total combined events: {TerminalFormatter.number(total_count)}"))
    
    if total_count == 0:
        print(TerminalFormatter.error("No data found after combining"))
        spark.stop()
        sys.exit(1)

except Exception as e:
    print(TerminalFormatter.error(f"Error during data combination: {str(e)}"))
    spark.stop()
    sys.exit(1)

# ============================================================
# FINAL DATA PROCESSING
# ============================================================
print(TerminalFormatter.header("FINAL DATA PROCESSING"))

try:
    # Convert timestamp and add temporal columns
    # Convert timestamp and add temporal columns
    # FIX APPLIED: Added .filter() to strictly enforce the end date and remove July artifacts
    df_final = df_combined.withColumn("created_at", to_timestamp("created_at")) \
                         .filter(col("created_at") < "2024-07-01") \
                         .withColumn("month", month("created_at")) \
                         .withColumn("year", year("created_at")) \
                         .withColumn("day_of_week", dayofweek("created_at")) \
                         .withColumn("hour", hour("created_at")) \
                         .withColumn("week", weekofyear("created_at"))
    
    df_final.cache()
    final_count = df_final.count()
    print(TerminalFormatter.success(f"Final processed events: {TerminalFormatter.number(final_count)}"))
    
    if final_count == 0:
        print(TerminalFormatter.error("No data remaining after final processing"))
        spark.stop()
        sys.exit(1)
        
except Exception as e:
    print(TerminalFormatter.error(f"Error during final processing: {str(e)}"))
    spark.stop()
    sys.exit(1)

# ============================================================
# ANALYSIS SECTIONS
# ============================================================

# Import count function with alias
from pyspark.sql.functions import count as spark_count

# 1. Contributor Growth Analysis
print(TerminalFormatter.header("CONTRIBUTOR GROWTH ANALYSIS"))
try:
    contributors_monthly = (
        df_final.groupBy("year", "month")
        .agg(countDistinct("contributor").alias("unique_contributors"),
             spark_count("*").alias("total_contributions"),
             countDistinct("type").alias("activity_types"))
        .orderBy("year", "month")
    )
    contributors_pd = contributors_monthly.toPandas()
    TerminalFormatter.print_table(contributors_pd, "Monthly Contributor Metrics", 
                                 ["Year", "Month", "Unique Contributors", "Total Events", "Activity Types"])
except Exception as e:
    print(TerminalFormatter.error(f"Error in contributor analysis: {str(e)}"))
    contributors_pd = None

# 2. Event Type Analysis
print(TerminalFormatter.header("EVENT TYPE ANALYSIS"))
try:
    event_types = (
        df_final.groupBy("type")
        .agg(spark_count("*").alias("event_count"), countDistinct("contributor").alias("unique_actors"))
        .orderBy(col("event_count").desc())
    )
    event_types_pd = event_types.toPandas()
    TerminalFormatter.print_table(event_types_pd, "Event Type Distribution",
                                 ["Event Type", "Count", "Unique Actors"])
    
    # Event categories analysis
    event_categories = {
        'code_review': ['PullRequestReviewEvent', 'PullRequestReviewCommentEvent'],
        'development': ['PushEvent', 'PullRequestEvent', 'CreateEvent', 'DeleteEvent'],
        'discussion': ['IssueCommentEvent', 'CommitCommentEvent'],
        'community': ['WatchEvent', 'ForkEvent']
    }

    event_analysis = []
    for category, events in event_categories.items():
        count_val = df_final.filter(df_final.type.isin(events)).count()
        event_analysis.append((category, count_val, (count_val/final_count)*100))

    event_categories_pd = pd.DataFrame(event_analysis, columns=['Category', 'Count', 'Percentage'])
    TerminalFormatter.print_table(event_categories_pd, "Event Categories", 
                                 ["Category", "Count", "Percentage"])
    
except Exception as e:
    print(TerminalFormatter.error(f"Error in event type analysis: {str(e)}"))
    event_types_pd = None
    event_categories_pd = None

# 3. Contributor Health Analysis
print(TerminalFormatter.header("CONTRIBUTOR HEALTH ANALYSIS"))
try:
    contributor_retention = df_final.groupBy("contributor").agg(
        spark_count("*").alias("total_events"),
        countDistinct("type").alias("activity_diversity"),
        countDistinct("month").alias("active_months"),
        expr("min(created_at)").alias("first_seen"),
        expr("max(created_at)").alias("last_seen")
    )

    # Calculate contributor tiers
    contributor_tiers = contributor_retention.withColumn(
        "contributor_tier",
        when(col("total_events") >= 1000, "Core")
        .when(col("total_events") >= 100, "Active")
        .when(col("total_events") >= 10, "Occasional")
        .otherwise("Casual")
    )

    tier_summary = contributor_tiers.groupBy("contributor_tier").agg(
        spark_count("*").alias("contributor_count"),
        spark_sum("total_events").alias("total_events"),
        mean("activity_diversity").alias("avg_activity_types"),
        mean("active_months").alias("avg_active_months")
    ).orderBy(col("contributor_count").desc())

    tier_summary_pd = tier_summary.toPandas()
    TerminalFormatter.print_table(tier_summary_pd, "Contributor Tier Analysis",
                                 ["Tier", "Contributors", "Total Events", "Avg Activity Types", "Avg Active Months"])
    
    # Top contributors
    top_contributors = contributor_retention.orderBy(col("total_events").desc()).limit(10)
    top_contributors_pd = top_contributors.select("contributor", "total_events", "activity_diversity", "active_months").toPandas()
    TerminalFormatter.print_table(top_contributors_pd, "Top 10 Contributors",
                                 ["Contributor", "Total Events", "Activity Diversity", "Active Months"])
    
except Exception as e:
    print(TerminalFormatter.error(f"Error in contributor health analysis: {str(e)}"))
    tier_summary_pd = None
    top_contributors_pd = None

# 4. Temporal Analysis
print(TerminalFormatter.header("TEMPORAL PATTERNS"))
try:
    weekly_activity = df_final.groupBy("day_of_week").agg(
        spark_count("*").alias("event_count"),
        countDistinct("contributor").alias("unique_contributors")
    ).orderBy("day_of_week")

    weekly_pd = weekly_activity.toPandas()
    day_names = {1: 'Sun', 2: 'Mon', 3: 'Tue', 4: 'Wed', 5: 'Thu', 6: 'Fri', 7: 'Sat'}
    weekly_pd['day_name'] = weekly_pd['day_of_week'].map(day_names)
    TerminalFormatter.print_table(weekly_pd, "Weekly Activity Patterns",
                                 ["Day", "Day Name", "Events", "Unique Contributors"])
    
except Exception as e:
    print(TerminalFormatter.error(f"Error in temporal analysis: {str(e)}"))
    weekly_pd = None

# ============================================================
# INSIGHTS GENERATION
# ============================================================
print(TerminalFormatter.header("ANALYTICAL INSIGHTS"))

insights_generator = AnalysisInsights()

print(TerminalFormatter.highlight("\nCOMMUNITY HEALTH INSIGHTS:"))
if contributors_pd is not None:
    contributor_insights = insights_generator.analyze_contributor_trends(contributors_pd)
    for insight in contributor_insights:
        print(TerminalFormatter.progress(insight))

print(TerminalFormatter.highlight("\nDEVELOPMENT PROCESS INSIGHTS:"))
if event_types_pd is not None:
    event_insights = insights_generator.analyze_event_patterns(event_types_pd, final_count)
    for insight in event_insights:
        print(TerminalFormatter.progress(insight))

print(TerminalFormatter.highlight("\nCONTRIBUTOR ECOSYSTEM INSIGHTS:"))
if top_contributors_pd is not None:
    health_insights = insights_generator.analyze_contributor_health(top_contributors_pd, final_count)
    for insight in health_insights:
        print(TerminalFormatter.progress(insight))

print(TerminalFormatter.highlight("\nWORK PATTERN INSIGHTS:"))
temporal_insights = insights_generator.analyze_temporal_patterns(df_final)
for insight in temporal_insights:
    print(TerminalFormatter.progress(insight))

# ============================================================
# VISUALIZATIONS
# ============================================================
print(TerminalFormatter.header("VISUALIZATION PHASE"))

plt.style.use('default')
charts_created = []

try:
    if contributors_pd is not None and not contributors_pd.empty:
        plt.figure(figsize=(12, 8))
        
        # Contributor growth
        plt.subplot(2, 2, 1)
        contributors_pd['month_label'] = contributors_pd['month'].astype(str) + '/' + contributors_pd['year'].astype(str).str[2:]
        plt.plot(contributors_pd['month_label'], contributors_pd['unique_contributors'], marker='o', linewidth=2)
        plt.title('Contributor Growth Trend')
        plt.xticks(rotation=45)
        plt.ylabel('Unique Contributors')
        
        # Event categories
        if event_categories_pd is not None and not event_categories_pd.empty:
            plt.subplot(2, 2, 2)
            plt.bar(event_categories_pd['Category'], event_categories_pd['Percentage'])
            plt.title('Event Distribution by Category')
            plt.xticks(rotation=45)
            plt.ylabel('Percentage (%)')
        
        # Contributor tiers
        if tier_summary_pd is not None and not tier_summary_pd.empty:
            plt.subplot(2, 2, 3)
            plt.pie(tier_summary_pd['contributor_count'], labels=tier_summary_pd['contributor_tier'], 
                    autopct='%1.1f%%', startangle=90)
            plt.title('Contributor Distribution by Tier')
        
        # Weekly patterns
        if weekly_pd is not None and not weekly_pd.empty:
            plt.subplot(2, 2, 4)
            plt.bar(weekly_pd['day_name'], weekly_pd['event_count'])
            plt.title('Activity by Day of Week')
            plt.ylabel('Event Count')
        
        plt.tight_layout()
        plt.savefig('comprehensive_analysis.png', dpi=300, bbox_inches='tight')
        charts_created.append('comprehensive_analysis.png')
        print(TerminalFormatter.success("Created: comprehensive_analysis.png"))
    
except Exception as e:
    print(TerminalFormatter.error(f"Error creating visualizations: {str(e)}"))

# ============================================================
# EXECUTIVE SUMMARY
# ============================================================
print(TerminalFormatter.header("EXECUTIVE SUMMARY"))

try:
    total_contributors = contributor_retention.count() if 'contributor_retention' in locals() else 0
    core_contributors = tier_summary_pd[tier_summary_pd['contributor_tier'] == 'Core']['contributor_count'].sum() if tier_summary_pd is not None else 0
    avg_events_per_contributor = final_count / total_contributors if total_contributors > 0 else 0
    
    print(TerminalFormatter.highlight("KEY METRICS:"))
    print(TerminalFormatter.progress(f"Total Events Analyzed: {TerminalFormatter.number(final_count)}"))
    print(TerminalFormatter.progress(f"Total Contributors: {TerminalFormatter.number(total_contributors)}"))
    print(TerminalFormatter.progress(f"Core Contributors: {TerminalFormatter.number(core_contributors)}"))
    print(TerminalFormatter.progress(f"Average Events per Contributor: {avg_events_per_contributor:.1f}"))
    
    print(TerminalFormatter.highlight("\nRECOMMENDATIONS:"))
    if core_contributors / total_contributors < 0.1 and total_contributors > 0:
        print(TerminalFormatter.progress("Focus on growing core contributor base through mentorship"))
    if event_categories_pd is not None and len(event_categories_pd) > 0 and event_categories_pd[event_categories_pd['Category'] == 'code_review']['Percentage'].iloc[0] < 30:
        print(TerminalFormatter.progress("Consider strengthening code review processes"))
    if contributors_pd is not None and len(contributors_pd) > 1 and contributors_pd['unique_contributors'].iloc[-1] < contributors_pd['unique_contributors'].iloc[0]:
        print(TerminalFormatter.progress("Address contributor retention issues"))

except Exception as e:
    print(TerminalFormatter.error(f"Error in executive summary: {str(e)}"))

# ============================================================
# CLEANUP
# ============================================================
try:
    df_final.unpersist()
    print(TerminalFormatter.success("Cleaned up cached data"))
except:
    pass

spark.stop()

print(TerminalFormatter.header("ANALYSIS COMPLETE"))
print(TerminalFormatter.success(f"Analysis completed at {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}"))
print(TerminalFormatter.info(f"Created {len(charts_created)} visualization files"))
