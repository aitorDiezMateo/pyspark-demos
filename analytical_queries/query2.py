from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *

#Create a Spark session
spark = SparkSession.builder \
    .appName("Query 2") \
    .getOrCreate()

#Load data from parquet file
df = spark.read.parquet("/data/yellow_tripdata_2024-12.parquet")

# 2- Which is the track changes in average tip especially around key dates like Christmas Eve and New Year's Eve.

df_tips = df.withColumn("pickup_time", df.tpep_pickup_datetime)\
            .withColumn("pickup_date", F.to_date(df.tpep_pickup_datetime))\
            .withColumn("total_without_tip", F.col("total_amount") - F.col("tip_amount"))\
            .withColumn("tip_percentage", (F.col("tip_amount") / F.col("total_without_tip"))*100)
christmas_period = df_tips.filter((F.col("pickup_date") >= F.lit("2024-12-23").cast("date")) & (F.col("pickup_date") <= F.lit("2024-12-26").cast("date")))
new_year_period = df_tips.filter((F.col("pickup_date") >= F.lit("2024-12-30").cast("date")) & (F.col("pickup_date") <= F.lit("2025-01-01").cast("date")))

def get_daily_tips_stats(data): 
    return data.groupBy("pickup_date").agg(
        F.round(F.avg("tip_amount"),2).alias("avg_tip"),
        F.round(F.avg("tip_percentage"),2).alias("avg_tip_percentage"),
        F.count("*").alias("num_rides")
    ).orderBy("pickup_date")

print("\nDaily Statistics for Christmas Eve and New Year Eve")
print("\nChristmas Period Statistics (Dec 23-26):")
get_daily_tips_stats(christmas_period).show(truncate=False)
print("\nNew Year Period Statistics (Dec 29-31):")
get_daily_tips_stats(new_year_period).show(truncate=False)

def get_hourly_stats(data, date_str):
    daily_data = data.filter(F.col("pickup_date") == date_str) \
                    .withColumn("hour", F.hour("tpep_pickup_datetime"))
    
    return daily_data.groupBy("hour").agg(
        F.round(F.avg("tip_amount"), 2).alias("avg_tip"),
        F.round(F.avg("tip_percentage"), 2).alias("avg_tip_percentage"),
        F.count("*").alias("num_rides")
    ).orderBy("hour")

print("\nHourly Statistics")
print("\nChristmas Eve (Dec 24) Hourly Statistics:")
get_hourly_stats(df_tips, "2024-12-24").show(24, truncate=False)
print("\nNew Year's Eve (Dec 31) Hourly Statistics:")
get_hourly_stats(df_tips, "2024-12-31").show(24, truncate=False)

#Overall statistics 
print("\nComparison between holiday days and normal days")

# Define holidays and normal days
holiday_days = ["2024-12-24", "2024-12-25", "2024-12-31"]
normal_days = df_tips.filter(~F.col("pickup_date").isin(holiday_days))

# Get statistics for normal days
normal_stats = normal_days.agg(
    F.round(F.avg("tip_amount"), 2).alias("avg_tip"),
    F.round(F.avg("tip_percentage"), 2).alias("avg_tip_percentage"),
    F.count("*").alias("num_rides"),
    F.lit("Normal Days").alias("day_type")
)

# Get statistics for each holiday
christmas_eve_stats = df_tips.filter(F.col("pickup_date") == "2024-12-24").agg(
    F.round(F.avg("tip_amount"), 2).alias("avg_tip"),
    F.round(F.avg("tip_percentage"), 2).alias("avg_tip_percentage"),
    F.count("*").alias("num_rides"),
    F.lit("Christmas Eve").alias("day_type")
)

christmas_day_stats = df_tips.filter(F.col("pickup_date") == "2024-12-25").agg(
    F.round(F.avg("tip_amount"), 2).alias("avg_tip"),
    F.round(F.avg("tip_percentage"), 2).alias("avg_tip_percentage"),
    F.count("*").alias("num_rides"),
    F.lit("Christmas Day").alias("day_type")
)

new_years_eve_stats = df_tips.filter(F.col("pickup_date") == "2024-12-31").agg(
    F.round(F.avg("tip_amount"), 2).alias("avg_tip"),
    F.round(F.avg("tip_percentage"), 2).alias("avg_tip_percentage"),
    F.count("*").alias("num_rides"),
    F.lit("New Year's Eve").alias("day_type")
)

# Combine all statistics
all_stats = normal_stats.union(christmas_eve_stats).union(christmas_day_stats).union(new_years_eve_stats)

# Calculate the average daily rides for normal days
normal_daily_avg = normal_days.groupBy("pickup_date").count().agg(
    F.avg("count").alias("avg_daily_rides")
).collect()[0]["avg_daily_rides"]

print("\nTip statistics comparison:")
all_stats.show(truncate=False)

print(f"\nAverage daily rides for normal days: {normal_daily_avg:.2f}")

spark.stop() 
