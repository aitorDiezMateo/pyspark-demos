from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *

#Create a Spark session
spark = SparkSession.builder \
    .appName("Query 3") \
    .getOrCreate()

#Load data from parquet file
df = spark.read.parquet("/data/yellow_tripdata_2024-12.parquet")

# How does the average tip amount vary between morning (5AM–12PM), afternoon (12PM–5PM), evening (5PM–9PM), and night (9PM–5AM)?

#Create necessary columns
df = df.withColumn("pickup_time", F.col("tpep_pickup_datetime"))\
    .withColumn("pickup_hour", F.hour(F.col("pickup_time")))\
    .withColumn("pickup_date", F.to_date(F.col("pickup_time")))\
    .withColumn("total_without_tip", F.col("total_amount") - F.col("tip_amount"))\
    .withColumn("tip_percentage", (F.col("tip_amount") / F.col("total_without_tip"))*100)

def hour_classification(hour): 
    if 5 <= hour < 12: 
        return "Morning (5am-12pm)"
    elif 12 <= hour < 17: 
        return "Afternoon (12pm-5pm)"
    elif 17 <= hour < 21:
        return "Evening (5pm-9pm)"
    else:
        return "Night (9pm-5am)"
hour_classification_udf = F.udf(hour_classification, StringType())
df = df.withColumn("time_period", hour_classification_udf(F.col("pickup_hour")))

#Calculate the average tip amount in the different time periods 
print("\nAverage Tip by Time Period:")
avg_tip_periods = df.groupBy("time_period").agg(
    F.round(F.avg("tip_amount"),2).alias("avg_tip_amount"),
    F.round(F.avg("tip_percentage"),2).alias("avg_tip_percentage"),
    F.count("*").alias("num_rides")
).orderBy(F.col("time_period"))

avg_tip_periods.show(truncate=False)

# Additional analysis by hour to see more detailed patterns
print("\nHourly Tip Analysis:")
hourly_tips = df.groupBy("pickup_hour").agg(
    F.round(F.avg("tip_amount"),2).alias("avg_tip_amount"),
    F.round(F.avg("tip_percentage"),2).alias("avg_tip_percentage"),
    F.count("*").alias("num_rides")
).orderBy("pickup_hour")

hourly_tips.show(24, truncate=False)

# Add analysis by time period and weekday/weekend
df = df.withColumn("is_weekend", 
                  F.when(F.dayofweek("pickup_date").isin([1, 7]), True)
                   .otherwise(False))

print("\nAverage Tip by Time Period and Day Type (Weekend/Weekday):")
period_day_type = df.groupBy("time_period", "is_weekend").agg(
    F.round(F.avg("tip_amount"),2).alias("avg_tip_amount"),
    F.round(F.avg("tip_percentage"),2).alias("avg_tip_percentage"),
    F.count("*").alias("num_rides")
).orderBy("time_period", "is_weekend")

period_day_type.show(truncate=False)

spark.stop() 
