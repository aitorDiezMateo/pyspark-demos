from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *
from itertools import chain

#Create a Spark session
spark = SparkSession.builder \
    .appName("Query 4") \
    .getOrCreate()

#Load data from parquet file
df = spark.read.parquet("/data/yellow_tripdata_2024-12.parquet")

# Do group rides (2+ passengers) occur more frequently during specific periods (such as evenings or weekends, or per hourly period)?
#Create necessary columns
df = df.withColumn("pickup_time", F.col("tpep_pickup_datetime"))\
    .withColumn("pickup_hour", F.hour(F.col("pickup_time")))\
    .withColumn("pickup_date", F.to_date(F.col("pickup_time")))\
    .withColumn("day_of_week", F.dayofweek("pickup_date"))\
    .withColumn("is_weekend", F.when(F.col("day_of_week").isin([1,7]), True).otherwise(False))\
    .withColumn("is_group_ride", F.col("passenger_count") > 1)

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

print("\nGroup Rides by Time Period:")
time_period_gr = df.groupBy("time_period").agg(
    F.count("*").alias("total_rides"),
    F.sum(F.when(F.col("is_group_ride"),1).otherwise(0)).alias("group_rides"),
    F.round(F.avg(F.when(F.col("is_group_ride"), F.col("passenger_count")).otherwise(None)),2).alias("avg_group_size"),
    F.round(F.sum(F.when(F.col("is_group_ride"),1).otherwise(0)) / F.count("*") * 100, 2).alias("group_ride_percentage")
).orderBy("time_period")
time_period_gr.show(truncate=False)

print("\nGroup Rides by Day Type (Weekday/Weekend):")
weekend_gr = df.groupBy("is_weekend").agg(
    F.count("*").alias("total_rides"),
    F.sum(F.when(F.col("is_group_ride"),1).otherwise(0)).alias("group_rides"),
    F.round(F.avg(F.when(F.col("is_group_ride"), F.col("passenger_count")).otherwise(None)),2).alias("avg_group_size"),
    F.round(F.sum(F.when(F.col("is_group_ride"),1).otherwise(0)) / F.count("*") * 100, 2).alias("group_ride_percentage")
).orderBy("is_weekend")
weekend_gr.show(truncate=False)

print("\nGroup Rides by Hourly Period:")
hourly_gr = df.groupBy("pickup_hour").agg(
    F.count("*").alias("total_rides"),
    F.sum(F.when(F.col("is_group_ride"),1).otherwise(0)).alias("group_rides"),
    F.round(F.avg(F.when(F.col("is_group_ride"),F.col("passenger_count")).otherwise(None)),2).alias("avg_group_size"),
    F.round(F.sum(F.when(F.col("is_group_ride"),1).otherwise(0)) / F.count("*") * 100, 2).alias("group_ride_percentage")
).orderBy("pickup_hour")
hourly_gr.show(24, truncate=False)

# Additional analysis: Day of week breakdown
print("\nGroup Rides by Day of Week:")
day_of_week_gr = df.groupBy("day_of_week").agg(
    F.count("*").alias("total_rides"),
    F.sum(F.when(F.col("is_group_ride"),1).otherwise(0)).alias("group_rides"),
    F.round(F.avg(F.when(F.col("is_group_ride"), F.col("passenger_count")).otherwise(None)),2).alias("avg_group_size"),
    F.round(F.sum(F.when(F.col("is_group_ride"),1).otherwise(0)) / F.count("*") * 100, 2).alias("group_ride_percentage")
).orderBy("day_of_week")

# Add day names for better readability
day_names = {1: "Sunday", 2: "Monday", 3: "Tuesday", 4: "Wednesday", 5: "Thursday", 6: "Friday", 7: "Saturday"}
day_of_week_expr = F.create_map([F.lit(x) for x in chain(*day_names.items())])
day_of_week_gr = day_of_week_gr.withColumn("day_name", day_of_week_expr[F.col("day_of_week")])

day_of_week_gr.show(truncate=False)

spark.stop() 
