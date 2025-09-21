from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *

#Create a Spark session
spark = SparkSession.builder \
    .appName("Query 1") \
    .getOrCreate()

#Load data from parquet file
df = spark.read.parquet("/data/yellow_tripdata_2024-12.parquet")

# 1- Identify the most popular drop-off locations during the first weeks of December in comparison to the holiday period.

# Define first weeks (Dec 1-14) and holiday period (Dec 15-31)
first_weeks = df.filter(F.dayofmonth(F.col("tpep_dropoff_datetime")) <= 14)
holiday_period = df.filter(F.dayofmonth(F.col("tpep_dropoff_datetime")) > 14)

# Count drop-offs by location for each period
first_weeks_locations = first_weeks.groupBy("DOLocationID") \
    .agg(F.count("*").alias("dropoff_count")) \
    .orderBy(F.desc("dropoff_count")) \
    .withColumnRenamed("DOLocationID", "location_id") \
    .withColumn("period", F.lit("First Weeks"))

holiday_locations = holiday_period.groupBy("DOLocationID") \
    .agg(F.count("*").alias("dropoff_count")) \
    .orderBy(F.desc("dropoff_count")) \
    .withColumnRenamed("DOLocationID", "location_id") \
    .withColumn("period", F.lit("Holiday Period"))

# Get top 10 locations for each period
top_first_weeks = first_weeks_locations.limit(10)
top_holiday = holiday_locations.limit(10)

# Union the results
comparison = top_first_weeks.unionAll(top_holiday)

# Show the results
print("Top 10 Drop-off Locations by Period:")
comparison.show(20, False)

# Calculate percentage change for common locations in top 10
common_locations = first_weeks_locations.join(
    holiday_locations,
    first_weeks_locations.location_id == holiday_locations.location_id,
    "inner"
).select(
    first_weeks_locations.location_id,
    first_weeks_locations.dropoff_count.alias("first_weeks_count"),
    holiday_locations.dropoff_count.alias("holiday_count"),
    ((holiday_locations.dropoff_count - first_weeks_locations.dropoff_count) / first_weeks_locations.dropoff_count * 100).alias("percent_change")
).orderBy(F.desc("percent_change"))

print("\nLocations with the most significant percentage change in common top drop-off locations:")
common_locations.show(10, False)

spark.stop()
