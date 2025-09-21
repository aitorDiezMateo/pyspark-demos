from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *

#Create a Spark session
spark = SparkSession.builder \
    .appName("Query 6") \
    .getOrCreate()

#Load data from parquet file
df = spark.read.parquet("/data/yellow_tripdata_2024-12.parquet")

#What are the most frequent pickup-drop-off zone pairs, and how do they change during Christmas week?

df = df.withColumn("pickup_time", F.col("tpep_pickup_datetime"))\
    .withColumn("pickup_hour", F.hour(F.col("pickup_time")))\
    .withColumn("pickup_date", F.to_date(F.col("pickup_time")))\
    .withColumn("day_of_week", F.dayofweek("pickup_date"))\
    .withColumn("is_weekend", F.when(F.col("day_of_week").isin([1,7]), True).otherwise(False))

#Define Christmas week
christmas_week = df.filter(F.col("pickup_date").between(F.lit("2024-12-24").cast("date"), F.lit("2024-12-30").cast("date")))
rest_december = df.filter(F.col("pickup_date").between(F.lit("2024-12-01").cast("date"), F.lit("2024-12-23").cast("date")))

def get_zone_pairs(data, when): 
    return data.groupBy("PULocationID", "DOLocationID").agg(
        F.count("*").alias("numTrips"),
        F.avg("trip_distance").alias("avgDistance"),
        F.avg("total_amount").alias("avgFare")
    ).orderBy(F.desc("numTrips"))

#Regular period results 
print("\nTop 10 most frequent zone pairs during normal days of December (Dec 1-23):")
normal_pairs = get_zone_pairs(rest_december, "regular")
normal_pairs.select( 
    "PULocationID",
    "DOLocationID", 
    F.round("numTrips", 0).alias("numTrips"),
    F.round("avgDistance",2).alias("avgDistance"),
    F.round("avgFare",2).alias("avgFare")
).show(10,truncate=False)

#Christmas week results 
print("\nTop 10 most frequent zone pairs during Christmas week (Dec 23-31):")
christmas_pairs = get_zone_pairs(christmas_week, "christmas")
christmas_pairs.select("PULocationID","DOLocationID",
    F.round("numTrips",0).alias("numTrips"),
    F.round("avgDistance",2).alias("avgDistance"),
    F.round("avgFare",2).alias("avgFare")
).show(10,truncate=False)

# Find common pairs in both periods and compare metrics
print("\nComparison of common pairs in top 20 between periods:")
top20_normal = normal_pairs.limit(20)
top20_christmas = christmas_pairs.limit(20)

common_pairs = top20_normal.join(
    top20_christmas,
    (top20_normal.PULocationID == top20_christmas.PULocationID) & 
    (top20_normal.DOLocationID == top20_christmas.DOLocationID),
    "inner"
).select(
    top20_normal.PULocationID,
    top20_normal.DOLocationID,
    top20_normal.numTrips.alias("normal_trips"),
    top20_christmas.numTrips.alias("christmas_trips"),
    ((top20_christmas.numTrips - top20_normal.numTrips) / top20_normal.numTrips * 100).alias("trip_change_pct"),
    top20_normal.avgFare.alias("normal_fare"),
    top20_christmas.avgFare.alias("christmas_fare"),
    ((top20_christmas.avgFare - top20_normal.avgFare) / top20_normal.avgFare * 100).alias("fare_change_pct")
)

common_pairs.select(
    "PULocationID",
    "DOLocationID",
    F.round("normal_trips", 0).alias("normal_trips"),
    F.round("christmas_trips", 0).alias("christmas_trips"),
    F.round("trip_change_pct", 2).alias("trip_change_pct"),
    F.round("normal_fare", 2).alias("normal_fare"),
    F.round("christmas_fare", 2).alias("christmas_fare"),
    F.round("fare_change_pct", 2).alias("fare_change_pct")
).orderBy(F.desc("trip_change_pct")).show(truncate=False)

# Get new pairs that appeared only in Christmas week top 20
print("\nNew popular pairs that appeared in Christmas week top 20:")
christmas_only_pairs = top20_christmas.join(
    normal_pairs,
    (top20_christmas.PULocationID == normal_pairs.PULocationID) & 
    (top20_christmas.DOLocationID == normal_pairs.DOLocationID),
    "left_anti"
).select(
    top20_christmas.PULocationID,
    top20_christmas.DOLocationID,
    F.round(top20_christmas.numTrips, 0).alias("numTrips"),
    F.round(top20_christmas.avgDistance, 2).alias("avgDistance"),
    F.round(top20_christmas.avgFare, 2).alias("avgFare")
)

christmas_only_pairs.show(truncate=False)

spark.stop() 
