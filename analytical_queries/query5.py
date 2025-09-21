from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *
from itertools import chain

#Create a Spark session
spark = SparkSession.builder \
    .appName("Query 5") \
    .getOrCreate()

#Load data from parquet file
df = spark.read.parquet("/data/yellow_tripdata_2024-12.parquet")

#Create necessary columns
df = df.withColumn("pickup_time", F.col("tpep_pickup_datetime"))\
    .withColumn("pickup_hour", F.hour(F.col("pickup_time")))\
    .withColumn("pickup_date", F.to_date(F.col("pickup_time")))\
    .withColumn("day_of_week", F.dayofweek("pickup_date"))\
    .withColumn("is_weekend", F.when(F.col("day_of_week").isin([1,7]), True).otherwise(False))

# How does hourly demand vary across days and weekdays, and are there statistically significant anomalies during the Christmas period?

#Define the periods
christmas_period = df.filter(F.col("pickup_date").between(F.lit("2024-12-24").cast("date"), F.lit("2024-12-25").cast("date")))
nye_period = df.filter(F.col("pickup_date") == F.lit("2024-12-31").cast("date"))
holiday_period = christmas_period.union(nye_period)
normal_period = df.filter(~(F.col("pickup_date").between(F.lit("2024-12-24").cast("date"), F.lit("2024-12-25").cast("date")) | 
                         (F.col("pickup_date") == F.lit("2024-12-31").cast("date"))))

print("\nHourly Demand across Regular Days")
normal_hourly_demand = normal_period.groupBy("pickup_date", "pickup_hour").agg(
    F.count("*").alias("num_rides")
).orderBy("pickup_date", "pickup_hour")
normal_hourly_demand.show(10,truncate=False)

# Analyze Christmas and NYE period demand
print("\nHourly Demand During Holiday Period:")
holiday_hourly_demand = holiday_period.groupBy("pickup_date", "pickup_hour").agg(
    F.count("*").alias("num_rides")
).orderBy("pickup_date", "pickup_hour")
holiday_hourly_demand.show(10,truncate=False)

#Anomalies detection 
print("\nSignificant anomalies during holiday period")
weekdays = {1: "Sunday", 2: "Monday", 3: "Tuesday", 4: "Wednesday", 5: "Thursday", 6: "Friday", 7: "Saturday"}
weekdays_expr= F.create_map([F.lit(x) for x in chain(*weekdays.items())])

numRides_np = normal_period.groupBy("day_of_week", "pickup_hour").agg(F.count("*").alias("num_rides"))
baseline_pattern = numRides_np.groupBy("day_of_week", "pickup_hour").agg(
    F.avg("num_rides").alias("avg_rides"),
    F.stddev("num_rides").alias("stddev_rides")
).cache()

anomalies = holiday_hourly_demand \
    .withColumn("day_of_week", F.dayofweek("pickup_date")) \
    .join(baseline_pattern, ["day_of_week", "pickup_hour"]) \
    .withColumn("weekday", weekdays_expr[F.col("day_of_week")]) \
    .withColumn("z_score",
        (F.col("num_rides") - F.col("avg_rides")) / 
        F.when(F.col("stddev_rides").isNotNull() & (F.col("stddev_rides") != 0), 
               F.col("stddev_rides")).otherwise(1)
    ) \
    .where(F.abs(F.col("z_score")) > 2) \
    .select("pickup_date","weekday","pickup_hour",
        F.round("num_rides", 2).alias("actual_rides"),
        F.round("avg_rides", 2).alias("expected_rides"),
        F.round("z_score", 2).alias("z_score")
    ) \
    .orderBy(F.abs("z_score").desc())
anomalies.show(truncate=False)

print("\nSummary Statistics of Hourly demand in Holiday period")
# Add the number of rides per hour for the holiday period
holiday_hourly = holiday_period.groupBy("pickup_date", "pickup_hour").agg(
    F.count("*").alias("num_rides")
)

summary_statistics = holiday_hourly.groupBy("pickup_date").agg(
    F.sum("num_rides").alias("total_rides"),
    F.avg("num_rides").alias("avg_rides_per_hour"),
    F.min("num_rides").alias("min_rides_per_hour"),
    F.max("num_rides").alias("max_rides_per_hour")
).withColumn("day_of_week", F.dayofweek("pickup_date")) \
 .withColumn("weekday", weekdays_expr[F.col("day_of_week")])

summary_statistics.select("pickup_date","weekday",
    F.round("total_rides", 2).alias("total_rides"),
    F.round("avg_rides_per_hour", 2).alias("avg_rides_per_hour"),
    F.round("min_rides_per_hour", 2).alias("min_rides_per_hour"),
    F.round("max_rides_per_hour", 2).alias("max_rides_per_hour")
).show(truncate=False)

# Calculate the daily average for the full month
month_avg = df.groupBy("pickup_date").count().agg(F.avg("count").alias("avg_daily_rides")).collect()[0]["avg_daily_rides"]
print(f"\nAverage daily rides for December: {month_avg:.2f}")

# Average hourly demand by day of week
print("\nAverage hourly demand by day of week:")
hourly_by_weekday = df.groupBy("day_of_week", "pickup_hour").agg(
    F.count("*").alias("num_rides")
).withColumn("weekday", weekdays_expr[F.col("day_of_week")]) \
 .orderBy("day_of_week", "pickup_hour")

hourly_by_weekday.show(20, truncate=False)

# Peak hours comparison between holiday and normal days
print("\nPeak hours comparison:")
normal_peak_hours = normal_period.groupBy("pickup_hour").agg(
    F.count("*").alias("num_rides")
).orderBy(F.desc("num_rides")).limit(5).withColumn("period", F.lit("Normal Days"))

holiday_peak_hours = holiday_period.groupBy("pickup_hour").agg(
    F.count("*").alias("num_rides")
).orderBy(F.desc("num_rides")).limit(5).withColumn("period", F.lit("Holiday Period"))

peak_hours_comparison = normal_peak_hours.union(holiday_peak_hours).orderBy(F.desc("num_rides"))
peak_hours_comparison.show(truncate=False)

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *
from itertools import chain

#Create a Spark session
spark = SparkSession.builder \
    .appName("Query 5") \
    .getOrCreate()

#Load data from parquet file
df = spark.read.parquet("/data/yellow_tripdata_2024-12.parquet")

#Create necessary columns
df = df.withColumn("pickup_time", F.col("tpep_pickup_datetime"))\
    .withColumn("pickup_hour", F.hour(F.col("pickup_time")))\
    .withColumn("pickup_date", F.to_date(F.col("pickup_time")))\
    .withColumn("day_of_week", F.dayofweek("pickup_date"))\
    .withColumn("is_weekend", F.when(F.col("day_of_week").isin([1,7]), True).otherwise(False))

# How does hourly demand vary across days and weekdays, and are there statistically significant anomalies during the Christmas period?

#Define the periods
christmas_period = df.filter(F.col("pickup_date").between(F.lit("2024-12-24").cast("date"), F.lit("2024-12-25").cast("date")))
nye_period = df.filter(F.col("pickup_date") == F.lit("2024-12-31").cast("date"))
holiday_period = christmas_period.union(nye_period)
normal_period = df.filter(~(F.col("pickup_date").between(F.lit("2024-12-24").cast("date"), F.lit("2024-12-25").cast("date")) | 
                         (F.col("pickup_date") == F.lit("2024-12-31").cast("date"))))

print("\nHourly Demand across Regular Days")
normal_hourly_demand = normal_period.groupBy("pickup_date", "pickup_hour").agg(
    F.count("*").alias("num_rides")
).orderBy("pickup_date", "pickup_hour")
normal_hourly_demand.show(10,truncate=False)

# Analyze Christmas and NYE period demand
print("\nHourly Demand During Holiday Period:")
holiday_hourly_demand = holiday_period.groupBy("pickup_date", "pickup_hour").agg(
    F.count("*").alias("num_rides")
).orderBy("pickup_date", "pickup_hour")
holiday_hourly_demand.show(10,truncate=False)

#Anomalies detection 
print("\nSignificant anomalies during holiday period")
weekdays = {1: "Sunday", 2: "Monday", 3: "Tuesday", 4: "Wednesday", 5: "Thursday", 6: "Friday", 7: "Saturday"}
weekdays_expr= F.create_map([F.lit(x) for x in chain(*weekdays.items())])

numRides_np = normal_period.groupBy("day_of_week", "pickup_hour").agg(F.count("*").alias("num_rides"))
baseline_pattern = numRides_np.groupBy("day_of_week", "pickup_hour").agg(
    F.avg("num_rides").alias("avg_rides"),
    F.stddev("num_rides").alias("stddev_rides")
).cache()

anomalies = holiday_hourly_demand \
    .withColumn("day_of_week", F.dayofweek("pickup_date")) \
    .join(baseline_pattern, ["day_of_week", "pickup_hour"]) \
    .withColumn("weekday", weekdays_expr[F.col("day_of_week")]) \
    .withColumn("z_score",
        (F.col("num_rides") - F.col("avg_rides")) / 
        F.when(F.col("stddev_rides").isNotNull() & (F.col("stddev_rides") != 0), 
               F.col("stddev_rides")).otherwise(1)
    ) \
    .where(F.abs(F.col("z_score")) > 2) \
    .select("pickup_date","weekday","pickup_hour",
        F.round("num_rides", 2).alias("actual_rides"),
        F.round("avg_rides", 2).alias("expected_rides"),
        F.round("z_score", 2).alias("z_score")
    ) \
    .orderBy(F.abs("z_score").desc())
anomalies.show(truncate=False)

print("\nSummary Statistics of Hourly demand in Holiday period")
# Add the number of rides per hour for the holiday period
holiday_hourly = holiday_period.groupBy("pickup_date", "pickup_hour").agg(
    F.count("*").alias("num_rides")
)

summary_statistics = holiday_hourly.groupBy("pickup_date").agg(
    F.sum("num_rides").alias("total_rides"),
    F.avg("num_rides").alias("avg_rides_per_hour"),
    F.min("num_rides").alias("min_rides_per_hour"),
    F.max("num_rides").alias("max_rides_per_hour")
).withColumn("day_of_week", F.dayofweek("pickup_date")) \
 .withColumn("weekday", weekdays_expr[F.col("day_of_week")])

summary_statistics.select("pickup_date","weekday",
    F.round("total_rides", 2).alias("total_rides"),
    F.round("avg_rides_per_hour", 2).alias("avg_rides_per_hour"),
    F.round("min_rides_per_hour", 2).alias("min_rides_per_hour"),
    F.round("max_rides_per_hour", 2).alias("max_rides_per_hour")
).show(truncate=False)

# Calculate the daily average for the full month
month_avg = df.groupBy("pickup_date").count().agg(F.avg("count").alias("avg_daily_rides")).collect()[0]["avg_daily_rides"]
print(f"\nAverage daily rides for December: {month_avg:.2f}")

# Average hourly demand by day of week
print("\nAverage hourly demand by day of week:")
hourly_by_weekday = df.groupBy("day_of_week", "pickup_hour").agg(
    F.count("*").alias("num_rides")
).withColumn("weekday", weekdays_expr[F.col("day_of_week")]) \
 .orderBy("day_of_week", "pickup_hour")

hourly_by_weekday.show(20, truncate=False)

# Peak hours comparison between holiday and normal days
print("\nPeak hours comparison:")
normal_peak_hours = normal_period.groupBy("pickup_hour").agg(
    F.count("*").alias("num_rides")
).orderBy(F.desc("num_rides")).limit(5).withColumn("period", F.lit("Normal Days"))

holiday_peak_hours = holiday_period.groupBy("pickup_hour").agg(
    F.count("*").alias("num_rides")
).orderBy(F.desc("num_rides")).limit(5).withColumn("period", F.lit("Holiday Period"))

peak_hours_comparison = normal_peak_hours.union(holiday_peak_hours).orderBy(F.desc("num_rides"))
peak_hours_comparison.show(truncate=False)

spark.stop() 
