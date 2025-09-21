from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, TimestampType

# Initialize Spark session
spark = SparkSession.builder \
    .appName("DeviceUsageTrends") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")
# Define the schema for the JSON data
schema = StructType([
    StructField("user_id", StringType(), True),
    StructField("article_id", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("category", StringType(), True),
    StructField("location", StringType(), True),
    StructField("device_type", StringType(), True),
    StructField("session_id", StringType(), True)
])

# Read from Kafka
df_raw = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "172.31.2.15:9094") \
    .option("subscribe", "news_events") \
    .option("startingOffsets", "latest") \
    .load()

# Extract the value as a string from Kafka
df_strings = df_raw.selectExpr("CAST(value AS STRING) as value")

# Parse the JSON and extract the structured data
df_json = df_strings.select(F.from_json("value", schema).alias("data"))

# Select all fields from the parsed data
df_parsed = df_json.select(
    "data.user_id", 
    "data.article_id", 
    F.col("data.timestamp").cast(TimestampType()).alias("timestamp"),
    "data.category",
    "data.location",
    "data.device_type",
    "data.session_id"
)

# Group by device type and window of time to see real-time trends
device_trends_df = df_parsed \
    .withWatermark("timestamp", "1 minute") \
    .groupBy(
        F.window("timestamp", "1 minute"),
        "device_type"
    ) \
    .agg(F.count("*").alias("access_count")) \
    .select(
        F.col("window.end").alias("time"),
        "device_type",
        "access_count"
    ) \
    .orderBy("time", F.desc("access_count"))

# Write the output to the console
query = device_trends_df.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", False) \
    .start()

print("Query 2: Device Usage Trends (mobile vs desktop vs tablet) in Real-time")
query.awaitTermination() 
