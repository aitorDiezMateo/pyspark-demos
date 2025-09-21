from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, TimestampType

# Initialize Spark session
spark = SparkSession.builder \
    .appName("BreakingNewsSpikeDetection") \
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

# Detect spikes - articles with more than 250 views in 10 minutes
breaking_news_df = df_parsed \
    .withWatermark("timestamp", "10 minutes") \
    .groupBy(
        F.window("timestamp", "10 minutes", "10 minutes"),
        "article_id",
        "category"  # Including category for more context
    ) \
    .agg(F.count("*").alias("view_count")) \
    .filter(F.col("view_count") > 250) \
    .select(
        F.col("window.end").alias("time"),
        "article_id",
        "category",
        "view_count"
    ) \
    .orderBy(F.desc("view_count"))

# Write the output to the console
query = breaking_news_df.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", False) \
    .start()

print("Query 4: Breaking News Spike Detection (Articles with >250 Views in 10 Minutes)")
query.awaitTermination() 
