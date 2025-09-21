from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, TimestampType

# Initialize Spark session
spark = SparkSession.builder \
    .appName("SuspiciousBehaviorDetection") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.4") \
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

# Detect suspicious behavior - users who click on more than 20 articles in a single minute
suspicious_users_df = df_parsed \
    .withWatermark("timestamp", "1 minute") \
    .groupBy(
        F.window("timestamp", "1 minute"),
        "user_id",
        "location",  # Including location for additional context
        "device_type"  # Including device_type to identify patterns
    ) \
    .agg(F.approx_count_distinct("article_id").alias("articles_clicked")) \
    .filter(F.col("articles_clicked") > 20) \
    .select(
        F.col("window.end").alias("detection_time"),
        "user_id",
        "location",
        "device_type",
        "articles_clicked"
    ) \
    .orderBy(F.desc("articles_clicked"))

# Write the output to the console
query = suspicious_users_df.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", False) \
    .start()

print("Query 5: Suspicious/Bot-like Behavior Detection (>20 Articles in 1 Minute)")
query.awaitTermination()
