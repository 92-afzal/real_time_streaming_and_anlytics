# pyspark
import os
from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType

# ------------------------------------------------------
# 1️⃣ Load credentials and environment variables
# ------------------------------------------------------
# load_dotenv("creds.env")
load_dotenv("/opt/spark-apps/creds.env")
# ------------------------------------------------------
# 2️⃣ Create Spark session
# ------------------------------------------------------
spark = (
    SparkSession.builder
    .appName("kafka-to-snowflake-rt")
    .getOrCreate()
)

# ------------------------------------------------------
# 3️⃣ Kafka configuration
# ------------------------------------------------------
kafka_bootstrap = "kafka:9092"   # same as your Kafka container name in Docker
topic = "events"                 # Kafka topic name

# ------------------------------------------------------
# 4️⃣ Define schema for JSON messages
# ------------------------------------------------------
schema = StructType([
    StructField("event_time", StringType()),
    StructField("user_id", StringType()),
    StructField("session_id", StringType()),
    StructField("event_type", StringType()),
    StructField("sku", StringType()),
    StructField("price", DoubleType()),
    StructField("qty", IntegerType()),
    StructField("device", StringType()),
    StructField("ip", StringType()),
    StructField("payload", StringType())
])

# ------------------------------------------------------
# 5️⃣ Read from Kafka topic
# ------------------------------------------------------
df = (
    spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", topic)
        # Read all messages from beginning (important!)
        .option("startingOffsets", "earliest")
        .load()
)

# ------------------------------------------------------
# 6️⃣ Parse JSON messages
# ------------------------------------------------------
parsed = (
    df.selectExpr("CAST(value AS STRING) AS json")
      .select(from_json(col("json"), schema).alias("e"))
      .select(
          to_timestamp("e.event_time", "yyyy-MM-dd'T'HH:mm:ss.SSSSSS").alias("event_time"),
          "e.user_id", "e.session_id", "e.event_type", "e.sku",
          col("e.price").cast("decimal(10,2)").alias("price"),
          "e.qty", "e.device", "e.ip",
          col("e.payload").alias("payload")
      )
)

# ------------------------------------------------------
# 7️⃣ Snowflake connection options
# ------------------------------------------------------
# sfOptions = {
#     "sfURL": f"{os.getenv('SNOWFLAKE_ACCOUNT')}.snowflakecomputing.com",
#     "sfUser": os.getenv("SNOWFLAKE_USER"),
#     "sfPassword": os.getenv("SNOWFLAKE_PASSWORD"),
#     "sfDatabase": os.getenv("SNOWFLAKE_DATABASE"),
#     "sfSchema": os.getenv("SNOWFLAKE_SCHEMA"),
#     "sfWarehouse": os.getenv("SNOWFLAKE_WAREHOUSE"),
# }
sfOptions = {
    "sfURL": os.getenv("SNOWFLAKE_URL") or f"{os.getenv('SNOWFLAKE_ACCOUNT')}.snowflakecomputing.com",
    "sfUser": os.getenv("SNOWFLAKE_USER"),
    "sfPassword": os.getenv("SNOWFLAKE_PASSWORD"),
    "sfDatabase": os.getenv("SNOWFLAKE_DATABASE"),
    "sfSchema": os.getenv("SNOWFLAKE_SCHEMA"),
    "sfWarehouse": os.getenv("SNOWFLAKE_WAREHOUSE"),
    "sfRole": os.getenv("SNOWFLAKE_ROLE"),  # optional, but add if you have one
}


# ------------------------------------------------------
# 8️⃣ Write the parsed stream into Snowflake
# ------------------------------------------------------
def write_to_snowflake(batch_df, batch_id):
    if batch_df.count() > 0:  # Skip empty batches
        print(f"🚀 Writing batch {batch_id} to Snowflake...")
        batch_df.write \
            .format("net.snowflake.spark.snowflake") \
            .options(**sfOptions) \
            .option("dbtable", "EVENTS") \
            .mode("append") \
            .save()
    else:
        print(f"⚠️ Skipping empty batch {batch_id}")

# ------------------------------------------------------
# 9️⃣ Start the streaming query
# ------------------------------------------------------
query = (
    parsed.writeStream
        .foreachBatch(write_to_snowflake)
        .outputMode("append")
        .option("checkpointLocation", "/tmp/spark-checkpoints/kafka_to_snowflake")
        .trigger(processingTime="5 seconds")
        .start()
)

query.awaitTermination()
