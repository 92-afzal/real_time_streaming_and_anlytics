import os
import sys
from dotenv import load_dotenv
from pyspark.sql import SparkSession

# Ensure UTF-8 output (helps avoid encoding issues in logs)
sys.stdout.reconfigure(encoding='utf-8')

print("🔹 Starting Spark Kafka–Snowflake test script...")

# Load environment variables
dotenv_path = "/opt/spark-apps/.env"
print(f"📄 Loading environment file from: {dotenv_path}")
load_dotenv(dotenv_path)

# Read Kafka and Snowflake configs from .env
kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
topic = os.getenv("KAFKA_TOPIC")

sfOptions = {
    "sfURL": os.getenv("SNOWFLAKE_URL"),
    "sfUser": os.getenv("SNOWFLAKE_USER"),
    "sfPassword": os.getenv("SNOWFLAKE_PASSWORD"),
    "sfDatabase": os.getenv("SNOWFLAKE_DATABASE"),
    "sfSchema": os.getenv("SNOWFLAKE_SCHEMA"),
    "sfWarehouse": os.getenv("SNOWFLAKE_WAREHOUSE"),
}

# Print loaded values (partial for safety)
print(f"✅ Kafka bootstrap servers: {kafka_bootstrap}")
print(f"✅ Kafka topic: {topic}")
print(f"✅ Snowflake account: {sfOptions['sfURL']}")
print(f"✅ Snowflake user: {sfOptions['sfUser']}")
print(f"✅ Database: {sfOptions['sfDatabase']}, Schema: {sfOptions['sfSchema']}, Warehouse: {sfOptions['sfWarehouse']}")

# Initialize Spark
print("🚀 Initializing SparkSession...")
spark = (
    SparkSession.builder
    .appName("kafka-snowflake-connection-test")
    .getOrCreate()
)

print("✨ SparkSession started successfully!")

# Simple Spark test
data = [("connection", "successful")]
df = spark.createDataFrame(data, ["status", "message"])
df.show()

print("✅ Environment and Spark verification complete!")
print("ℹ️ Next step: test actual Kafka and Snowflake connectivity once this runs cleanly.")

# Keep the app alive briefly (so you can inspect logs)
spark.streams.awaitAnyTermination(timeout=10)
