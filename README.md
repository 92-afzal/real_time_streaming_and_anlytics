# 🧊 Real-Time Streaming Analytics with Snowflake, Kafka, Spark & Streamlit

## 🚀 Overview
This project demonstrates a **real-time data streaming pipeline** that captures continuous events, processes them with low latency, and displays live insights in a dashboard.  
It highlights the ability to manage **streaming ingestion**, **incremental processing**, and **real-time visualization** using modern data tools.

---

## 🎯 Project Goal
Build an end-to-end system that can:
- Ingest continuous events from **Kafka**
- Process the data with **Spark Structured Streaming**
- Store, track, and aggregate it in **Snowflake**
- Visualize live metrics using **Streamlit**

---

## 🧩 Architecture

```
[ Kafka ]  →  [ Spark Structured Streaming ]  →  [ Snowflake Streams & Tasks ]  →  [ Streamlit Dashboard ]
```
![alt text](image.png)
---
### Step-by-Step Flow
1. **Kafka** produces live events (clicks, views, purchases, etc.).  
2. **Spark Structured Streaming** reads and cleans the events and pushes them into Snowflake.  
3. **Snowflake Streams** capture changes in real-time, and **Tasks** aggregate them into summary tables.  
4. **Streamlit** connects to Snowflake and displays up-to-date charts and KPIs.

---

## ⚙️ Technology Stack

| Component | Tool | Description |
|------------|------|-------------|
| Data Stream | **Kafka** | Message broker for real-time events |
| Processing | **Spark Structured Streaming** | Reads data from Kafka and writes to Snowflake |
| Storage | **Snowflake** | Stores raw and aggregated event data |
| Orchestration | **Snowflake Streams & Tasks** | Tracks incremental data and runs scheduled merges |
| Dashboard | **Streamlit** | Displays live analytics and charts |

---

## 🏗️ Implementation Steps

### 1. Create Snowflake Database and Tables

```sql
CREATE DATABASE rt_demo;
CREATE SCHEMA raw;
CREATE SCHEMA serving;

CREATE TABLE raw.events (
  event_time TIMESTAMP_TZ,
  user_id STRING,
  session_id STRING,
  event_type STRING,
  sku STRING,
  price NUMBER(10,2),
  qty NUMBER(10,0),
  device STRING,
  ip STRING,
  payload VARIANT
);

CREATE STREAM raw.events_stream ON TABLE raw.events;
```

### 2. Set Up Aggregation Table & Task

```sql
CREATE TABLE serving.sales_minute (
  minute_utc TIMESTAMP_NTZ,
  sku STRING,
  orders NUMBER,
  units NUMBER,
  revenue NUMBER(18,2)
);

CREATE OR REPLACE TASK serving.t_sales_minute
  WAREHOUSE = compute_wh
  SCHEDULE = 'USING CRON * * * * * UTC'
AS
MERGE INTO serving.sales_minute t
USING (
  SELECT
    DATE_TRUNC('minute', TO_TIMESTAMP(event_time)) AS minute_utc,
    sku,
    COUNT_IF(event_type='purchase') AS orders,
    SUM(IFF(event_type='purchase', qty, 0)) AS units,
    SUM(IFF(event_type='purchase', price*qty, 0)) AS revenue
  FROM raw.events_stream
  GROUP BY 1,2
) s
ON t.minute_utc = s.minute_utc AND t.sku = s.sku
WHEN MATCHED THEN UPDATE SET
  orders = s.orders, units = s.units, revenue = s.revenue
WHEN NOT MATCHED THEN INSERT (minute_utc, sku, orders, units, revenue)
VALUES (s.minute_utc, s.sku, s.orders, s.units, s.revenue);
```

Enable the task:

```sql
ALTER TASK serving.t_sales_minute RESUME;
```

---

### 3. Kafka → Spark → Snowflake Integration

Spark Structured Streaming continuously reads from Kafka and writes to Snowflake using the Snowflake Spark Connector.

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, to_timestamp
from pyspark.sql.types import *

spark = SparkSession.builder.appName("KafkaToSnowflake").getOrCreate()

kafka_bootstrap = "broker:9092"
topic = "events"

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

df = (spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", kafka_bootstrap)
      .option("subscribe", topic)
      .option("startingOffsets", "latest")
      .load())

parsed = (df.selectExpr("CAST(value AS STRING) AS json")
            .select(from_json(col("json"), schema).alias("e"))
            .select(
                to_timestamp("e.event_time").alias("event_time"),
                "e.user_id","e.session_id","e.event_type","e.sku",
                col("e.price").alias("price"),
                "e.qty","e.device","e.ip",col("e.payload").alias("payload")
            ))

sfOptions = {
  "sfURL": "<account>.snowflakecomputing.com",
  "sfUser": "<user>",
  "sfPassword": "<password>",
  "sfDatabase": "RT_DEMO",
  "sfSchema": "RAW",
  "sfWarehouse": "COMPUTE_WH"
}

query = (parsed.writeStream
         .format("net.snowflake.spark.snowflake")
         .options(**sfOptions)
         .option("dbtable", "EVENTS")
         .outputMode("append")
         .trigger(processingTime="5 seconds")
         .start())

query.awaitTermination()
```

---

### 4. Streamlit Dashboard

```python
import streamlit as st
import pandas as pd
import snowflake.connector

conn = snowflake.connector.connect(
    account="<account>",
    user="<user>",
    password="<password>",
    warehouse="COMPUTE_WH",
    database="RT_DEMO",
    schema="SERVING"
)

st.title("🧊 Real-Time Sales Dashboard")

df = pd.read_sql("SELECT * FROM SALES_MINUTE ORDER BY MINUTE_UTC DESC LIMIT 100", conn)
st.line_chart(df.set_index("MINUTE_UTC")[["REVENUE","UNITS"]])
st.dataframe(df)
```

---

## 📈 Example Output

- **Sales per minute** updates automatically as new events stream in.  
- **Top SKUs** and **Total Revenue** refresh every few seconds.  
- The dashboard gives a near-real-time view of activity with latency under one minute.

---

## 💡 Lessons Learned
- **Snowflake Streams** act like change trackers for incremental data.  
- **Snowflake Tasks** automate continuous aggregation.  
- **Spark Structured Streaming** easily integrates with Kafka for low-latency ingest.  
- **Streamlit** provides a fast way to visualize live data.

---

## 🧠 Future Enhancements
- Add latency metrics and alerting for anomalies  
- Introduce a dead-letter queue for bad events  
- Deploy the Streamlit app inside Snowflake using Streamlit-in-Snowflake  
- Add authentication and role-based access control

---

## 🏁 Summary
This project proves you can design and implement a **real-time data pipeline** with modern tools.  
You’ve combined Kafka, Spark, and Snowflake to process live data and built an interactive Streamlit dashboard to visualize it — all with near-zero lag.

