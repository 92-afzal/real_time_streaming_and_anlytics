# Use official Apache Spark image (already includes pyspark)
FROM apache/spark:3.5.1

# Switch to root to install Python and dependencies
USER root

# Install Python and pip
RUN apt-get update && apt-get install -y python3 python3-pip && \
    ln -sf /usr/bin/python3 /usr/bin/python && \
    pip install --no-cache-dir python-dotenv && \
    rm -rf /var/lib/apt/lists/*

# Copy your apps and jars (optional if you mount them via docker-compose)
COPY spark-apps/ /opt/spark-apps/
COPY spark-jars/ /opt/spark-jars/

# Keep container alive for interactive use
CMD ["bash", "-c", "while true; do sleep 1000; done"]

# Switch back to the Spark user (ID 185 is correct)
USER 185
