from faker import Faker
from kafka import KafkaProducer
import json, random, time

# Kafka settings
KAFKA_BROKER = "kafka:9092"   # Use container name, not localhost
TOPIC = "events"

fake = Faker()

# Initialize Kafka producer
producer = KafkaProducer(
    bootstrap_servers=[KAFKA_BROKER],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print("🚀 Starting fake data generator...")
try:
    while True:
        event = {
            "event_time": fake.iso8601(),
            "user_id": fake.uuid4()[:8],
            "session_id": fake.uuid4()[:8],
            "event_type": random.choice(["click", "view", "purchase", "cart_add"]),
            "sku": f"SKU-{random.randint(100, 999)}",
            "price": round(random.uniform(10, 500), 2),
            "qty": random.randint(1, 5),
            "device": random.choice(["ios", "android", "web"]),
            "ip": fake.ipv4(),
            "payload": "{}"
        }

        producer.send(TOPIC, value=event)
        print(f"✅ Sent event: {event}")
        time.sleep(2)  # wait 2 seconds before sending the next one

except KeyboardInterrupt:
    print("🛑 Stopped manually.")
finally:
    producer.flush()
    producer.close()
