# consumer.py — reads the stream and processes events in near-real-time,
# demonstrating how a live analytics pipeline would consume this data
from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    "ecommerce-events",
    bootstrap_servers="localhost:9092",
    value_deserializer=lambda v: json.loads(v.decode())
)

for msg in consumer:
    event = msg.value
    print("Processing event:", event["event_type"], "| customer:", event["customer_id"])