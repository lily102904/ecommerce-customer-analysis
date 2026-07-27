# producer.py — simulates live browsing events streaming into Kafka.
# Requires a running Kafka broker, e.g.: docker run -p 9092:9092 apache/kafka:latest
from kafka import KafkaProducer
import json, time
import pandas as pd

sessions = pd.read_csv("sessions.csv")

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v, default=str).encode()
)

for _, row in sessions.sample(200).iterrows():
    producer.send("ecommerce-events", row.to_dict())
    time.sleep(0.05)  # small delay to simulate a live event stream, not a burst dump

print("Finished streaming 200 sample events.")