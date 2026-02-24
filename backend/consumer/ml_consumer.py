from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import NoBrokersAvailable
import json
import joblib
import pandas as pd
import traceback
import time
from collections import deque
import numpy as np

POWER_WINDOW = deque(maxlen=10)

BOOTSTRAP_SERVERS = [
    "kafka-1:9092",
    "kafka-2:9092",
    "kafka-3:9092"
]

def connect_consumer():
    while True:
        try:
            consumer = KafkaConsumer(
                "transactions",
                bootstrap_servers=BOOTSTRAP_SERVERS,
                auto_offset_reset="latest",
                group_id="ml-processing-group",
                enable_auto_commit=True,
                value_deserializer=lambda x: json.loads(x.decode("utf-8"))
            )
            print("ML Consumer connected")
            return consumer
        except NoBrokersAvailable:
            print("Kafka not ready, retrying in 5 seconds...")
            time.sleep(5)


def connect_producer():
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks="all"
            )
            print("ML Producer connected")
            return producer
        except NoBrokersAvailable:
            print("Kafka not ready, retrying in 5 seconds...")
            time.sleep(5)


# Подключения
consumer = connect_consumer()
producer = connect_producer()

# Загрузка модели
model = joblib.load("models/forest.pkl")

print("ML Consumer Started")

REQUIRED_FIELDS = ["timestamp", "voltage", "current", "power", "temperature"]


for message in consumer:
    try:
        data = message.value

        if not all(key in data for key in REQUIRED_FIELDS):
            print("Skipping malformed message:", data)
            continue
        
        timestamp = pd.to_datetime(data["timestamp"])


        X = pd.DataFrame([{
            "voltage": float(data["voltage"]),
            "current": float(data["current"]),
            "power": float(data["power"]),
            "temperature": float(data["temperature"]),
        }])
        
        prediction = model.predict(X)

        anomaly = int(prediction[0])
        data["anomaly"] = anomaly

        future = producer.send("processed-data", value=data)
        record_metadata = future.get(timeout=5)

        status = "ANOMALY" if anomaly else "Normal"

        print(
            f"[Partition {message.partition}] "
            f"{status} | "
            f"Power={data['power']:.2f} | "
            f"Offset={record_metadata.offset}"
        )

    except Exception:
        print("Error processing message:")
        traceback.print_exc()