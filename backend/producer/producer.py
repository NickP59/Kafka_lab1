from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable
import pandas as pd
import json
import time
import random
import traceback


BOOTSTRAP_SERVERS = [
    "kafka-1:9092",
    "kafka-2:9092",
    "kafka-3:9092"
]


class KafkaProducerService:
    def __init__(self):
        self.producer = self.connect()

    def connect(self):
        while True:
            try:
                producer = KafkaProducer(
                    bootstrap_servers=BOOTSTRAP_SERVERS,
                    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                    acks='all',
                    retries=5,
                    linger_ms=10,
                    batch_size=16384
                )
                print("Connected to Kafka cluster")
                return producer
            except NoBrokersAvailable:
                print("Kafka not ready, retrying in 5 seconds...")
                time.sleep(5)

    def send_data(self, topic, data):
        try:
            future = self.producer.send(topic, value=data)
            record_metadata = future.get(timeout=5)

            print(
                f"Sent → partition={record_metadata.partition}, "
                f"offset={record_metadata.offset}, "
                f"power={data['power']:.2f}"
            )

        except Exception:
            print("Error sending message:")
            traceback.print_exc()

    def close(self):
        self.producer.flush()
        self.producer.close()


if __name__ == "__main__":
    producer_service = KafkaProducerService()

    df = pd.read_csv("stream_data.csv")

    print("Energy Producer Started")

    try:
        for _, row in df.iterrows():
            data = {
                "timestamp": str(row["timestamp"]),
                "voltage": float(row["voltage"]),
                "current": float(row["current"]),
                "power": float(row["power"]),
                "temperature": float(row["temperature"])
            }

            producer_service.send_data("transactions", data)

            time.sleep(random.uniform(0.1, 0.4))

    except KeyboardInterrupt:
        print("\nProducer stopped manually")

    finally:
        producer_service.close()
        print("Producer closed safely")