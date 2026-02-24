from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    'processed-data',
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='earliest',
    group_id='hard-debug-999',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

print("Connected")

for message in consumer:
    print(message.value)
