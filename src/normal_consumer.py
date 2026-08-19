import io
import json

from confluent_kafka import Consumer
from fastavro import parse_schema, schemaless_reader

from constants import NORMAL_CONSUMER_CONFIG, SCHEMA_PATH, TOPIC

with open(SCHEMA_PATH, "r") as f:
    schema = json.load(f)

schema = parse_schema(schema)

consumer = Consumer(NORMAL_CONSUMER_CONFIG)
consumer.subscribe([TOPIC])


def deserialize_order(avro_data):
    bytes_reader = io.BytesIO(avro_data)

    order = schemaless_reader(
        bytes_reader,
        schema
    )

    return order

print("Listening for messages on topic:", TOPIC)

try:
    while True:
        msg = consumer.poll(1.0)

        if msg is None:
            continue

        if msg.error():
            print(f"Kafka error: {msg.error()}")
            continue

        avro_data = msg.value()
        order = deserialize_order(avro_data)

        print(order)
except KeyboardInterrupt:
    print("\nStopping consumer...")
finally:
    consumer.close()