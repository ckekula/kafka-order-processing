import io
import json

from confluent_kafka import Consumer
from fastavro import parse_schema, schemaless_reader

from constants import AVERAGE_CONSUMER_CONFIG, SCHEMA_PATH, TOPIC

with open(SCHEMA_PATH, "r") as f:
    schema = parse_schema(json.load(f))

consumer = Consumer(AVERAGE_CONSUMER_CONFIG)
consumer.subscribe([TOPIC])


def deserialize_order(avro_data):
    return schemaless_reader(
        io.BytesIO(avro_data),
        schema
    )


total = 0.0
count = 0

print("Calculating running average...")

try:
    while True:
        msg = consumer.poll(1.0)

        if msg is None:
            continue

        if msg.error():
            print(f"Kafka error: {msg.error()}")
            continue

        order = deserialize_order(msg.value())
        price = order["price"]
        total += price
        count += 1
        average = total / count

        print(
            f"Order {order['orderId']} → ${price:.2f}\n"
            f"Running average → ${average:.2f}"
        )
except KeyboardInterrupt:
    print("\nStopping consumer...")
finally:
    consumer.close()
