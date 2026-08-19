import io
import json
import random
import time

from confluent_kafka import Producer
from fastavro import parse_schema, schemaless_writer

from constants import PRODUCER_CONFIG, SCHEMA_PATH, TOPIC

with open(SCHEMA_PATH, "r") as f:
    schema = json.load(f)

schema = parse_schema(schema)
producer = Producer(PRODUCER_CONFIG)
products = [
    "Product1",
    "Product2",
    "Product3",
    "Product4",
    "Product5"
]


def serialize_order(order):
    bytes_writer = io.BytesIO()

    schemaless_writer(
        bytes_writer,
        schema,
        order
    )

    return bytes_writer.getvalue()


def delivery_report(err, msg):
    if err is not None:
        print(f"Message delivery failed: {err}")
    else:
        print(
            f"Order delivered to {msg.topic()} "
            f"[partition {msg.partition()}]"
        )


order_id = 1000

while True:
    order_id += 1

    product = random.choice(products)
    price = random.uniform(10, 100)

    order = {
        "orderId": str(order_id),
        "product": product,
        "price": float(price)
    }

    avro_data = serialize_order(order)

    producer.produce(
        topic=TOPIC,
        value=avro_data,
        callback=delivery_report
    )

    producer.poll(0)

    print(
        f"Produced order: "
        f"{order['orderId']} | "
        f"{order['product']} | "
        f"{order['price']:.2f}"
    )

    time.sleep(1)
