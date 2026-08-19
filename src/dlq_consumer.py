import io
import json
import random

from confluent_kafka import Consumer, Producer
from fastavro import parse_schema, schemaless_reader

from constants import (
    DLQ_CONSUMER_CONFIG,
    DLQ_TOPIC,
    FAILURE_RATE,
    MAX_RETRIES,
    PRODUCER_CONFIG,
    SCHEMA_PATH,
    TOPIC,
)

with open(SCHEMA_PATH, "r") as f:
    schema = parse_schema(json.load(f))


consumer_config = DLQ_CONSUMER_CONFIG.copy()
consumer_config["group.id"] = "dlq-consumer"

consumer = Consumer(consumer_config)
consumer.subscribe([TOPIC])

producer = Producer(PRODUCER_CONFIG)


def deserialize_order(avro_data):
    bytes_reader = io.BytesIO(avro_data)

    return schemaless_reader(
        bytes_reader,
        schema
    )


def delivery_report(err, msg):
    if err is not None:
        print(f"DLQ delivery failed: {err}")
    else:
        print(
            f"Message sent to DLQ: "
            f"{msg.topic()} "
            f"[partition {msg.partition()}]"
        )


def process_order(order):
    if random.random() < FAILURE_RATE:
        raise Exception("Simulated processing failure")

def send_to_dlq(msg, error, attempts):
    headers = [
        ("error", str(error).encode("utf-8")),
        ("attempts", str(attempts).encode("utf-8")),
        ("original-topic", msg.topic().encode("utf-8")),
        ("original-partition", str(msg.partition()).encode("utf-8")),
        ("original-offset", str(msg.offset()).encode("utf-8")),
    ]

    producer.produce(
        topic=DLQ_TOPIC,
        value=msg.value(),
        key=msg.key(),
        headers=headers,
        callback=delivery_report
    )

    producer.flush()

total = 0.0
count = 0

print(f"Listening for messages on topic: {TOPIC}")
print(f"DLQ topic: {DLQ_TOPIC}")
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
        
        print(
            f"\nReceived order: "
            f"{order['orderId']} | "
            f"{order['product']} | "
            f"${order['price']:.2f}"
        )

        success = False
        last_error = None

        for attempt in range(1, MAX_RETRIES + 1):
            print(
                f"Attempt {attempt}/{MAX_RETRIES} for order {order['orderId']}"
            )

            try:
                process_order(order)
                success = True
                break
            except Exception as e:
                last_error = e
                print(f"Attempt {attempt} failed: {e}")

        if success:
            consumer.commit(message=msg)
            price = order["price"]
            total += price
            count += 1
            average = total / count

            print(
                f"Order {order['orderId']} processed successfully\n"
                f"Running average → ${average:.2f}"
            )

        else:
            print(
                f"Order {order['orderId']} failed after {MAX_RETRIES} attempts"
            )

            send_to_dlq(
                msg,
                last_error,
                MAX_RETRIES
            )

            # only commit the original message after it's successfully sent to the DLQ.
            consumer.commit(message=msg)

            print(
                f"Order {order['orderId']} sent to DLQ"
            )

except KeyboardInterrupt:
    print("\nStopping consumer...")

finally:
    consumer.close()
    producer.flush()
