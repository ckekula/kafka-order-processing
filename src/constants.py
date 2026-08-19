SCHEMA_PATH = "schema.avsc"
TOPIC = "orders"
DLQ_TOPIC = f"{TOPIC}.DLQ"
MAX_RETRIES = 3
FAILURE_RATE = 0.75

PRODUCER_CONFIG = {
    "bootstrap.servers": "localhost:9092"
}

NORMAL_CONSUMER_CONFIG = {
    "bootstrap.servers": "localhost:9092",
    "group.id": "order-consumer-group",
    "auto.offset.reset": "earliest"
}

AVERAGE_CONSUMER_CONFIG = {
    "bootstrap.servers": "localhost:9092",
    "group.id": "order-average-consumer",
    "auto.offset.reset": "earliest",
}

DLQ_CONSUMER_CONFIG = {
    "bootstrap.servers": "localhost:9092",
    "group.id": "order-dlq-consumer",
    "auto.offset.reset": "earliest",
}