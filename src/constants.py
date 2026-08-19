SCHEMA_PATH = "schema.avsc"
TOPIC = "orders"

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