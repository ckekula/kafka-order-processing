SCHEMA_PATH = "schema.avsc"
TOPIC = "orders"

PRODUCER_CONFIG = {
    "bootstrap.servers": "localhost:9092"
}

CONSUMER_CONFIG = {
    "bootstrap.servers": "localhost:9092",
    "group.id": "order-consumer-group",
    "auto.offset.reset": "earliest"
}