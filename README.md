# Kafka-based order-processing system

This project creates a order-processing system using Kafka:
- A producer creates order messages.
- Orders are serialized using Avro.
- A consumer reads the orders.
- The consumer calculates a running average of prices in real time.
- Temporary failures trigger retry logic.
- Messages that permanently fail go to a Dead Letter Queue (DLQ).

