# Kafka-based order-processing system

This project creates a order-processing system using Kafka:
- A producer creates order messages.
- Orders are serialized using Avro.
- A consumer reads the orders.
- The consumer calculates a running average of prices in real time.
- Temporary failures trigger retry logic.
- Messages that permanently fail go to a Dead Letter Queue (DLQ).

# Getting Started

## Requirements
1. Python >= 3.12
2. uv
3. Docker

## Run Docker compose
```bash
docker compose up -d
```

```bash
# check that it's running:
docker compose ps
# you should see:
NAME      STATUS
kafka     Up
```

## Create the two topics `orders` and `orders.DLQ`

```bash
docker exec kafka kafka-topics \
  --bootstrap-server localhost:9092 \
  --create \
  --topic orders \
  --partitions 1 \
  --replication-factor 1

# create the DLQ:
docker exec kafka kafka-topics \
  --bootstrap-server localhost:9092 \
  --create \
  --topic orders.DLQ \
  --partitions 1 \
  --replication-factor 1
```

```bash
# check that they're running:
docker exec kafka kafka-topics \
  --bootstrap-server localhost:9092 \
  --list
# you should see:
orders
orders.DLQ
```

## Activate virtual environment
```bash
uv venv --python 3.12.12
# for Linux/macOS:
source .venv/bin/activate
# for Windows
.venv\Script\activate
```

## Install Dependencies
```bash
uv sync
```

# Run the Application

## Run the consumers

There are 3 consumers:
1. *Normal Consumer*: Subscribes to Producer and deseriealizes AVRO data and prints.
2. *Average Consumer*: Calculates a running average of orders recieved from producer.
3. *DQL Consumer*: Simulates failure, retries and Dead Letter Queue (DLQ)

```bash
cd src
python normal_consumer.py
python average_consumer.py
python dlq_consumer.py
```

## Run the producer
```bash
python producer.py
```

# Visualize using the UI

Go to `http://localhost:8080`. You will be able to inspect:

## Topics

![alt text](images/topics.png)

You can click on `TOPIC` or `TOPIC.DLQ` to inspect messages inside them:

![alt text](images/dlq-messages.png)

## Consumer Groups

![alt text](images/consumers.png)

You can inspect their partitions and offsets.