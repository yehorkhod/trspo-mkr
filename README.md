# Kafka request–reply (Clojure / Leiningen)

MKR implementation — two standalone services talking over Apache Kafka using
the **request–reply** pattern. The producer sends a `start,finish` range; the
consumer computes the average number of Collatz-sequence steps over that range
and replies.

```
┌──────────┐  demo-requests   ┌────────────┐
│ Producer │ ───────────────► │  Consumer  │
│          │                  │ (Responder)│
│          │ ◄─────────────── │            │
└──────────┘  demo-responses  └────────────┘
```

Both services are written in **Clojure** with **Leiningen** and use the
official `org.apache.kafka:kafka-clients` Java client through interop.

## Layout

```
trspo-mkr/
├── producer/
│   ├── Dockerfile
│   ├── project.clj
│   └── src/producer/core.clj
└── consumer/
    ├── Dockerfile
    ├── project.clj
    └── src/consumer/core.clj
```

## Configuration

All settings are constants in source (`producer/src/producer/core.clj`,
`consumer/src/consumer/core.clj`):

| Constant            | Value                                  |
| ------------------- | -------------------------------------- |
| `BOOTSTRAP-SERVERS` | `kafka:29092`                          |
| `REQUEST-TOPIC`     | `demo-requests`                        |
| `RESPONSE-TOPIC`    | `demo-responses`                       |
| `START` / `FINISH`  | `10` / `100` (producer only)           |
| `GROUP-ID`          | `demo-responder-group` (consumer only) |

For local runs (outside the docker network) change `BOOTSTRAP-SERVERS` to
`localhost:9092` in both files.

## Running with Docker

### 1. Create the docker network

```bash
docker network create kafka-net
```

### 2. Start Kafka (KRaft, no Zookeeper)

```bash
docker run -d --name kafka --network kafka-net -p 9092:9092 \
  -e KAFKA_NODE_ID=1 \
  -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@kafka:9093 \
  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_LISTENERS=PLAINTEXT://0.0.0.0:29092,CONTROLLER://0.0.0.0:9093,PLAINTEXT_HOST://0.0.0.0:9092 \
  -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://kafka:29092,PLAINTEXT_HOST://localhost:9092 \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT \
  -e KAFKA_INTER_BROKER_LISTENER_NAME=PLAINTEXT \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
  -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
  -e KAFKA_AUTO_CREATE_TOPICS_ENABLE=true \
  -e CLUSTER_ID=MkU3OEVBNTcwNTJENDM2Qk \
  -v kafka-data:/var/lib/kafka/data \
  confluentinc/cp-kafka:7.7.1
```

### 3. Build the producer and consumer images

Each Dockerfile expects its own folder as build context:

```bash
docker build -t kafka-demo-consumer ./consumer
docker build -t kafka-demo-producer ./producer
```

### 4. Run the services

```bash
docker run -d --name kafka-consumer --network kafka-net kafka-demo-consumer
docker run -d --name kafka-producer --network kafka-net kafka-demo-producer
```

### 5. Inspect the logs

```bash
docker logs kafka-producer
docker logs kafka-consumer
```

Expected producer output:

```
-> Запит надіслано: start=10 finish=100 (id=...)
<- Отримано відповідь: avgSteps=37.78
Готово. Контейнер живе. Ctrl+C / docker stop — вихід.
```

Expected consumer output:

```
Чекаю запитів у 'demo-requests'. Ctrl+C — вихід.
<- Отримано запит: start=10 finish=100
-> Надіслано відповідь: avgSteps=37.78
```

### 6. Tear down

```bash
docker rm -f kafka-producer kafka-consumer kafka
docker network rm kafka-net
docker volume rm kafka-data
```

## Local run (no Docker)

> Requires a local Leiningen install and Kafka listening on `localhost:9092`.

Temporarily set `BOOTSTRAP-SERVERS` to `"localhost:9092"` in
`producer/src/producer/core.clj` and `consumer/src/consumer/core.clj`, then:

```bash
# Consumer
cd consumer && lein run

# Producer (in a separate terminal)
cd producer && lein run
```

## What the consumer computes

For each `n` in the inclusive range `[start..finish]` it counts the number of
Collatz steps required to reach `1`:

- if `n` is even → `n := n / 2`
- if `n` is odd  → `n := 3n + 1`

The reply is the arithmetic mean of those step counts, formatted as `%.2f`.

## Defense questions (short answers)

1. **`correlation-id`** is a unique identifier (UUID) the producer puts in the
   message headers. The consumer copies it onto the reply so the producer can
   pick out *its* response from `demo-responses` among possibly many replies
   for other clients (the response topic can be shared).

2. **Subscribe before sending.** Kafka assigns partitions only after the
   consumer joins a group (rebalance). If the request is sent first, the reply
   may arrive before the rebalance completes and be lost (offset has already
   moved past it because `auto.offset.reset` is `latest`). Subscribing and
   polling once warms the assignment up before the request goes out.

3. **`localhost:9092` vs `kafka:29092`** are two advertised listeners on the
   same broker. `localhost:9092` is for clients on the docker host (forwarded
   port). `kafka:29092` is for clients **inside** the `kafka-net` docker
   network, addressed by the container's DNS name (`kafka`).
