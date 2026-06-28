# EmoStream

EmoStream is a small event-driven streaming demo built with Flask, Kafka, Spark, Redis, and Python sockets. Clients post emoji events to an HTTP ingest service, Spark aggregates them in short windows, and the reduced stream is fanned out through cluster publishers and subscribers to connected socket clients.

## Architecture

```text
client.py -> Flask ingest server -> Kafka topic: emoji
          -> Spark streaming job -> Kafka topic: aggregated_emoji
          -> Main publisher -> Kafka topic: main
          -> Cluster publishers -> Kafka topics: cluster_1, cluster_2
          -> Subscribers -> TCP sockets on ports 6001-6004
          -> Connected clients print scaled emoji output
```

## Project Files

- `server.py`: Flask API that accepts `POST /` requests and publishes emoji events to Kafka.
- `spark.py`: Spark Structured Streaming job that reads raw emoji events, aggregates them in 2-second windows, and writes scaled results back to Kafka.
- `main_publisher.py`: Forwards aggregated messages from `aggregated_emoji` to the `main` topic.
- `cluster1.py`, `cluster2.py`: Consume from `main` and broadcast into cluster-specific Kafka topics.
- `subscriber1.py` to `subscriber4.py`: Start subscriber processes that consume a cluster topic and expose a socket server.
- `client.py`: Sends sample emoji events and listens to one subscriber socket for updates.
- `module.py`: Shared runtime logic for registries, publishers, subscribers, and client assignment.

## How It Works

1. `client.py` sends emoji payloads to `http://127.0.0.1:5000/`.
2. `server.py` writes each payload to the Kafka topic `emoji`.
3. `spark.py` reads `emoji`, groups events by `emoji_type` in 2-second windows, and emits scaled counts to `aggregated_emoji`.
4. `main_publisher.py` forwards those results to the `main` topic.
5. Each cluster publisher reads from `main` and republishes to `cluster_1` or `cluster_2`.
6. Subscribers attach to the least-loaded cluster, then expose TCP sockets on ports `6001` through `6004`.
7. Clients connect to an available subscriber and print the broadcast emoji stream.

## Load Balancing Behavior

- Cluster assignment is tracked in Redis by `SubscriberRegistry`.
- Client assignment is tracked in Redis by `ClientRegistry`.
- Each cluster allows up to `2` subscribers.
- Each subscriber allows up to `2` clients.
- Socket ports are fixed:
  - Subscriber 1: `6001`
  - Subscriber 2: `6002`
  - Subscriber 3: `6003`
  - Subscriber 4: `6004`

## Prerequisites

- Python 3
- Apache Kafka running on `localhost:9092`
- Apache Spark with PySpark
- Redis running on `localhost:6383`

Install the Python packages used by the project:

```bash
pip install flask kafka-python redis requests pyspark
```

## Startup Order

Open separate terminals and start the services in this order.

1. Start Redis on the port used by the code:

```bash
redis-server --port 6383
```

2. Start Kafka and make sure the broker is reachable at `localhost:9092`.

3. Start the HTTP ingest server:

```bash
python server.py
```

4. Start the Spark streaming job:

```bash
python spark.py
```

5. Start the main publisher:

```bash
python main_publisher.py
```

6. Start both cluster publishers:

```bash
python cluster1.py
python cluster2.py
```

7. Start subscriber processes:

```bash
python subscriber1.py
python subscriber2.py
python subscriber3.py
python subscriber4.py
```

8. Start one or more sample clients:

```bash
python client.py
```

## Example Event Payload

The ingest server expects JSON in this shape:

```json
{
  "emoji_type": "😀",
  "timestamp": "2025-07-08T10:12:00"
}
```

## Notes

- `client.py` both sends sample traffic and listens for socket output.
- The Spark job uses a checkpoint directory at `./output/check_point`.
- The current code assumes local development and hardcodes hostnames and ports.
- `server.py` imports `datetime` but does not use it.
- `module.py` still contains a docstring on `receive_updates`; I left it as code documentation rather than changing behavior.

## Troubleshooting

- If subscribers fail to attach, confirm Redis is running on port `6383`.
- If no output appears in the client, check that Kafka, Spark, the main publisher, both cluster publishers, and at least one subscriber are all running.
- If clients report that all subscribers are busy, start more subscriber processes or disconnect an existing client.
