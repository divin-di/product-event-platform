# Optional Kafka source integration

The local acceptance harness uses the file-source adapter. A Kafka source and producer are included, but no live Kafka broker, Docker runtime or external connector execution was tested here. The compose broker is plaintext, single-node, and loopback-only for local synthetic development, not production.

Prerequisites: Docker Compose, Java 17/21, Python 3.12, Maven artifact access for the matching Spark Kafka connector.

```bash
python -m pip install -r requirements-kafka.txt
docker compose -f infra/kafka-compose.yml up -d
docker compose -f infra/kafka-compose.yml exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --if-not-exists \
  --topic product-events --partitions 6 --replication-factor 1

python -m event_platform.generate --out build/deliveries --users 2000
python -m event_platform.publish_kafka --delivery build/deliveries/01_initial
# Explicitly authorized local write to the synthetic development broker:
python -m event_platform.publish_kafka --delivery build/deliveries/01_initial --execute

export PYSPARK_SUBMIT_ARGS="--packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 pyspark-shell"
python -m event_platform.cli ingest --source kafka --root build/kafka-platform
python -m event_platform.cli dedup --root build/kafka-platform
python -m event_platform.cli windows --root build/kafka-platform
python -m event_platform.cli snapshot --root build/kafka-platform
```

Repeat publisher and ingestion commands for clock advance and late deliveries. Keep the same Kafka topic and checkpoint. Use **different roots** for file and Kafka adapters to avoid reusing state or append-sink logs. The Kafka connector Maven artifact must match Spark runtime/Scala binary version. For continuous mode pass `--continuous` and operate each streaming stage as an independently supervised process after initializing upstream output. Use an externally managed durable store and suitable commit protocol in a distributed deployment.

Broker producer retry/idempotence does not eliminate business duplicates from client replay; raw + canonical logic does. Stop the local broker when finished using `docker compose -f infra/kafka-compose.yml down` (does not request volume deletion).

References:
- [Spark Structured Streaming Kafka source](https://spark.apache.org/docs/4.0.1/structured-streaming-kafka-integration.html)
- [Spark Structured Streaming event-time and dedup](https://spark.apache.org/docs/4.0.1/streaming/apis-on-dataframes-and-datasets.html)
- [Apache Kafka official releases and image](https://kafka.apache.org/downloads/)
