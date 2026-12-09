# Ski Snow Watch

Compare snow depth at three fictional Colorado ski areas during a simulated storm. The page shows the historical median and middle 50%, the latest depth, and the change over the preceding 24 simulated hours.

## Run locally

Start Docker Desktop or Docker Engine. Allow roughly 6 GB of memory for Docker. From this folder run:

```sh
docker compose build
docker compose up
```

Open http://localhost:8000. The button enables once Spark has populated the historical view. Click **Start storm replay** and watch the three cards update over roughly one minute. The Spark consumer may take longer on the first run while it downloads the Kafka connector. Run `docker compose logs batch stream` to see their progress. A batch job that exits with code 0 has finished normally.

For a short demo, show the historical bands before clicking replay, then show the blue lines and 24-hour changes. After hour 24, compare the displayed change with the difference between hour 24 and hour 0. The page URL includes the replay ID, so reloading reopens that run. To inspect the data directly, use `/api/snow/pine?run=<id>`.

[Screenshot of a completed replay](demo.png). The local Docker run was checked against the generator for all 144 observations and all three final 24-hour changes.

## Data and design

- **Batch.** `model.py` generates five reproducible synthetic seasons per station. Spark writes year-partitioned Parquet to HDFS, then computes approximate 25th, 50th, and 75th percentiles by station and days since December 1.
- **Speed.** The web app publishes 48 hourly observations per station to Kafka, with one simulated hour per second. Spark Structured Streaming checkpoints on HDFS and writes observations to Cassandra. The primary key contains the replay ID, station ID, and hour, so retries overwrite the same row. Replay rows expire after seven days.
- **Serving.** FastAPI reads two baseline rows and a bounded replay partition by key. It computes the 24-hour change from two readings with simulated hours exactly 24 apart. No change appears until both readings exist. The page polls while the replay runs.

I chose precomputed baselines so user requests do not run Spark jobs or scan historical files. I considered a single SQL database and direct reads from CSV, but HDFS, Kafka, and Cassandra let storage, ingestion, and serving scale independently. Batch baselines and replay readings use separate tables so a batch rebuild cannot overwrite an in-progress replay. The synthetic model is intentionally simple and is suitable for exercising the pipeline.

## Run on a cluster

Use an existing HDFS, Kafka and Cassandra deployment reachable by the Spark driver, workers, and web host. Cassandra is a separate prerequisite if the cluster does not provide it. The commands below assume Spark 3.5.6 for Scala 2.12, compatible Python environments with the dependencies in `requirements.txt` on the driver and workers, and plaintext Kafka on a private network. Use a unique HDFS directory, Kafka topic, and Cassandra keyspace for your own deployment. Precreate the Kafka topic with multiple partitions and a replication factor appropriate for the cluster. For a multi-datacenter Cassandra setup, precreate the keyspace with its intended replication strategy.

```sh
export DATA_ROOT=hdfs:///user/YOUR_ID/snowwatch
export KAFKA_BOOTSTRAP=broker1:9092,broker2:9092
export KAFKA_TOPIC=YOUR_ID-snowwatch
export CASSANDRA_HOSTS=cassandra1,cassandra2
export CASSANDRA_KEYSPACE=your_id_snowwatch
export CASSANDRA_RF=3
export CREATE_TOPIC=0

spark-submit --master yarn --deploy-mode client --py-files model.py,store.py jobs.py batch

spark-submit --master yarn --deploy-mode client --py-files model.py,store.py \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6 jobs.py stream
```

In a second terminal on a reachable host with the same environment variables, run `uvicorn web:app --host 127.0.0.1 --port 8000`. Use an SSH local port forward if that host is remote. The Spark job forwards the Cassandra hosts and keyspace to executors.

The local Compose stack uses one node per storage service and local Spark threads. The cluster entry points use the same application code against distributed services. Generated Parquet and runtime dependencies are created at setup time and are not bundled in the submission.

## Batch scale test

With the local stack running, build the current code and run a separate batch job:

```sh
docker compose build batch
time docker compose run --rm --no-deps \
  -e BENCHMARK_STATIONS=1000 -e CASSANDRA_KEYSPACE=snowwatch_bench_1000 batch
```

This generates 600,000 daily readings from 1,000 synthetic stations across five seasons. Spark stores the readings under `/snowwatch/benchmark/1000/history` in HDFS and writes 120,000 daily baseline rows to the separate Cassandra keyspace. The demo keeps using its three original stations.

One local Docker run with Spark `local[2]` took 119.54 seconds from container launch through the Cassandra writes, excluding the image build and follow-up checks. I counted the input and output rows from storage and checked one median against the generator. The Parquet files occupied about 836 KiB before HDFS replication. This measures the batch pipeline on one machine.

Open **Batch scale test** on the dashboard and enter a station number from 0 to 999. The lookup reads that station's baseline from the benchmark keyspace and displays the median and middle 50% for day 62.

## AI Assistance

I used OpenAI Codex to help choose the project scope, design the pipeline, implement the synthetic data generator, Spark jobs, API, UI, and Docker setup, run and verify the batch scale test, and draft and check this README.
