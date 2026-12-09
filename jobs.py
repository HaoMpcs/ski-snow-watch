import os
import sys
from uuid import UUID

from pyspark.sql import SparkSession, functions as F

from model import BROKERS, HOURS, SITES, TOPIC, season
from store import KEYSPACE, connect, setup


def write_rows(rows, statement, values):
    cluster, db = connect()
    try:
        insert = db.prepare(statement)
        for row in rows:
            db.execute(insert, values(row))
    finally:
        cluster.shutdown()


def write_baseline(rows):
    write_rows(rows, f"INSERT INTO {KEYSPACE}.baseline (site,day,low,median,high) "
                     "VALUES (?,?,?,?,?)",
               lambda row: (row.site, row.day, row.band[0], row.band[1], row.band[2]))


def write_observations(rows):
    write_rows(rows, f"INSERT INTO {KEYSPACE}.observations (run,site,hour,depth) "
                     "VALUES (?,?,?,?)",
               lambda row: (UUID(row.run), row.site, row.hour, row.depth))


def batch(spark, root):
    station_count = int(os.getenv("BENCHMARK_STATIONS", "0"))
    if station_count:
        if not 1 <= station_count <= 100000 or KEYSPACE == "snowwatch":
            raise ValueError("Benchmark requires 1–100000 stations and a separate CASSANDRA_KEYSPACE")
        sites = [f"bench-{number:06d}" for number in range(station_count)]
        root = f"{root}/benchmark/{station_count}"
    else:
        sites = SITES
    inputs = [(site, year) for site in sites for year in range(2020, 2025)]
    observations = spark.sparkContext.parallelize(inputs, min(len(inputs), 48)).flatMap(
        lambda item: season(*item))
    history = f"{root}/history"
    spark.createDataFrame(observations, "site string, year int, day int, depth double"
                          ).write.mode("overwrite").partitionBy("year").parquet(history)
    (spark.read.parquet(history).groupBy("site", "day")
     .agg(F.percentile_approx("depth", [0.25, 0.5, 0.75]).alias("band"))
     .repartition("site").foreachPartition(write_baseline))


def stream(spark, root):
    from kafka.admin import KafkaAdminClient, NewTopic
    from kafka.errors import TopicAlreadyExistsError

    if os.getenv("CREATE_TOPIC", "1") == "1":
        admin = KafkaAdminClient(bootstrap_servers=BROKERS)
        try:
            admin.create_topics([NewTopic(TOPIC, 3, 1)])
        except TopicAlreadyExistsError:
            pass
        finally:
            admin.close()
    records = (spark.readStream.format("kafka")
               .option("kafka.bootstrap.servers", BROKERS)
               .option("subscribe", TOPIC).option("startingOffsets", "earliest").load())
    schema = "run string, site string, hour int, depth double"
    observations = (records.select(F.from_json(F.col("value").cast("string"), schema).alias("event"))
                    .select("event.*").where(
                        F.col("run").rlike("^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$")
                        & F.col("site").isin(list(SITES)) & F.col("hour").between(0, HOURS - 1)
                        & F.col("depth").between(0, 1000)))
    (observations.writeStream.option("checkpointLocation", f"{root}/checkpoints/{TOPIC}")
     .foreachBatch(lambda rows, _: rows.foreachPartition(write_observations))
     .start().awaitTermination())


if __name__ == "__main__":
    mode = sys.argv[1]
    if mode not in {"batch", "stream"}:
        raise SystemExit("Use batch or stream")
    cluster, db = connect()
    try:
        setup(db)
    finally:
        cluster.shutdown()
    spark = (SparkSession.builder.appName(f"Snow Watch {mode}")
             .config("spark.sql.shuffle.partitions", "12")
             .config("spark.executorEnv.CASSANDRA_HOSTS",
                     os.getenv("CASSANDRA_HOSTS", "127.0.0.1"))
             .config("spark.executorEnv.CASSANDRA_KEYSPACE", KEYSPACE).getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        job = batch if mode == "batch" else stream
        job(spark, os.environ["DATA_ROOT"].rstrip("/"))
    finally:
        spark.stop()
