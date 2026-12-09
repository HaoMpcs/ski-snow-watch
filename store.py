import os
import re

from cassandra.cluster import Cluster

KEYSPACE = os.getenv("CASSANDRA_KEYSPACE", "snowwatch")
if not re.fullmatch(r"[a-z][a-z0-9_]{0,47}", KEYSPACE):
    raise ValueError("Invalid CASSANDRA_KEYSPACE")


def connect():
    cluster = Cluster(os.getenv("CASSANDRA_HOSTS", "127.0.0.1").split(","))
    try:
        return cluster, cluster.connect()
    except Exception:
        cluster.shutdown()
        raise


def setup(db):
    rf = int(os.getenv("CASSANDRA_RF", "1"))
    db.execute(f"""CREATE KEYSPACE IF NOT EXISTS {KEYSPACE}
        WITH replication = {{'class': 'SimpleStrategy', 'replication_factor': {rf}}}""")
    db.execute(f"""CREATE TABLE IF NOT EXISTS {KEYSPACE}.baseline (
        site text, day int, low double, median double, high double,
        PRIMARY KEY (site, day))""")
    db.execute(f"""CREATE TABLE IF NOT EXISTS {KEYSPACE}.observations (
        run uuid, site text, hour int, depth double,
        PRIMARY KEY ((run, site), hour)) WITH CLUSTERING ORDER BY (hour DESC)
        AND default_time_to_live = 604800""")
