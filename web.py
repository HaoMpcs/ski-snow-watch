import json
import time
from contextlib import asynccontextmanager
from pathlib import Path
from uuid import UUID, uuid4

from cassandra import InvalidRequest
from fastapi import BackgroundTasks, FastAPI, HTTPException
from fastapi.responses import FileResponse
from kafka import KafkaProducer

from model import BROKERS, HOURS, SITES, STORM_START, TOPIC, storm
from store import KEYSPACE, connect, setup


@asynccontextmanager
async def lifespan(app):
    cluster, app.state.db = connect()
    try:
        setup(app.state.db)
        yield
    finally:
        cluster.shutdown()


app = FastAPI(lifespan=lifespan)


@app.get("/")
def home():
    return FileResponse(Path(__file__).with_name("index.html"))


@app.get("/api/sites")
def sites():
    return [{"id": site, "name": name, "elevation": elevation}
            for site, (name, elevation) in SITES.items()]


@app.get("/api/benchmark/{station}")
def benchmark(station: int):
    if not 0 <= station < 1000:
        raise HTTPException(404, "Choose a station from 0 to 999")
    site = f"bench-{station:06d}"
    try:
        rows = list(app.state.db.execute(
            "SELECT day,low,median,high FROM snowwatch_bench_1000.baseline WHERE site=%s",
            (site,)))
    except InvalidRequest as error:
        raise HTTPException(404, "Run the batch scale test first") from error
    if not rows:
        raise HTTPException(404, "Run the batch scale test first")
    return {"site": site, "baseline": [row._asdict() for row in rows]}


def publish(producer, run):
    try:
        for event in storm():
            if event["hour"] and event["site"] == next(iter(SITES)):
                time.sleep(1)
            producer.send(TOPIC, key=f"{run}:{event['site']}".encode(),
                          value=json.dumps({"run": str(run), **event}).encode()).get(timeout=10)
    finally:
        producer.close(timeout=5)


@app.post("/api/replay", status_code=202)
def replay(tasks: BackgroundTasks):
    try:
        producer = KafkaProducer(bootstrap_servers=BROKERS, acks="all", max_block_ms=5000)
    except Exception as error:
        raise HTTPException(503, "Kafka is unavailable") from error
    run = uuid4()
    tasks.add_task(publish, producer, run)
    return {"run": run, "hours": HOURS}


@app.get("/api/snow/{site}")
def snow(site: str, run: UUID | None = None):
    if site not in SITES:
        raise HTTPException(404, "Unknown station")
    db = app.state.db
    baseline = list(db.execute(
        f"SELECT day,low,median,high FROM {KEYSPACE}.baseline WHERE site=%s AND day IN (%s,%s)",
        (site, STORM_START, STORM_START + 1)))
    readings = list(db.execute(
        f"SELECT hour,depth FROM {KEYSPACE}.observations WHERE run=%s AND site=%s LIMIT %s",
        (run, site, HOURS))) if run else []
    readings.reverse()
    by_hour = {row.hour: row.depth for row in readings}
    latest = readings[-1] if readings else None
    prior = by_hour.get(latest.hour - 24) if latest else None
    return {"baseline": [row._asdict() for row in baseline],
            "readings": [row._asdict() for row in readings],
            "change": round(latest.depth - prior, 1) if prior is not None else None}
