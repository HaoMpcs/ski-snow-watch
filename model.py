import math
import os
import random

SITES = {"pine": ("Pine Bowl", 2750), "ridge": ("Silver Ridge", 3050),
         "summit": ("North Summit", 3350)}
TOPIC = os.getenv("KAFKA_TOPIC", "snowwatch-storm")
BROKERS = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
STORM_START = 62
HOURS = 48


def season(site, year):
    if site in SITES:
        index = list(SITES).index(site)
        seed = 1000 * year + index
    else:
        station_number = int(site.removeprefix("bench-"))
        index = station_number % 3
        seed = (year << 32) + station_number
    rng = random.Random(seed)
    depth = 20 + 10 * index
    for day in range(120):
        temperature = -2 - 3 * index - 4 * math.sin(math.pi * day / 120)
        temperature += rng.gauss(0, 4)
        snow = rng.gammavariate(2, 3) if rng.random() < 0.28 else 0
        depth = max(0.0, depth * 0.98 - max(temperature, 0) * 0.8
                    + (snow if temperature < 1 else 0))
        yield site, year, day, round(depth, 1)


def storm():
    rng = random.Random(53)
    depths = [37.0, 64.0, 87.0]
    for hour in range(HOURS):
        for index, site in enumerate(SITES):
            snow = max(0, 1 - abs(hour - 28 - index * 2) / 13) * (0.8 + index * 0.6)
            depths[index] = max(0, depths[index] + snow + rng.uniform(-0.18, 0.08))
            yield {"site": site, "hour": hour, "depth": round(depths[index], 1)}
