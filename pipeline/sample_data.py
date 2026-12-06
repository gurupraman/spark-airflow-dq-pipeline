"""Generate a small synthetic month of taxi trips (with realistic defects) for tests and offline demos.

The real TLC file is ~3M rows; this produces a few thousand rows with the
same schema and the same kinds of problems found in the real data:
negative fares, zero-distance trips, timestamps from the wrong year,
dropoff before pickup, unknown zones and exact duplicate rows.
"""
from __future__ import annotations

import argparse
import calendar
import csv
import os
import random
from datetime import datetime, timedelta

ZONES = [
    (1, "EWR", "Newark Airport"), (4, "Manhattan", "Alphabet City"), (13, "Manhattan", "Battery Park City"),
    (43, "Manhattan", "Central Park"), (48, "Manhattan", "Clinton East"), (79, "Manhattan", "East Village"),
    (132, "Queens", "JFK Airport"), (138, "Queens", "LaGuardia Airport"), (161, "Manhattan", "Midtown Center"),
    (186, "Manhattan", "Penn Station/Madison Sq West"), (230, "Manhattan", "Times Sq/Theatre District"),
    (236, "Manhattan", "Upper East Side North"), (237, "Manhattan", "Upper East Side South"),
    (61, "Brooklyn", "Crown Heights North"), (181, "Brooklyn", "Park Slope"), (69, "Bronx", "East Concourse/Concourse Village"),
    (264, "Unknown", "N/A"), (265, "N/A", "Outside of NYC"),
]
ZONE_IDS = [z[0] for z in ZONES]


def _good_trip(rng: random.Random, year: int, month: int) -> dict:
    days = calendar.monthrange(year, month)[1]
    pickup = datetime(year, month, 1) + timedelta(seconds=rng.randrange(days * 86400))
    dist = round(rng.lognormvariate(0.6, 0.8), 2) + 0.1
    dur = timedelta(minutes=max(2.0, dist * rng.uniform(2.5, 6.0)))
    fare = round(3.0 + dist * 2.5 + dur.total_seconds() / 60 * 0.5, 2)
    tip = round(fare * rng.choice([0, 0.15, 0.2, 0.25]), 2)
    return {
        "VendorID": rng.choice([1, 2]),
        "tpep_pickup_datetime": pickup,
        "tpep_dropoff_datetime": pickup + dur,
        "passenger_count": rng.choice([1, 1, 1, 2, 3, None]),
        "trip_distance": dist,
        "RatecodeID": 1,
        "store_and_fwd_flag": "N",
        "PULocationID": rng.choice(ZONE_IDS[:-2]),
        "DOLocationID": rng.choice(ZONE_IDS[:-2]),
        "payment_type": rng.choice([1, 1, 1, 2, 4]),
        "fare_amount": fare,
        "extra": 1.0,
        "mta_tax": 0.5,
        "tip_amount": tip,
        "tolls_amount": 0.0,
        "improvement_surcharge": 1.0,
        "total_amount": round(fare + tip + 2.5 + 1.0 + 0.5 + 1.0, 2),
        "congestion_surcharge": 2.5,
        "Airport_fee": 0.0,
    }


DEFECTS = {
    "negative_fare": lambda t: t.update(fare_amount=-abs(t["fare_amount"]), total_amount=-abs(t["total_amount"])),
    "zero_distance": lambda t: t.update(trip_distance=0.0),
    "wrong_year": lambda t: t.update(
        tpep_pickup_datetime=t["tpep_pickup_datetime"].replace(year=2002),
        tpep_dropoff_datetime=t["tpep_dropoff_datetime"].replace(year=2002),
    ),
    "dropoff_before_pickup": lambda t: t.update(tpep_dropoff_datetime=t["tpep_pickup_datetime"] - timedelta(minutes=5)),
    "unknown_zone": lambda t: t.update(PULocationID=999),
}


def generate_rows(year: int, month: int, n: int = 5000, defect_rate: float = 0.03, duplicates: int = 5, seed: int = 42):
    rng = random.Random(seed)
    rows = []
    days = calendar.monthrange(year, month)[1]
    for i in range(n):
        t = _good_trip(rng, year, month)
        if i < days:  # guarantee every day has trips
            t["tpep_pickup_datetime"] = datetime(year, month, i + 1, 12)
            t["tpep_dropoff_datetime"] = t["tpep_pickup_datetime"] + timedelta(minutes=15)
        elif rng.random() < defect_rate:
            DEFECTS[rng.choice(list(DEFECTS))](t)
        rows.append(t)
    rows.extend(dict(r) for r in rng.sample(rows[days:], duplicates))
    return rows


def write_zones_csv(path: str) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["LocationID", "Borough", "Zone", "service_zone"])
        for loc, borough, zone in ZONES:
            w.writerow([loc, borough, zone, "Yellow Zone"])


def write_sample_month(spark, year: int, month: int, data_dir: str, n: int = 5000) -> None:
    from pipeline.config import PipelineConfig

    cfg = PipelineConfig(year, month, data_dir=data_dir)
    df = spark.createDataFrame(generate_rows(year, month, n))
    df.coalesce(1).write.mode("overwrite").parquet(cfg.raw_trips_path)
    write_zones_csv(cfg.raw_zones_path)


if __name__ == "__main__":
    import sys

    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    from pipeline.job import build_spark

    p = argparse.ArgumentParser()
    p.add_argument("--year", type=int, default=2024)
    p.add_argument("--month", type=int, default=1)
    p.add_argument("--rows", type=int, default=5000)
    p.add_argument("--data-dir", default=os.environ.get("PIPELINE_DATA_DIR", "data"))
    a = p.parse_args()
    s = build_spark("sample-data")
    write_sample_month(s, a.year, a.month, a.data_dir, a.rows)
    s.stop()
    print(f"wrote synthetic {a.year}-{a.month:02d} to {a.data_dir}/raw")
