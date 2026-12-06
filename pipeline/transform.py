"""Pure transformation functions. Each takes and returns a DataFrame so it is easy to unit test."""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# Source column -> clean snake_case name
COLUMN_MAP = {
    "VendorID": "vendor_id",
    "tpep_pickup_datetime": "pickup_ts",
    "tpep_dropoff_datetime": "dropoff_ts",
    "passenger_count": "passenger_count",
    "trip_distance": "trip_distance_mi",
    "RatecodeID": "rate_code_id",
    "store_and_fwd_flag": "store_and_fwd_flag",
    "PULocationID": "pickup_location_id",
    "DOLocationID": "dropoff_location_id",
    "payment_type": "payment_type",
    "fare_amount": "fare_amount",
    "tip_amount": "tip_amount",
    "tolls_amount": "tolls_amount",
    "total_amount": "total_amount",
    "congestion_surcharge": "congestion_surcharge",
    "Airport_fee": "airport_fee",
}

CASTS = {
    "vendor_id": "int",
    "pickup_ts": "timestamp",
    "dropoff_ts": "timestamp",
    "passenger_count": "int",
    "trip_distance_mi": "double",
    "rate_code_id": "int",
    "pickup_location_id": "int",
    "dropoff_location_id": "int",
    "payment_type": "int",
    "fare_amount": "double",
    "tip_amount": "double",
    "tolls_amount": "double",
    "total_amount": "double",
    "congestion_surcharge": "double",
    "airport_fee": "double",
}

PAYMENT_TYPES = {0: "Flex fare", 1: "Credit card", 2: "Cash", 3: "No charge", 4: "Dispute", 5: "Unknown", 6: "Voided trip"}


def standardize(df: DataFrame) -> DataFrame:
    """Rename to snake_case, keep only known columns and cast to stable types.

    TLC files change slightly between years (e.g. `Airport_fee` vs `airport_fee`),
    so matching is case-insensitive and missing columns become typed nulls.
    """
    lower = {c.lower(): c for c in df.columns}
    cols = []
    for src, dst in COLUMN_MAP.items():
        actual = lower.get(src.lower())
        expr = F.col(actual) if actual else F.lit(None)
        cols.append(expr.cast(CASTS.get(dst, "string")).alias(dst))
    return df.select(*cols)


def add_derived_columns(df: DataFrame) -> DataFrame:
    duration_min = (F.unix_timestamp("dropoff_ts") - F.unix_timestamp("pickup_ts")) / 60.0
    payment_map = F.create_map(*[x for k, v in PAYMENT_TYPES.items() for x in (F.lit(k), F.lit(v))])
    return (
        df.withColumn("trip_duration_min", F.round(duration_min, 2))
        .withColumn("pickup_date", F.to_date("pickup_ts"))
        .withColumn(
            "avg_speed_mph",
            F.when(duration_min > 0, F.round(F.col("trip_distance_mi") / (duration_min / 60.0), 2)),
        )
        .withColumn("payment_type_desc", F.coalesce(payment_map[F.col("payment_type")], F.lit("Unknown")))
        .withColumn(
            "trip_id",  # deterministic surrogate key, used for duplicate detection
            F.sha2(
                F.concat_ws(
                    "|", "vendor_id", "pickup_ts", "dropoff_ts", "pickup_location_id",
                    "dropoff_location_id", "trip_distance_mi", "total_amount",
                ),
                256,
            ),
        )
    )


def enrich_with_zones(trips: DataFrame, zones: DataFrame) -> DataFrame:
    """Attach pickup/dropoff borough and zone names (broadcast join: zones is ~265 rows)."""
    z = zones.select(
        F.col("LocationID").cast("int").alias("location_id"),
        F.col("Borough").alias("borough"),
        F.col("Zone").alias("zone"),
    )
    pu = z.select(
        F.col("location_id").alias("pickup_location_id"),
        F.col("borough").alias("pickup_borough"),
        F.col("zone").alias("pickup_zone"),
    )
    do = z.select(
        F.col("location_id").alias("dropoff_location_id"),
        F.col("borough").alias("dropoff_borough"),
        F.col("zone").alias("dropoff_zone"),
    )
    return trips.join(F.broadcast(pu), "pickup_location_id", "left").join(F.broadcast(do), "dropoff_location_id", "left")


def daily_summary(trips: DataFrame) -> DataFrame:
    """Business-facing aggregate: trips and revenue per day and pickup borough."""
    return (
        trips.groupBy("pickup_date", F.coalesce("pickup_borough", F.lit("Unknown")).alias("pickup_borough"))
        .agg(
            F.count("*").alias("trips"),
            F.round(F.sum("total_amount"), 2).alias("revenue"),
            F.round(F.avg("trip_distance_mi"), 2).alias("avg_distance_mi"),
            F.round(F.avg("trip_duration_min"), 2).alias("avg_duration_min"),
            F.round(F.sum("tip_amount") / F.sum("fare_amount"), 4).alias("tip_rate"),
        )
        .orderBy("pickup_date", "pickup_borough")
    )
