from datetime import datetime

from pipeline.transform import add_derived_columns, daily_summary, enrich_with_zones, standardize


def _raw(spark, **overrides):
    row = {
        "VendorID": 1, "tpep_pickup_datetime": datetime(2024, 1, 5, 10, 0), "tpep_dropoff_datetime": datetime(2024, 1, 5, 10, 30),
        "passenger_count": 1.0, "trip_distance": 5.0, "PULocationID": 161, "DOLocationID": 132, "payment_type": 1,
        "fare_amount": 20.0, "tip_amount": 4.0, "total_amount": 28.0, "airport_fee": 1.75,
    }
    row.update(overrides)
    return spark.createDataFrame([row])


def test_standardize_renames_casts_and_fills_missing_columns(spark):
    out = standardize(_raw(spark)).first()
    assert out["pickup_location_id"] == 161
    assert out["passenger_count"] == 1 and isinstance(out["passenger_count"], int)
    assert out["airport_fee"] == 1.75  # lower-case source column matched case-insensitively
    assert out["congestion_surcharge"] is None  # absent in source -> typed null


def test_derived_columns(spark):
    out = add_derived_columns(standardize(_raw(spark))).first()
    assert out["trip_duration_min"] == 30.0
    assert out["avg_speed_mph"] == 10.0
    assert out["payment_type_desc"] == "Credit card"
    assert len(out["trip_id"]) == 64


def test_trip_id_is_deterministic(spark):
    a = add_derived_columns(standardize(_raw(spark))).first()["trip_id"]
    b = add_derived_columns(standardize(_raw(spark))).first()["trip_id"]
    c = add_derived_columns(standardize(_raw(spark, total_amount=29.0))).first()["trip_id"]
    assert a == b != c


def test_zero_duration_has_null_speed(spark):
    out = add_derived_columns(standardize(_raw(spark, tpep_dropoff_datetime=datetime(2024, 1, 5, 10, 0)))).first()
    assert out["avg_speed_mph"] is None


def test_enrich_and_daily_summary(spark):
    zones = spark.createDataFrame(
        [("161", "Manhattan", "Midtown Center"), ("132", "Queens", "JFK Airport")], ["LocationID", "Borough", "Zone"]
    )
    trips = add_derived_columns(standardize(_raw(spark).unionByName(_raw(spark, fare_amount=10.0, tip_amount=1.0, total_amount=14.0))))
    enriched = enrich_with_zones(trips, zones)
    first = enriched.first()
    assert first["pickup_borough"] == "Manhattan" and first["dropoff_zone"] == "JFK Airport"

    s = daily_summary(enriched).collect()
    assert len(s) == 1
    assert s[0]["trips"] == 2 and s[0]["revenue"] == 42.0
    assert s[0]["tip_rate"] == round(5.0 / 30.0, 4)
