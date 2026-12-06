"""The data contract for NYC yellow-taxi trips: what a 'good' row and a 'good' month look like."""
from __future__ import annotations

import calendar

from pipeline import quality as dq
from pipeline.transform import PAYMENT_TYPES


def trip_row_rules(year: int, month: int) -> list[dq.RowRule]:
    first = f"{year:04d}-{month:02d}-01"
    last_day = calendar.monthrange(year, month)[1]
    end = f"{year:04d}-{month:02d}-{last_day} 23:59:59"
    return [
        dq.RowRule("pickup_ts_not_null", "pickup_ts IS NOT NULL", "Pickup time is present"),
        dq.RowRule("dropoff_after_pickup", "dropoff_ts > pickup_ts", "Trip ends after it starts"),
        dq.RowRule(
            "pickup_in_reporting_month",
            f"pickup_ts BETWEEN TIMESTAMP'{first} 00:00:00' AND TIMESTAMP'{end}'",
            "Catches clock errors (TLC files contain stray rows from other years)",
        ),
        dq.RowRule("duration_under_24h", "trip_duration_min <= 1440", "No multi-day trips (meter left running)"),
        dq.RowRule("distance_positive_and_plausible", "trip_distance_mi > 0 AND trip_distance_mi < 200", "0 < distance < 200 miles"),
        dq.RowRule("fare_not_negative", "fare_amount >= 0", "Negative fares are refunds/voids, not trips"),
        dq.RowRule("total_not_negative", "total_amount >= 0", "Total charged is not negative"),
        dq.RowRule(
            "passenger_count_valid",
            "passenger_count IS NULL OR passenger_count BETWEEN 0 AND 8",
            "Passenger count is missing or 0-8",
        ),
        dq.RowRule(
            "location_ids_known",
            "pickup_location_id BETWEEN 1 AND 265 AND dropoff_location_id BETWEEN 1 AND 265",
            "Pickup/dropoff map to a TLC taxi zone",
        ),
        dq.RowRule("speed_plausible", "avg_speed_mph IS NULL OR avg_speed_mph <= 100", "Average speed at most 100 mph"),
    ]


def trip_dataset_checks(year: int, month: int, min_rows: int) -> list[dq.DatasetCheck]:
    return [
        dq.row_count_at_least(min_rows, severity=dq.ERROR),
        dq.unique(["trip_id"], severity=dq.WARN),
        dq.every_day_present("pickup_date", year, month, severity=dq.ERROR),
        dq.null_rate_at_most("passenger_count", 0.10, severity=dq.WARN),
        dq.null_rate_at_most("pickup_borough", 0.01, severity=dq.WARN),
        dq.values_in_set("payment_type", set(PAYMENT_TYPES), severity=dq.WARN),
    ]
