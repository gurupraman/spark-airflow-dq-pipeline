"""Pipeline settings. Everything can be overridden with environment variables."""
from __future__ import annotations

import os
from dataclasses import dataclass

TLC_BASE_URL = "https://d37ci6vzurychx.cloudfront.net"


@dataclass(frozen=True)
class PipelineConfig:
    year: int
    month: int
    data_dir: str = os.environ.get("PIPELINE_DATA_DIR", "data")
    # Dataset-level thresholds (fractions of input rows)
    max_quarantine_rate_error: float = float(os.environ.get("DQ_MAX_QUARANTINE_ERROR", "0.10"))
    max_quarantine_rate_warn: float = float(os.environ.get("DQ_MAX_QUARANTINE_WARN", "0.05"))
    min_rows: int = int(os.environ.get("DQ_MIN_ROWS", "1"))

    @property
    def period(self) -> str:
        return f"{self.year:04d}-{self.month:02d}"

    @property
    def raw_trips_path(self) -> str:
        return f"{self.data_dir}/raw/yellow_tripdata_{self.period}.parquet"

    @property
    def raw_zones_path(self) -> str:
        return f"{self.data_dir}/raw/taxi_zone_lookup.csv"

    @property
    def curated_trips_path(self) -> str:
        return f"{self.data_dir}/curated/trips/period={self.period}"

    @property
    def daily_summary_path(self) -> str:
        return f"{self.data_dir}/curated/daily_summary/period={self.period}"

    @property
    def quarantine_path(self) -> str:
        return f"{self.data_dir}/quarantine/trips/period={self.period}"

    @property
    def report_dir(self) -> str:
        return f"{self.data_dir}/reports/{self.period}"

    @property
    def trips_url(self) -> str:
        return f"{TLC_BASE_URL}/trip-data/yellow_tripdata_{self.period}.parquet"

    @property
    def zones_url(self) -> str:
        return f"{TLC_BASE_URL}/misc/taxi_zone_lookup.csv"


def resolve_period(params: dict | None, logical_date, lag_months: int = 3) -> tuple[int, int]:
    """Pick the month to process.

    Manual runs can pass ``{"year": 2024, "month": 1}``. Scheduled runs process the
    month ``lag_months`` before the run date, because NYC TLC publishes each
    month's file roughly two months late.
    """
    params = params or {}
    if params.get("year") and params.get("month"):
        return int(params["year"]), int(params["month"])
    idx = logical_date.year * 12 + (logical_date.month - 1) - lag_months
    return idx // 12, idx % 12 + 1
