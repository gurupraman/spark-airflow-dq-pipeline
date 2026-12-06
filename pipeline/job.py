"""Spark job: standardize -> validate -> enrich -> aggregate -> write, with a quality gate.

Run locally:
    spark-submit pipeline/job.py --year 2024 --month 1 --data-dir data

Exit code is 1 when an ``error`` check fails, so the orchestrator (Airflow)
marks the task failed and nothing downstream publishes bad data.
"""
from __future__ import annotations

import argparse
import os
import sys

# Allow `spark-submit pipeline/job.py` without installing the package
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import SparkSession

from pipeline import quality as dq
from pipeline.config import PipelineConfig
from pipeline.rules import trip_dataset_checks, trip_row_rules
from pipeline.transform import add_derived_columns, daily_summary, enrich_with_zones, standardize


def build_spark(app_name: str = "nyc-taxi-dq") -> SparkSession:
    # Workers must use the same Python as the driver (avoids version-mismatch errors outside a venv)
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    return (
        SparkSession.builder.appName(app_name)
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SHUFFLE_PARTITIONS", "8"))
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )


def run(spark: SparkSession, cfg: PipelineConfig) -> dq.QualityReport:
    raw = spark.read.parquet(cfg.raw_trips_path)
    trips = add_derived_columns(standardize(raw))
    input_rows = trips.count()

    # 1) Row rules: split good rows from quarantined rows
    valid, quarantined, failures = dq.apply_row_rules(trips, trip_row_rules(cfg.year, cfg.month))
    quarantined_rows = quarantined.count()

    # 2) Enrich and aggregate the valid rows
    zones = spark.read.option("header", True).csv(cfg.raw_zones_path)
    curated = enrich_with_zones(valid, zones).cache()
    valid_rows = curated.count()

    # 3) Dataset checks on the curated output
    q_rate = quarantined_rows / input_rows if input_rows else 0.0
    checks = trip_dataset_checks(cfg.year, cfg.month, cfg.min_rows) + [
        dq.rate_at_most("quarantine_rate_warn", q_rate, cfg.max_quarantine_rate_warn, dq.WARN,
                        "Share of rows quarantined (early warning)"),
        dq.rate_at_most("quarantine_rate_error", q_rate, cfg.max_quarantine_rate_error, dq.ERROR,
                        "Share of rows quarantined (upstream likely broken)"),
    ]
    report = dq.QualityReport(
        dataset="nyc_yellow_taxi_trips",
        period=cfg.period,
        input_rows=input_rows,
        valid_rows=valid_rows,
        quarantined_rows=quarantined_rows,
        row_rule_failures=failures,
        checks=[c.run(curated) for c in checks],
    )

    # 4) Always write the report and quarantine (useful for debugging a failed run)
    os.makedirs(cfg.report_dir, exist_ok=True)
    with open(f"{cfg.report_dir}/quality_report.json", "w") as f:
        f.write(report.to_json())
    with open(f"{cfg.report_dir}/quality_report.md", "w") as f:
        f.write(report.to_markdown())
    quarantined.write.mode("overwrite").parquet(cfg.quarantine_path)

    # 5) Quality gate: publish curated data only if no error-level check failed
    if report.passed:
        curated.repartition("pickup_date").write.mode("overwrite").partitionBy("pickup_date").parquet(cfg.curated_trips_path)
        daily_summary(curated).coalesce(1).write.mode("overwrite").parquet(cfg.daily_summary_path)
    return report


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--year", type=int, required=True)
    p.add_argument("--month", type=int, required=True)
    p.add_argument("--data-dir", default=os.environ.get("PIPELINE_DATA_DIR", "data"))
    a = p.parse_args(argv)

    spark = build_spark()
    try:
        report = run(spark, PipelineConfig(a.year, a.month, data_dir=a.data_dir))
    finally:
        spark.stop()
    print(report.to_markdown())
    if not report.passed:
        print(f"\nQUALITY GATE FAILED: {[c.name for c in report.errors]}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
