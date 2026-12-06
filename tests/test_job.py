"""End-to-end: synthetic month with known defects -> job -> curated output + report."""
import json
import os

from pipeline import job
from pipeline.config import PipelineConfig
from pipeline.sample_data import write_sample_month


def test_end_to_end_passes_and_quarantines_bad_rows(spark, tmp_path):
    cfg = PipelineConfig(2024, 1, data_dir=str(tmp_path))
    write_sample_month(spark, 2024, 1, str(tmp_path), n=3000)

    report = job.run(spark, cfg)

    assert report.passed, report.to_markdown()
    assert report.input_rows == 3005  # 3000 + 5 injected duplicates
    assert report.quarantined_rows > 0
    assert report.valid_rows + report.quarantined_rows == report.input_rows
    for rule in ("fare_not_negative", "distance_positive_and_plausible", "pickup_in_reporting_month",
                 "dropoff_after_pickup", "location_ids_known"):
        assert report.row_rule_failures[rule] > 0, rule

    dup = next(c for c in report.checks if c.name == "unique(trip_id)")
    assert not dup.passed and dup.observed >= 1  # injected duplicates are flagged (warn)

    curated = spark.read.parquet(cfg.curated_trips_path)
    assert curated.count() == report.valid_rows
    assert curated.filter("fare_amount < 0 OR trip_distance_mi <= 0").count() == 0
    assert spark.read.parquet(cfg.daily_summary_path).select("pickup_date").distinct().count() == 31
    assert spark.read.parquet(cfg.quarantine_path).count() == report.quarantined_rows

    with open(os.path.join(cfg.report_dir, "quality_report.json")) as f:
        saved = json.load(f)
    assert saved["status"] == "PASSED"


def test_quality_gate_blocks_publish_when_month_is_broken(spark, tmp_path):
    """A file for the wrong month: every row is quarantined, so the gate fails and nothing is published."""
    write_sample_month(spark, 2024, 2, str(tmp_path), n=200)
    os.rename(PipelineConfig(2024, 2, data_dir=str(tmp_path)).raw_trips_path,
              PipelineConfig(2024, 3, data_dir=str(tmp_path)).raw_trips_path)
    cfg = PipelineConfig(2024, 3, data_dir=str(tmp_path))

    report = job.run(spark, cfg)

    assert not report.passed
    assert {c.name for c in report.errors} >= {"quarantine_rate_error", "every_day_present(pickup_date)"}
    assert not os.path.exists(cfg.curated_trips_path)
    assert os.path.exists(os.path.join(cfg.report_dir, "quality_report.md"))
