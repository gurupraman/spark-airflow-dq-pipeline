"""
NYC taxi monthly pipeline with a data-quality gate.

    resolve_period -> download_raw -> spark_transform_and_validate -> publish_quality_summary

* `spark_transform_and_validate` runs the PySpark job with `spark-submit`. If any
  error-level quality check fails, the job exits non-zero, the task fails, and the
  curated tables are not overwritten.
* Trigger manually with params `{"year": 2024, "month": 1}` or let the monthly
  schedule pick the latest published month.
"""
from __future__ import annotations

import json
import logging
import os
from datetime import timedelta

import pendulum
from airflow.sdk import Param, dag, get_current_context, task

from pipeline.config import PipelineConfig, resolve_period

PROJECT_DIR = os.environ.get("PIPELINE_PROJECT_DIR", "/opt/airflow")
DATA_DIR = os.environ.get("PIPELINE_DATA_DIR", f"{PROJECT_DIR}/data")
log = logging.getLogger(__name__)


@dag(
    dag_id="nyc_taxi_quality_pipeline",
    schedule="@monthly",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2), "owner": "data-eng"},
    params={
        "year": Param(None, type=["null", "integer"], description="Year to process (blank = latest published)"),
        "month": Param(None, type=["null", "integer"], minimum=1, maximum=12, description="Month to process"),
    },
    tags=["pyspark", "data-quality", "demo"],
    doc_md=__doc__,
)
def nyc_taxi_quality_pipeline():
    @task
    def resolve() -> dict:
        ctx = get_current_context()
        year, month = resolve_period(ctx["params"], ctx["logical_date"] or pendulum.now("UTC"))
        return {"year": year, "month": month}

    @task(retries=3, retry_delay=timedelta(minutes=5))
    def download_raw(period: dict) -> dict:
        from pipeline.ingest import fetch_month

        fetch_month(PipelineConfig(period["year"], period["month"], data_dir=DATA_DIR))
        return period

    @task.bash(retries=0)  # a quality failure is not transient: don't retry it
    def spark_transform_and_validate(period: dict) -> str:
        return (
            f"spark-submit --master 'local[*]' --driver-memory 2g "
            f"{PROJECT_DIR}/pipeline/job.py --year {period['year']} --month {period['month']} --data-dir {DATA_DIR}"
        )

    @task
    def publish_quality_summary(period: dict) -> dict:
        cfg = PipelineConfig(period["year"], period["month"], data_dir=DATA_DIR)
        with open(f"{cfg.report_dir}/quality_report.json") as f:
            report = json.load(f)
        failed_warns = [c["name"] for c in report["checks"] if not c["passed"] and c["severity"] == "warn"]
        log.info("DQ %s for %s: %s valid / %s quarantined rows", report["status"], cfg.period,
                 report["valid_rows"], report["quarantined_rows"])
        if failed_warns:
            log.warning("Warnings to review: %s", failed_warns)  # hook Slack/email alerts in here
        return {"status": report["status"], "warnings": failed_warns, "valid_rows": report["valid_rows"]}

    period = resolve()
    downloaded = download_raw(period)
    validated = spark_transform_and_validate(downloaded)
    summary = publish_quality_summary(downloaded)
    validated >> summary


nyc_taxi_quality_pipeline()
