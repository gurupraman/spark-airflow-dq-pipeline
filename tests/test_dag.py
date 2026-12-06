"""DAG integrity tests. Skipped when Airflow isn't installed (e.g. Spark-only CI job)."""
from datetime import datetime

import pytest

from pipeline.config import resolve_period


def test_resolve_period_uses_params_first():
    assert resolve_period({"year": 2023, "month": 7}, datetime(2025, 1, 1)) == (2023, 7)


@pytest.mark.parametrize("run_date,expected", [(datetime(2025, 3, 1), (2024, 12)), (datetime(2025, 5, 1), (2025, 2))])
def test_resolve_period_lags_scheduled_runs(run_date, expected):
    assert resolve_period({"year": None, "month": None}, run_date) == expected


def test_dag_loads_without_errors():
    pytest.importorskip("airflow")
    from airflow.dag_processing.dagbag import DagBag

    bag = DagBag(dag_folder="dags")
    assert bag.import_errors == {}
    dag = bag.dags.get("nyc_taxi_quality_pipeline")
    assert dag is not None
    assert [t.task_id for t in dag.topological_sort()] == [
        "resolve", "download_raw", "spark_transform_and_validate", "publish_quality_summary"
    ]
    assert dag.get_task("spark_transform_and_validate").retries == 0
