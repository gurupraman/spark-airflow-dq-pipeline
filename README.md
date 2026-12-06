# NYC Taxi Pipeline with Data-Quality Gates (PySpark + Airflow)

A production-style batch pipeline that ingests the public **NYC TLC yellow-taxi** trip data
(~3 million rows a month), cleans it with **PySpark**, validates it against a **data contract**,
and only publishes analytics tables when the data passes. Orchestrated by **Apache Airflow 3**
and runnable on a laptop with one `docker compose` command.

> **What this demonstrates:** Spark transformations, a reusable data-quality framework,
> quarantine-instead-of-drop handling of bad rows, idempotent partitioned outputs,
> Airflow TaskFlow DAG design, Docker packaging, and tests + CI for data code.

---

## Architecture

```mermaid
flowchart LR
    A[NYC TLC open data<br/>monthly Parquet + zone CSV] -->|download_raw<br/>idempotent| B[(raw/)]
    B --> C[PySpark job<br/>standardize + derive]
    C --> D{Row rules<br/>10 checks}
    D -->|valid rows| E[Enrich with zones]
    D -->|broken rows + reasons| Q[(quarantine/)]
    E --> F{Dataset checks<br/>quality gate}
    F -->|pass| G[(curated/trips<br/>partitioned by day)]
    F -->|pass| H[(curated/daily_summary)]
    F -->|fail| X[Task fails<br/>nothing published]
    F --> R[(reports/<br/>JSON + Markdown)]

    subgraph DAG["Airflow DAG: nyc_taxi_quality_pipeline"]
      direction LR
      t1[resolve] --> t2[download_raw] --> t3[spark_transform_and_validate] --> t4[publish_quality_summary]
    end
```

### How the quality gate works

| Layer | What it checks | What happens on failure |
|---|---|---|
| **Row rules** (`pipeline/rules.py`) | Dropoff after pickup, pickup inside the reporting month, 0 < distance < 200 mi, no negative fares/totals, known taxi zones, plausible speed and duration | Row goes to `quarantine/` tagged with the rules it broke. Good rows keep flowing. |
| **Dataset checks**, `error` | Not empty, **every day of the month present**, quarantine rate ≤ 10% | Job exits 1, the Airflow task fails, curated tables are **not** overwritten. |
| **Dataset checks**, `warn` | Duplicate trips, null rates, unknown payment codes, quarantine rate ≤ 5% | Logged in the report and the Airflow summary task for review. |

NULL never passes a rule by accident (`fare_amount >= 0` on a NULL fare counts as a failure),
which is a common bug in hand-rolled checks.

Every run writes a report like this, even when it fails, so a broken run is easy to debug:

```text
# Data quality report: nyc_yellow_taxi_trips 2024-01
Status: PASSED ✅   Input rows: 5,005 · valid: 4,836 · quarantined: 169

| Rule                            | Failing rows |
| distance_positive_and_plausible |           45 |
| pickup_in_reporting_month       |           35 |
| location_ids_known              |           34 |
| dropoff_after_pickup            |           29 |
| fare_not_negative               |           26 |

| Check                          | Severity | Result | Observed | Expected         |
| every_day_present(pickup_date) | error    | ✅     | 31       | 31 distinct days |
| unique(trip_id)                | warn     | ❌     | 5        | 0 duplicate rows |
| quarantine_rate_error          | error    | ✅     | 0.0338   | <= 0.1           |
```
_(Output from the bundled synthetic sample, which injects the same kinds of defects found in the real files.)_

---

## Quick start

### Option A: Airflow in Docker (recommended)

Needs Docker Desktop (about 4 GB of RAM for Docker).

```bash
git clone https://github.com/gurupraman/spark-airflow-dq-pipeline.git && cd spark-airflow-dq-pipeline
make up                        # builds the image and starts Airflow
```

Open **http://localhost:8080**, find `nyc_taxi_quality_pipeline`, click **Trigger** and set
`{"year": 2024, "month": 1}`. The DAG downloads the real TLC file (~50 MB), runs Spark and
writes everything under `./data/`. Stop with `make down`.

Or run it headless from the terminal:

```bash
docker compose exec airflow airflow dags test nyc_taxi_quality_pipeline -c '{"year":2024,"month":1}'
cat data/reports/2024-01/quality_report.md
```

### Option B: Spark only, no Docker

Needs Python 3.11+ and Java 17+.

```bash
make install
make sample        # synthetic month, works offline
make run-local     # or: python pipeline/ingest.py --year 2024 --month 1 first, for real data
```

### Tests

```bash
make test
```

19 tests run against a local SparkSession: unit tests for each transform and check, an
end-to-end run on synthetic data with known defects, a test proving the gate blocks
publishing when a month is broken, and DAG integrity tests (run when Airflow is installed;
CI installs it in a separate job).

---

## Project layout

```text
dags/nyc_taxi_quality_pipeline.py   Airflow 3 TaskFlow DAG
pipeline/
  ingest.py        Idempotent, atomic download of the monthly files
  transform.py     Pure DataFrame -> DataFrame functions (standardize, derive, enrich, aggregate)
  quality.py       Reusable DQ framework: RowRule, DatasetCheck, QualityReport
  rules.py         The data contract for taxi trips
  job.py           spark-submit entry point with the quality gate
  sample_data.py   Synthetic data generator with realistic defects
tests/             pytest suite
Dockerfile         Airflow 3.4 + Java 21 + PySpark 4.1
docker-compose.yml One-container local Airflow
```

## Design choices

- **Quarantine, don't drop.** Bad rows are kept with the reason, so data owners can fix the source and analysts can see what was excluded.
- **Gate before publish.** Curated tables are only overwritten after error checks pass, so dashboards never show a half-broken month.
- **Idempotent reruns.** Downloads skip existing files and write atomically. Outputs are overwritten per period partition, so rerunning a month is safe.
- **No retries on quality failures.** Download retries (network blips), Spark validation doesn't (bad data won't fix itself).
- **Schema drift tolerance.** Column matching is case-insensitive and missing columns become typed nulls, because TLC files change slightly between years.
- **Framework-free DQ.** About 200 lines of PySpark instead of a heavy dependency. The same `RowRule`/`DatasetCheck` pattern maps directly onto Great Expectations, Soda or Deequ if a team already uses one.

## Taking it to the cloud

The job is plain `spark-submit`, so it runs unchanged on AWS EMR / EMR Serverless, Databricks or
Dataproc. Swap the local paths for `s3://...` in `PipelineConfig`, replace the Bash task with
the provider's Spark operator, and point Airflow at MWAA or Astronomer.

## Data source

[NYC Taxi & Limousine Commission Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page),
public open data. This project is not affiliated with the NYC TLC.

## License

MIT
