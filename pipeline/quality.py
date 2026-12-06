"""A small, dependency-free data-quality framework for PySpark.

Two layers:

1. **Row rules** (`RowRule`): a SQL boolean expression every row must satisfy.
   Rows that break any rule are *quarantined* (written aside with the names of
   the rules they broke) instead of silently dropped or crashing the job.

2. **Dataset checks** (`DatasetCheck`): assertions about the whole dataset
   (row counts, duplicate keys, completeness, quarantine rate...). Each has a
   severity: ``error`` fails the pipeline run, ``warn`` is reported only.

Everything ends up in a `QualityReport`, saved as JSON and Markdown.
"""
from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

ERROR = "error"
WARN = "warn"


# ---------------------------------------------------------------------------
# Row-level rules
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class RowRule:
    name: str
    expression: str  # Spark SQL; TRUE means the row is valid
    description: str = ""


def apply_row_rules(df: DataFrame, rules: list[RowRule]) -> tuple[DataFrame, DataFrame, dict[str, int]]:
    """Split ``df`` into (valid, quarantined, failures_per_rule).

    A NULL result from a rule counts as a failure, so a missing value can never
    slip through a rule like ``fare_amount >= 0``.
    """
    if not rules:
        empty = df.limit(0).withColumn("dq_failed_rules", F.array().cast("array<string>"))
        return df, empty, {}

    flags = [F.when(F.coalesce(F.expr(r.expression), F.lit(False)), F.lit(None)).otherwise(F.lit(r.name)) for r in rules]
    tagged = df.withColumn("dq_failed_rules", F.filter(F.array(*flags), lambda x: x.isNotNull())).cache()

    counts_row = tagged.select(
        *[F.sum(F.when(F.array_contains("dq_failed_rules", r.name), 1).otherwise(0)).alias(r.name) for r in rules]
    ).first()
    failures = {r.name: int(counts_row[r.name] or 0) for r in rules}

    valid = tagged.filter(F.size("dq_failed_rules") == 0).drop("dq_failed_rules")
    quarantined = tagged.filter(F.size("dq_failed_rules") > 0)
    return valid, quarantined, failures


# ---------------------------------------------------------------------------
# Dataset-level checks
# ---------------------------------------------------------------------------
@dataclass
class CheckResult:
    name: str
    severity: str
    passed: bool
    observed: object
    expected: str
    description: str = ""


@dataclass(frozen=True)
class DatasetCheck:
    name: str
    severity: str
    description: str
    fn: Callable[[DataFrame], tuple[bool, object, str]]  # -> (passed, observed, expected)

    def run(self, df: DataFrame) -> CheckResult:
        passed, observed, expected = self.fn(df)
        return CheckResult(self.name, self.severity, bool(passed), observed, expected, self.description)


def row_count_at_least(minimum: int, severity: str = ERROR) -> DatasetCheck:
    def fn(df):
        n = df.count()
        return n >= minimum, n, f">= {minimum}"

    return DatasetCheck("row_count_at_least", severity, "Dataset is not empty / truncated", fn)


def unique(columns: list[str], severity: str = ERROR) -> DatasetCheck:
    def fn(df):
        dupes = df.groupBy(*columns).count().filter("count > 1").agg(F.coalesce(F.sum(F.col("count") - 1), F.lit(0))).first()[0]
        return dupes == 0, int(dupes), "0 duplicate rows"

    return DatasetCheck(f"unique({','.join(columns)})", severity, f"No duplicate {', '.join(columns)}", fn)


def null_rate_at_most(column: str, max_rate: float, severity: str = WARN) -> DatasetCheck:
    def fn(df):
        row = df.agg(F.count("*").alias("n"), F.sum(F.when(F.col(column).isNull(), 1).otherwise(0)).alias("nulls")).first()
        rate = (row["nulls"] or 0) / row["n"] if row["n"] else 0.0
        return rate <= max_rate, round(rate, 4), f"<= {max_rate}"

    return DatasetCheck(f"null_rate({column})", severity, f"Share of missing {column}", fn)


def values_in_set(column: str, allowed: set, severity: str = WARN) -> DatasetCheck:
    def fn(df):
        bad = df.filter(~F.col(column).isin(list(allowed)) & F.col(column).isNotNull()).count()
        return bad == 0, bad, f"all values in {sorted(allowed)}"

    return DatasetCheck(f"accepted_values({column})", severity, f"{column} only has known codes", fn)


def every_day_present(date_column: str, year: int, month: int, severity: str = ERROR) -> DatasetCheck:
    """Completeness: every calendar day of the month has at least one row."""
    import calendar

    expected_days = calendar.monthrange(year, month)[1]

    def fn(df):
        present = df.select(date_column).distinct().filter(
            (F.year(date_column) == year) & (F.month(date_column) == month)
        ).count()
        return present == expected_days, present, f"{expected_days} distinct days"

    return DatasetCheck(f"every_day_present({date_column})", severity, "No missing days (late/partial file)", fn)


def rate_at_most(name: str, observed_rate: float, max_rate: float, severity: str, description: str) -> DatasetCheck:
    """Check a value computed earlier in the job (e.g. the quarantine rate)."""
    return DatasetCheck(name, severity, description, lambda _df: (observed_rate <= max_rate, round(observed_rate, 4), f"<= {max_rate}"))


# ---------------------------------------------------------------------------
# Report
# ---------------------------------------------------------------------------
@dataclass
class QualityReport:
    dataset: str
    period: str
    input_rows: int
    valid_rows: int
    quarantined_rows: int
    row_rule_failures: dict[str, int]
    checks: list[CheckResult] = field(default_factory=list)
    generated_at: str = field(default_factory=lambda: datetime.now(UTC).isoformat(timespec="seconds"))

    @property
    def errors(self) -> list[CheckResult]:
        return [c for c in self.checks if not c.passed and c.severity == ERROR]

    @property
    def warnings(self) -> list[CheckResult]:
        return [c for c in self.checks if not c.passed and c.severity == WARN]

    @property
    def passed(self) -> bool:
        return not self.errors

    def to_dict(self) -> dict:
        d = asdict(self)
        d["status"] = "PASSED" if self.passed else "FAILED"
        return d

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), indent=2, default=str)

    def to_markdown(self) -> str:
        icon = {True: "✅", False: "❌"}
        lines = [
            f"# Data quality report: {self.dataset} {self.period}",
            "",
            f"**Status:** {'PASSED ✅' if self.passed else 'FAILED ❌'}  ",
            f"Input rows: {self.input_rows:,} · valid: {self.valid_rows:,} · quarantined: {self.quarantined_rows:,}",
            "",
            "## Row rules (failing rows are quarantined)",
            "",
            "| Rule | Failing rows |",
            "|---|---:|",
            *[f"| `{k}` | {v:,} |" for k, v in sorted(self.row_rule_failures.items(), key=lambda kv: -kv[1])],
            "",
            "## Dataset checks",
            "",
            "| Check | Severity | Result | Observed | Expected |",
            "|---|---|---|---|---|",
            *[
                f"| `{c.name}` | {c.severity} | {icon[c.passed]} | {c.observed} | {c.expected} |"
                for c in self.checks
            ],
            "",
            f"_Generated {self.generated_at}_",
        ]
        return "\n".join(lines)
