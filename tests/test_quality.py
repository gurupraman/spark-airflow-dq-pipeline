from datetime import date

import pytest

from pipeline import quality as dq


@pytest.fixture
def df(spark):
    return spark.createDataFrame(
        [(1, 10.0, "a", date(2024, 2, 1)), (2, -5.0, "b", date(2024, 2, 2)), (3, None, "b", date(2024, 2, 2)), (3, 7.0, None, date(2024, 2, 3))],
        "id int, amount double, code string, d date",
    )


def test_row_rules_split_and_count(df):
    rules = [dq.RowRule("amount_not_negative", "amount >= 0"), dq.RowRule("code_known", "code IN ('a','b')")]
    valid, bad, failures = dq.apply_row_rules(df, rules)
    assert valid.count() == 1
    assert bad.count() == 3
    # NULL amount and NULL code count as failures, not passes
    assert failures == {"amount_not_negative": 2, "code_known": 1}
    tags = {r["id"]: r["dq_failed_rules"] for r in bad.collect()}
    assert tags[2] == ["amount_not_negative"]


def test_row_rules_with_multiple_failures_on_one_row(spark):
    df = spark.createDataFrame([(None, None)], "a int, b int")
    _, bad, failures = dq.apply_row_rules(df, [dq.RowRule("a", "a > 0"), dq.RowRule("b", "b > 0")])
    assert bad.first()["dq_failed_rules"] == ["a", "b"]
    assert failures == {"a": 1, "b": 1}


def test_unique_counts_extra_rows(df):
    r = dq.unique(["id"]).run(df)
    assert not r.passed and r.observed == 1


def test_null_rate(df):
    assert dq.null_rate_at_most("code", 0.30).run(df).passed
    r = dq.null_rate_at_most("code", 0.20).run(df)
    assert not r.passed and r.observed == 0.25


def test_values_in_set(df):
    r = dq.values_in_set("code", {"a"}).run(df)
    assert not r.passed and r.observed == 2


def test_every_day_present(df):
    r = dq.every_day_present("d", 2024, 2).run(df)
    assert not r.passed and r.observed == 3 and "29" in r.expected  # leap year


def test_row_count(df):
    assert dq.row_count_at_least(4).run(df).passed
    assert not dq.row_count_at_least(5).run(df).passed


def test_report_status_depends_only_on_errors():
    warn_fail = dq.CheckResult("w", dq.WARN, False, 1, "0")
    err_pass = dq.CheckResult("e", dq.ERROR, True, 0, "0")
    rep = dq.QualityReport("x", "2024-01", 10, 9, 1, {"r": 1}, [warn_fail, err_pass])
    assert rep.passed and rep.warnings == [warn_fail]
    rep.checks.append(dq.CheckResult("e2", dq.ERROR, False, 5, "0"))
    assert not rep.passed
    assert '"status": "FAILED"' in rep.to_json()
    assert "FAILED" in rep.to_markdown()
