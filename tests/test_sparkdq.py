import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

from sparkdq import SpecError, parse_suite, quarantine, run_suite
from sparkdq.report import html_report, markdown

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "examples"))


def suite(*checks, dataset="t"):
    return parse_suite({"dataset": dataset, "checks": list(checks)})


def by_name(result):
    return {r.name: r for r in result.results}


@pytest.fixture
def people(spark):
    return spark.createDataFrame(
        [(1, "a@x.io", "IN", 30, "2026-12-15 08:00:00"),
         (2, None, "IN", 41, "2026-12-15 07:00:00"),
         (3, "bad-email", "US", -5, "2026-12-14 07:00:00"),
         (3, "c@x.io", None, 200, "2026-12-13 07:00:00")],
        "id INT, email STRING, country STRING, age INT, seen STRING")


# ---------- spec validation ----------

@pytest.mark.parametrize("raw, msg", [
    ({"checks": [{"type": "not_null", "column": "a"}]}, "dataset"),
    ({"dataset": "d", "checks": [{"type": "nope", "column": "a"}]}, "unknown type"),
    ({"dataset": "d", "checks": [{"type": "between", "column": "a"}]}, "min"),
    ({"dataset": "d", "checks": [{"type": "between", "column": "a", "min": 5, "max": 1}]}, "greater"),
    ({"dataset": "d", "checks": [{"type": "regex", "column": "a", "pattern": "("}]}, "bad regex"),
    ({"dataset": "d", "checks": [{"type": "not_null", "column": "a", "colour": 1}]}, "unexpected"),
    ({"dataset": "d", "checks": [{"type": "row_count", "min": 1, "mostly": 0.9}]}, "row-level"),
    ({"dataset": "d", "checks": [{"type": "not_null", "column": "a"},
                                 {"type": "not_null", "column": "a"}]}, "duplicate"),
])
def test_spec_rejects_bad_suites(raw, msg):
    with pytest.raises(SpecError, match=msg):
        parse_suite(raw)


def test_unknown_column_fails_before_any_spark_job(people):
    s = suite({"type": "not_null", "column": "emial"})
    with pytest.raises(SpecError, match="emial"):
        run_suite(people, s)


# ---------- checks ----------

def test_row_level_checks_count_failures_and_ignore_nulls(people):
    s = suite({"type": "not_null", "column": "email"},
              {"type": "in_set", "column": "country", "values": ["IN", "US"]},
              {"type": "between", "column": "age", "min": 0, "max": 120},
              {"type": "regex", "column": "email", "pattern": r"^[^@\s]+@[^@\s]+\.[a-z]+$"})
    r = by_name(run_suite(people, s))
    assert r["not_null_email"].failed_rows == 1
    assert r["in_set_country"].failed_rows == 0      # null country is not_null's job, not in_set's
    assert r["between_age"].failed_rows == 2          # -5 and 200
    assert r["regex_email"].failed_rows == 1          # 'bad-email'; the null is not counted twice
    assert r["between_age"].samples and {row["age"] for row in r["between_age"].samples} == {-5, 200}


def test_unique_on_single_and_composite_keys(people):
    s = suite({"type": "unique", "columns": "id"},
              {"type": "unique", "columns": ["id", "email"]})
    r = by_name(run_suite(people, s))
    assert not r["unique_id"].passed and r["unique_id"].failed_rows == 2
    assert r["unique_id_email"].passed


def test_mostly_threshold_and_warn_severity_do_not_fail_the_suite(people):
    s = suite({"type": "not_null", "column": "email", "mostly": 0.7},
              {"type": "in_set", "name": "only_india", "column": "country",
               "values": ["IN"], "severity": "warn"})
    res = run_suite(people, s)
    r = by_name(res)
    assert r["not_null_email"].passed and r["not_null_email"].pass_rate == 0.75
    assert not r["only_india"].passed
    assert res.ok and len(res.warnings) == 1


def test_expression_treats_null_result_as_failure(people):
    s = suite({"type": "expression", "name": "adult", "expr": "age >= 18 AND country IS NOT NULL"})
    r = by_name(run_suite(people, s))["adult"]
    assert r.failed_rows == 2  # age -5, and the row with a null country


def test_row_count_and_freshness(people):
    now = datetime(2026, 12, 15, 9, 0, tzinfo=timezone.utc)
    s = suite({"type": "row_count", "min": 5},
              {"type": "freshness", "column": "seen", "max_age_hours": 2},
              {"type": "freshness", "name": "very_fresh", "column": "seen", "max_age_hours": 0.5})
    r = by_name(run_suite(people, s, now=now))
    assert not r["row_count"].passed and "4 rows" in r["row_count"].observed
    assert r["freshness_seen"].passed and "1.0h old" in r["freshness_seen"].observed
    assert not r["very_fresh"].passed


def test_references_finds_orphans_and_needs_the_reference(spark, people):
    countries = spark.createDataFrame([("IN",), ("IN",), (None,)], "code STRING")
    s = suite({"type": "references", "column": "country", "dataset": "countries", "ref_column": "code"})
    with pytest.raises(SpecError, match="not supplied"):
        run_suite(people, s)
    r = run_suite(people, s, references={"countries": countries}).results[0]
    assert r.failed_rows == 1 and r.samples[0]["country"] == "US"
    assert all(not k.startswith("__sparkdq_") for k in r.samples[0])


def test_empty_dataframe_passes_row_checks_but_not_freshness(spark):
    empty = spark.createDataFrame([], "id INT, ts STRING")
    s = suite({"type": "not_null", "column": "id"},
              {"type": "freshness", "column": "ts", "max_age_hours": 1})
    r = by_name(run_suite(empty, s))
    assert r["not_null_id"].passed
    assert not r["freshness_ts"].passed and r["freshness_ts"].observed == "no timestamps found"


# ---------- quarantine ----------

def test_quarantine_splits_rows_and_names_the_broken_checks(people):
    s = suite({"type": "not_null", "column": "email"},
              {"type": "between", "column": "age", "min": 0, "max": 120},
              {"type": "in_set", "column": "country", "values": ["IN"], "severity": "warn"})
    good, bad = quarantine(people, s)
    assert good.count() + bad.count() == people.count()
    assert set(good.columns) == set(people.columns)
    failures = {row["id"]: row["_dq_failures"] for row in bad.collect() if row["age"] != 200}
    assert failures == {2: ["not_null_email"], 3: ["between_age"]}
    _, bad_with_warn = quarantine(people, s, include_warnings=True)
    assert bad_with_warn.count() == 3


# ---------- reports and CLI ----------

def test_html_report_escapes_data(spark):
    df = spark.createDataFrame([("<script>alert(1)</script>",)], "v STRING")
    res = run_suite(df, suite({"type": "in_set", "column": "v", "values": ["ok"]}, dataset="<b>x</b>"))
    page = html_report(res)
    assert "<script>alert" not in page and "&lt;script&gt;" in page.replace("\\u003c", "&lt;")
    assert "<b>x</b>" not in page
    assert "| FAIL | in_set_v |" in markdown(res)


def test_cli_demo_end_to_end(tmp_path, spark):
    import make_data
    from sparkdq.cli import main

    customers, orders = make_data.build()
    make_data.write(customers, tmp_path / "customers.csv")
    make_data.write(orders, tmp_path / "orders.csv")
    out = tmp_path / "r.json"
    code = main(["run", "--suite", str(ROOT / "examples" / "orders.yml"),
                 "--data", str(tmp_path / "orders.csv"), "--ref", f"customers={tmp_path / 'customers.csv'}",
                 "--now", "2026-12-15T09:00:00", "--json", str(out),
                 "--quarantine", str(tmp_path / "bad")])
    assert code == 1
    rep = json.loads(out.read_text())
    failed = {c["name"]: c["failed_rows"] for c in rep["checks"] if not c["passed"]}
    assert failed == {"unique_order_id": 4, "not_null_customer_id": 3, "customer_exists": 2,
                      "in_set_status": 2, "between_amount": 1, "email_format": 1,
                      "currency_mostly_inr": 2, "returned_orders_have_amount": 1}
    assert rep["errors"] == 7 and rep["warnings"] == 1
    assert spark.read.parquet(str(tmp_path / "bad")).count() >= 9


def test_cli_spec_error_exits_2(tmp_path):
    from sparkdq.cli import main
    bad = tmp_path / "s.yml"
    bad.write_text("dataset: x\nchecks: []\n")
    assert main(["run", "--suite", str(bad), "--data", "whatever.csv"]) == 2
