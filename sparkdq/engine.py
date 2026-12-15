"""Run a suite against a Spark DataFrame.

All row-level checks are folded into ONE aggregation job, so a suite of 20 checks
costs one scan of the data, not 20. Uniqueness needs its own group-by job.
"""

from __future__ import annotations

import time
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from typing import Any

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from .spec import Check, Suite

_FLAG = "__sparkdq_ref_{}"
_FAILURES = "_dq_failures"


@dataclass
class CheckResult:
    name: str
    type: str
    severity: str
    passed: bool
    failed_rows: int
    total_rows: int
    pass_rate: float
    observed: str
    columns: list[str] = field(default_factory=list)
    samples: list[dict[str, Any]] = field(default_factory=list)


@dataclass
class SuiteResult:
    dataset: str
    rows: int
    results: list[CheckResult]
    seconds: float

    @property
    def errors(self) -> list[CheckResult]:
        return [r for r in self.results if not r.passed and r.severity == "error"]

    @property
    def warnings(self) -> list[CheckResult]:
        return [r for r in self.results if not r.passed and r.severity == "warn"]

    @property
    def ok(self) -> bool:
        return not self.errors

    def to_dict(self) -> dict[str, Any]:
        return {
            "dataset": self.dataset, "rows": self.rows, "ok": self.ok,
            "errors": len(self.errors), "warnings": len(self.warnings),
            "seconds": round(self.seconds, 3),
            "checks": [asdict(r) for r in self.results],
        }


def _prepare(df: DataFrame, suite: Suite, references: dict[str, DataFrame]) -> DataFrame:
    """Left-join each reference dataset once, leaving a flag column that is null for orphans."""
    out = df
    for i, c in enumerate(suite.checks):
        if c.type != "references":
            continue
        key = f"__sparkdq_key_{i}"
        ref = (references[c.params["dataset"]]
               .select(F.col(c.params["ref_column"]).alias(key))
               .where(F.col(key).isNotNull())
               .distinct()
               .withColumn(_FLAG.format(i), F.lit(True)))
        out = out.join(ref, out[c.params["column"]] == ref[key], "left").drop(key)
    return out


def failure_condition(check: Check, index: int) -> Column:
    """True when a row breaks the check. Nulls only fail not_null and expression checks."""
    p = check.params
    if check.type == "not_null":
        return F.col(p["column"]).isNull()
    if check.type == "expression":
        return ~F.coalesce(F.expr(p["expr"]), F.lit(False))
    col = F.col(p["column"])
    present = col.isNotNull()
    if check.type == "in_set":
        return present & ~col.isin(p["values"])
    if check.type == "between":
        bad = F.lit(False)
        if "min" in p:
            bad = bad | (col < F.lit(p["min"]))
        if "max" in p:
            bad = bad | (col > F.lit(p["max"]))
        return present & bad
    if check.type == "regex":
        return present & ~col.cast("string").rlike(p["pattern"])
    if check.type == "references":
        return present & F.col(_FLAG.format(index)).isNull()
    raise ValueError(f"{check.type} is not a row-level check")


def _public(row: dict[str, Any]) -> dict[str, Any]:
    out = {}
    for k, v in row.items():
        if k.startswith("__sparkdq_"):
            continue
        out[k] = v.isoformat() if hasattr(v, "isoformat") else v
    return out


def run_suite(df: DataFrame, suite: Suite, *, references: dict[str, DataFrame] | None = None,
              now: datetime | None = None, sample_size: int = 5) -> SuiteResult:
    references = references or {}
    suite.validate_against(df.columns, {k: v.columns for k, v in references.items()})
    start = time.perf_counter()
    now = now or datetime.now(timezone.utc)

    prepared = _prepare(df, suite, references)
    conds = {i: failure_condition(c, i) for i, c in enumerate(suite.checks) if c.row_level}

    aggs = [F.count(F.lit(1)).alias("__sparkdq_rows")]
    aggs += [F.sum(F.when(cond, 1).otherwise(0)).alias(f"__sparkdq_fail_{i}") for i, cond in conds.items()]
    for i, c in enumerate(suite.checks):
        if c.type == "freshness":
            aggs.append(F.max(F.unix_timestamp(F.col(c.params["column"]))).alias(f"__sparkdq_max_{i}"))
    stats = prepared.agg(*aggs).collect()[0].asDict()
    total = int(stats["__sparkdq_rows"])

    results: list[CheckResult] = []
    for i, c in enumerate(suite.checks):
        if c.row_level:
            failed = int(stats[f"__sparkdq_fail_{i}"] or 0)
            rate = 1.0 if total == 0 else (total - failed) / total
            passed = rate >= c.mostly
            observed = f"{failed} of {total} rows fail"
            if c.mostly < 1:
                observed += f" (pass rate {rate:.2%}, needs {c.mostly:.2%})"
            samples = []
            if failed and sample_size > 0:
                rows = prepared.where(conds[i]).limit(sample_size).collect()
                samples = [_public(r.asDict()) for r in rows]
            results.append(CheckResult(c.name, c.type, c.severity, passed, failed, total, round(rate, 6),
                                       observed, c.columns(), samples))
        elif c.type == "unique":
            cols = c.params["columns"]
            dups = (df.groupBy(*cols).count().where(F.col("count") > 1)
                    .agg(F.count(F.lit(1)).alias("keys"), F.sum("count").alias("rows")).collect()[0])
            keys, rows = int(dups["keys"] or 0), int(dups["rows"] or 0)
            samples = []
            if keys and sample_size > 0:
                samples = [r.asDict() for r in df.groupBy(*cols).count().where(F.col("count") > 1)
                           .orderBy(F.desc("count")).limit(sample_size).collect()]
            rate = 1.0 if total == 0 else (total - rows) / total
            results.append(CheckResult(c.name, c.type, c.severity, keys == 0, rows, total, round(rate, 6),
                                       f"{keys} duplicate keys covering {rows} rows", cols, samples))
        elif c.type == "row_count":
            lo, hi = c.params.get("min"), c.params.get("max")
            passed = (lo is None or total >= lo) and (hi is None or total <= hi)
            bounds = f"[{lo if lo is not None else '-inf'}, {hi if hi is not None else 'inf'}]"
            results.append(CheckResult(c.name, c.type, c.severity, passed, 0 if passed else total, total,
                                       1.0 if passed else 0.0, f"{total} rows, expected {bounds}"))
        elif c.type == "freshness":
            latest = stats[f"__sparkdq_max_{i}"]
            limit_h = float(c.params["max_age_hours"])
            if latest is None:
                passed, observed = False, "no timestamps found"
            else:
                age_h = (now.timestamp() - float(latest)) / 3600
                passed = age_h <= limit_h
                newest = datetime.fromtimestamp(float(latest), timezone.utc).isoformat()
                observed = f"newest {newest}, {age_h:.1f}h old, limit {limit_h:g}h"
            results.append(CheckResult(c.name, c.type, c.severity, passed, 0, total,
                                       1.0 if passed else 0.0, observed, c.columns()))
    return SuiteResult(suite.dataset, total, results, time.perf_counter() - start)


def quarantine(df: DataFrame, suite: Suite, *, references: dict[str, DataFrame] | None = None,
               include_warnings: bool = False) -> tuple[DataFrame, DataFrame]:
    """Split rows into (good, bad). Bad rows get a `_dq_failures` array naming the checks they broke.

    Only row-level checks can quarantine rows; table checks (unique, row_count, freshness) cannot.
    """
    references = references or {}
    suite.validate_against(df.columns, {k: v.columns for k, v in references.items()})
    prepared = _prepare(df, suite, references)
    labels = [F.when(failure_condition(c, i), F.lit(c.name))
              for i, c in enumerate(suite.checks)
              if c.row_level and (c.severity == "error" or include_warnings)]
    if not labels:
        empty = df.limit(0).withColumn(_FAILURES, F.array().cast("array<string>"))
        return df, empty
    tagged = prepared.withColumn(_FAILURES, F.filter(F.array(*labels), lambda x: x.isNotNull()))
    internal = [c for c in tagged.columns if c.startswith("__sparkdq_")]
    tagged = tagged.drop(*internal)
    good = tagged.where(F.size(_FAILURES) == 0).drop(_FAILURES)
    bad = tagged.where(F.size(_FAILURES) > 0)
    return good, bad
