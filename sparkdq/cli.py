"""Command line: sparkdq run --suite orders.yml --data orders.csv"""

from __future__ import annotations

import argparse
import sys
from datetime import datetime, timezone
from pathlib import Path

from .spec import SpecError, load_suite


def _spark():
    from pyspark.sql import SparkSession
    return (SparkSession.builder.master("local[*]").appName("sparkdq")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate())


def read_data(spark, path: str, fmt: str | None = None):
    fmt = fmt or Path(path).suffix.lstrip(".").lower()
    if fmt == "csv":
        return spark.read.option("header", True).option("inferSchema", True).csv(path)
    if fmt == "parquet":
        return spark.read.parquet(path)
    if fmt in ("json", "jsonl"):
        return spark.read.json(path)
    raise SpecError(f"cannot tell the format of {path}; pass --format csv|parquet|json")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="sparkdq", description="Declarative data-quality checks for Spark")
    sub = ap.add_subparsers(dest="cmd", required=True)
    run = sub.add_parser("run", help="run a suite against a dataset")
    run.add_argument("--suite", required=True)
    run.add_argument("--data", required=True)
    run.add_argument("--format")
    run.add_argument("--ref", action="append", default=[], metavar="NAME=PATH",
                     help="reference dataset for 'references' checks (repeatable)")
    run.add_argument("--now", help="ISO time for freshness checks (default: current UTC time)")
    run.add_argument("--json")
    run.add_argument("--md")
    run.add_argument("--html")
    run.add_argument("--quarantine", help="write failing rows (with _dq_failures) as parquet here")
    run.add_argument("--samples", type=int, default=5)
    args = ap.parse_args(argv)

    from .engine import quarantine, run_suite
    from .report import html_report, markdown, write_json

    try:
        suite = load_suite(args.suite)
        now = None
        if args.now:
            now = datetime.fromisoformat(args.now)
            if now.tzinfo is None:
                now = now.replace(tzinfo=timezone.utc)
        spark = _spark()
        spark.sparkContext.setLogLevel("ERROR")
        df = read_data(spark, args.data, args.format)
        refs = {}
        for item in args.ref:
            name, sep, path = item.partition("=")
            if not sep:
                raise SpecError(f"--ref needs NAME=PATH, got {item!r}")
            refs[name] = read_data(spark, path)
        result = run_suite(df, suite, references=refs, now=now, sample_size=args.samples)
        if args.quarantine:
            _, bad = quarantine(df, suite, references=refs)
            bad.write.mode("overwrite").parquet(args.quarantine)
    except (SpecError, OSError, ValueError) as e:
        print(f"sparkdq: {e}", file=sys.stderr)
        return 2

    md = markdown(result)
    print(md, end="")
    if args.md:
        Path(args.md).write_text(md, encoding="utf-8")
    if args.json:
        write_json(result, args.json)
    if args.html:
        Path(args.html).write_text(html_report(result), encoding="utf-8")
    return 0 if result.ok else 1


if __name__ == "__main__":
    sys.exit(main())
